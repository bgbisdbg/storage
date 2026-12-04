"""Отправка писем через SMTP (по умолчанию Яндекс Почта). Секреты берутся только из окружения (.env)."""
import logging
import os
import smtplib
import ssl
from dataclasses import dataclass
from email.message import EmailMessage
from typing import Optional

log = logging.getLogger(__name__)

DEFAULT_HOST = "smtp.yandex.ru"
DEFAULT_PORT = 465


@dataclass(frozen=True)
class MailConfig:
    host: str
    port: int
    user: str
    password: str
    recipients: tuple
    sender: str


def load_config(env=None) -> Optional[MailConfig]:
    """Возвращает None, если почта не настроена (нет MAIL_USER, MAIL_PASSWORD или MAIL_TO)."""
    env = os.environ if env is None else env
    user = (env.get("MAIL_USER") or "").strip()
    password = env.get("MAIL_PASSWORD") or ""
    recipients = tuple(a.strip() for a in (env.get("MAIL_TO") or "").split(",") if a.strip())
    if not (user and password and recipients):
        return None
    return MailConfig(
        host=(env.get("MAIL_SMTP_HOST") or DEFAULT_HOST).strip(),
        port=int(env.get("MAIL_SMTP_PORT") or DEFAULT_PORT),
        user=user,
        password=password,
        recipients=recipients,
        sender=(env.get("MAIL_FROM") or user).strip(),
    )


def build_message(subject, body, cfg: MailConfig) -> EmailMessage:
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = cfg.sender
    msg["To"] = ", ".join(cfg.recipients)
    msg.set_content(body)
    return msg


def send_mail(subject, body, env=None, ssl_factory=None, plain_factory=None) -> bool:
    """True, если письмо принято сервером. Нет настроек или ошибка отправки: пишем в лог и возвращаем False."""
    cfg = load_config(env)
    if cfg is None:
        log.warning("Почта не настроена (MAIL_USER, MAIL_PASSWORD, MAIL_TO): письмо не отправлено: %s", subject)
        return False
    msg = build_message(subject, body, cfg)
    ssl_factory = ssl_factory or smtplib.SMTP_SSL
    plain_factory = plain_factory or smtplib.SMTP
    try:
        if cfg.port == 587:
            with plain_factory(cfg.host, cfg.port, timeout=30) as smtp:
                smtp.starttls(context=ssl.create_default_context())
                smtp.login(cfg.user, cfg.password)
                smtp.send_message(msg)
        else:
            with ssl_factory(cfg.host, cfg.port, timeout=30, context=ssl.create_default_context()) as smtp:
                smtp.login(cfg.user, cfg.password)
                smtp.send_message(msg)
    except Exception as exc:
        log.error("Не удалось отправить письмо (%s): %s", subject, type(exc).__name__)
        return False
    return True


def format_check_summary(results, run_label=""):
    """Тема и текст сводки по проверкам. results: объекты с полями check_name, status, severity, object_name, value, threshold, details."""
    results = list(results)
    bad = [r for r in results if r.status in ("FAIL", "ERROR")]
    critical = [r for r in bad if r.severity == "CRITICAL" or r.status == "ERROR"]
    head = f"Проверки данных {run_label}".strip()
    if not bad:
        return f"[OK] {head}", f"Все проверки прошли: {len(results)} из {len(results)}."
    level = "CRITICAL" if critical else "WARN"
    subject = f"[{level}] {head}: проблем {len(bad)} из {len(results)}"
    lines = [f"Проверок: {len(results)}, с проблемами: {len(bad)}, критичных: {len(critical)}.", ""]
    for r in sorted(bad, key=lambda x: (x.severity != "CRITICAL", x.check_name)):
        obj = f" [{r.object_name}]" if r.object_name else ""
        nums = ""
        if r.value is not None and r.threshold is not None:
            nums = f" значение {r.value}, порог {r.threshold}"
        det = f" {r.details}" if r.details else ""
        lines.append(f"- {r.status} {r.severity} {r.check_name}{obj}:{nums}{det}".rstrip(":"))
    return subject, "\n".join(lines)
