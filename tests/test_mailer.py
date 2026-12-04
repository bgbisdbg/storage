import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from greenplum.check_results import CheckResult, error_result, evaluate_max
from services.mail.mailer import build_message, format_check_summary, load_config, send_mail

ENV = {"MAIL_USER": "me@yandex.ru", "MAIL_PASSWORD": "app-pass", "MAIL_TO": "a@x.ru, b@x.ru"}


class FakeSMTP:
    log = []

    def __init__(self, host, port, **kw):
        FakeSMTP.log.append(("init", host, port))

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def starttls(self, **kw):
        FakeSMTP.log.append(("starttls",))

    def login(self, user, pw):
        FakeSMTP.log.append(("login", user))

    def send_message(self, msg):
        FakeSMTP.log.append(("send", msg["To"], msg["Subject"]))


class BrokenSMTP(FakeSMTP):
    def login(self, user, pw):
        raise RuntimeError("auth failed secret-pass")


class MailTests(unittest.TestCase):
    def setUp(self):
        FakeSMTP.log = []

    def test_config_missing_returns_none(self):
        self.assertIsNone(load_config({}))
        self.assertIsNone(load_config({"MAIL_USER": "u", "MAIL_PASSWORD": "p"}))

    def test_config_defaults_and_recipients(self):
        cfg = load_config(ENV)
        self.assertEqual((cfg.host, cfg.port, cfg.sender), ("smtp.yandex.ru", 465, "me@yandex.ru"))
        self.assertEqual(cfg.recipients, ("a@x.ru", "b@x.ru"))

    def test_build_message_headers(self):
        msg = build_message("S", "B", load_config(ENV))
        self.assertEqual((msg["Subject"], msg["To"]), ("S", "a@x.ru, b@x.ru"))

    def test_send_not_configured_returns_false(self):
        self.assertFalse(send_mail("s", "b", env={}, ssl_factory=FakeSMTP))
        self.assertEqual(FakeSMTP.log, [])

    def test_send_ssl_465(self):
        self.assertTrue(send_mail("s", "b", env=ENV, ssl_factory=FakeSMTP))
        self.assertEqual([e[0] for e in FakeSMTP.log], ["init", "login", "send"])
        self.assertEqual(FakeSMTP.log[0][1:], ("smtp.yandex.ru", 465))

    def test_send_starttls_587(self):
        env = dict(ENV, MAIL_SMTP_PORT="587")
        self.assertTrue(send_mail("s", "b", env=env, plain_factory=FakeSMTP))
        self.assertEqual([e[0] for e in FakeSMTP.log], ["init", "starttls", "login", "send"])

    def test_send_failure_returns_false_and_hides_password(self):
        with self.assertLogs("services.mail.mailer", level="ERROR") as cm:
            self.assertFalse(send_mail("s", "b", env=ENV, ssl_factory=BrokenSMTP))
        self.assertNotIn("secret-pass", " ".join(cm.output))
        self.assertNotIn("app-pass", " ".join(cm.output))

    def test_summary_all_pass(self):
        subj, body = format_check_summary([evaluate_max("a", 1, 2)], "2026-12-04")
        self.assertTrue(subj.startswith("[OK]"))
        self.assertIn("1 из 1", body)

    def test_summary_with_problems(self):
        res = [evaluate_max("a", 1, 2), evaluate_max("jump", 9, 5, "CRITICAL", "SBER"),
               evaluate_max("fresh", 3, 2, "WARN"), error_result("x", Exception("boom"))]
        subj, body = format_check_summary(res, "run")
        self.assertTrue(subj.startswith("[CRITICAL]"))
        self.assertIn("проблем 3 из 4", subj)
        self.assertIn("jump [SBER]", body)
        self.assertIn("значение 9, порог 5", body)
        self.assertIn("boom", body)

    def test_summary_warn_only(self):
        subj, _ = format_check_summary([evaluate_max("fresh", 3, 2, "WARN")])
        self.assertTrue(subj.startswith("[WARN]"))


if __name__ == "__main__":
    unittest.main()
