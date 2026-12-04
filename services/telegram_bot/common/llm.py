import asyncio

from gigachat import GigaChat
from gigachat.models import Chat, Messages, MessagesRole

from common.config import env


def _to_text(content):
    if isinstance(content, str):
        return content
    return "\n".join((getattr(p, "text", None) or "") for p in (content or []))


def _ask(system, user):
    chat = Chat(
        messages=[
            Messages(role=MessagesRole.SYSTEM, content=system),
            Messages(role=MessagesRole.USER, content=user),
        ],
        temperature=0.2,
        max_tokens=2000,
    )
    with GigaChat(
        base_url=env("GIGACHAT_BASE_URL", "https://api.giga.chat/v1"),
        credentials=env("CLIENT_SECRET"),
        scope=env("GIGACHAT_SCOPE", "GIGACHAT_API_PERS"),
        model=env("GIGACHAT_MODEL", "GigaChat-3-Ultra"),
        verify_ssl_certs=env("GIGACHAT_VERIFY_SSL_CERTS", "false").lower() in ("1", "true", "yes"),
        timeout=float(env("GIGACHAT_TIMEOUT", "180")),
    ) as client:
        return _to_text(client.chat(chat).choices[0].message.content)


async def ask(system, user):
    """Синхронный SDK запускаем в потоке, чтобы не блокировать бота."""
    return await asyncio.to_thread(_ask, system, user)
