import html

TG_LIMIT = 4000  # у Telegram лимит ~4096 символов на сообщение


def split_message(text, limit=TG_LIMIT):
    """Режет длинный текст по переводам строк, не ломая слова."""
    parts, cur = [], ""
    for line in text.split("\n"):
        while len(line) > limit:
            if cur:
                parts.append(cur)
                cur = ""
            parts.append(line[:limit])
            line = line[limit:]
        if len(cur) + len(line) + 1 > limit:
            parts.append(cur)
            cur = line
        else:
            cur = f"{cur}\n{line}" if cur else line
    if cur:
        parts.append(cur)
    return parts


def table_html(cols, rows):
    """Таблица моноширинным блоком <pre> (parse_mode=HTML)."""
    lines = [" | ".join(cols)] + [" | ".join("" if v is None else str(v) for v in r) for r in rows]
    return "<pre>" + html.escape("\n".join(lines)) + "</pre>"
