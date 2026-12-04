"""Простые правила: вердикт и прогнозный диапазон по акциям и ОФЗ.

Только стандартная библиотека. Вердикты считает код, а не языковая модель:
GigaChat лишь пишет краткое резюме. Копия файла лежит в greenplum/ и bots/common/ -
правки вносить в обе.
"""
import math

DISCLAIMER = (
    "Это расчёт по историческим данным и простым правилам, а не гарантия и не "
    "индивидуальная инвестиционная рекомендация. Решение за вами."
)

BUY, HOLD, WAIT, AVOID = "ПОКУПКА", "ДЕРЖАТЬ", "ЖДАТЬ", "ОСТОРОЖНО"
VERDICT_HINT = {
    BUY: "можно присматриваться к покупке",
    HOLD: "тренд скорее вверх, держать",
    WAIT: "чёткого сигнала нет, лучше подождать",
    AVOID: "не покупать, держателям стоит подумать о сокращении",
}
ORDER = [BUY, HOLD, WAIT, AVOID]
TRADING_DAYS_YEAR = 252
FORECAST_DAYS = 5


def num(v):
    try:
        return None if v is None else float(v)
    except (TypeError, ValueError):
        return None


def money(x):
    if x is None:
        return "н/д"
    s = f"{x:,.0f}" if abs(x) >= 1000 else f"{x:,.2f}"
    return s.replace(",", " ")


def dec(x, n=1):
    return "н/д" if x is None else f"{x:.{n}f}".replace(".", ",")


def _cap(s):
    return s[:1].upper() + s[1:]


def stock_advice(r):
    close, sma50 = num(r.get("close")), num(r.get("sma_50"))
    macd, rsi, hv = num(r.get("macd_hist")), num(r.get("rsi")), num(r.get("hv_20"))
    above200 = r.get("above_sma200")
    score, why = 0, []

    if above200 is True:
        score += 1
        why.append("цена выше средней за 200 дней")
    elif above200 is False:
        score -= 1
        why.append("цена ниже средней за 200 дней")
    if close is not None and sma50 is not None:
        if close > sma50:
            score += 1
            why.append("выше средней за 50 дней")
        else:
            score -= 1
            why.append("ниже средней за 50 дней")
    if macd is not None:
        if macd > 0:
            score += 1
            why.append("импульс положительный")
        else:
            score -= 1
            why.append("импульс отрицательный")
    if rsi is not None:
        if rsi < 35:
            score += 1
            why.append(f"акция перепродана (RSI {dec(rsi)})")
        elif rsi > 70:
            score -= 1
            why.append(f"акция перегрета (RSI {dec(rsi)})")

    verdict = BUY if score >= 3 else HOLD if score >= 1 else WAIT if score >= -1 else AVOID
    low = high = None
    if close is not None and hv is not None:
        # hv_20 - годовая волатильность в %, переводим в диапазон на FORECAST_DAYS дней (±1 сигма)
        sigma = hv / 100 * math.sqrt(FORECAST_DAYS / TRADING_DAYS_YEAR)
        low, high = close * (1 - sigma), close * (1 + sigma)
    return {"secid": r.get("secid"), "verdict": verdict, "score": score, "why": why,
            "close": close, "low": low, "high": high}


def render_stock(a):
    rng = (f" Обычный диапазон на неделю: {money(a['low'])}-{money(a['high'])} ₽."
           if a["low"] is not None else "")
    return (f"{a['secid']} - {a['verdict']}: цена {money(a['close'])} ₽. "
            f"{_cap('; '.join(a['why']))}.{rng}")


def risk_level(d):
    if d is None:
        return "н/д"
    return "низкий" if d < 1 else "средний" if d < 3 else "высокий"


CLASS_NOTE = {
    "ofz_pk": "купон плавающий, ценовой риск от ставок мал",
    "ofz_in": "номинал индексируется на инфляцию",
    "ofz_cny": "номинал привязан к юаню",
}


def ofz_advice(r):
    z = num(r.get("g_spread_z_60"))
    dur, days = num(r.get("duration_years")), num(r.get("days_to_maturity"))
    if z is not None and z >= 1.5:
        verdict, why = BUY, "дешевле, чем обычно, относительно кривой ОФЗ"
    elif z is not None and z <= -1.5:
        verdict, why = AVOID, "дороже, чем обычно, относительно кривой ОФЗ - не гнаться"
    else:
        verdict, why = WAIT, "цена в обычном диапазоне относительно кривой ОФЗ"
    return {"secid": r.get("secid"), "name": r.get("shortname") or r.get("secid"),
            "verdict": verdict, "why": why, "yield": num(r.get("yield_eff")),
            "price": num(r.get("clean_price_pct")), "dur": dur, "risk": risk_level(dur),
            "years": None if days is None else days / 365,
            "note": CLASS_NOTE.get(r.get("bond_class"), "")}


def render_ofz(a):
    parts = [f"{a['name']} ({a['secid']}) - {a['verdict']}: {a['why']}.",
             f"Доходность {dec(a['yield'], 2)}% годовых, цена {dec(a['price'], 2)}% от номинала"
             + (f", до погашения {dec(a['years'])} г" if a["years"] is not None else "") + "."]
    if a["dur"] is not None:
        parts.append(f"Риск ставок {a['risk']}: при росте ставок на 1 п.п. "
                     f"цена упадёт примерно на {dec(a['dur'])}%.")
    if a["note"]:
        parts.append(_cap(a["note"]) + ".")
    return " ".join(parts)


def _group(items, render):
    out = []
    for v in ORDER:
        grp = [x for x in items if x["verdict"] == v]
        if grp:
            out.append(f"{v} ({VERDICT_HINT[v]}):")
            out.extend("- " + render(x) for x in grp)
            out.append("")
    return "\n".join(out).strip() or "(нет данных)"


def build_sections(stock_rows, ofz_rows):
    stocks = sorted((stock_advice(r) for r in stock_rows), key=lambda a: -a["score"])
    ofz = [ofz_advice(r) for r in ofz_rows]
    facts = {
        "stocks": {v: sum(a["verdict"] == v for a in stocks) for v in ORDER},
        "ofz": {v: sum(a["verdict"] == v for a in ofz) for v in ORDER},
    }
    body = "АКЦИИ\n" + _group(stocks, render_stock) + "\n\nОФЗ\n" + _group(ofz, render_ofz)
    return facts, body


def compose(summary, body):
    return f"КОРОТКО\n{summary.strip()}\n\n{body}\n\n{DISCLAIMER}"
