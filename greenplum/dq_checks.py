"""Блок 2 (тестировщик): технические проверки слоя idl в Greenplum. Только чтение."""
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Callable, Optional

from greenplum.check_results import CheckResult, error_result


def weekday_lag(last_date, today=None):
    """Сколько будних дней между last_date и сегодняшним днём (оба не включаются).
    Нет данных -> None. Выходные не считаются; праздники дают ложный 1-2, поэтому пороги ниже."""
    if last_date is None:
        return None
    today = today or date.today()
    n, d = 0, last_date + timedelta(days=1)
    while d < today:
        if d.isoweekday() < 6:
            n += 1
        d += timedelta(days=1)
    return n


@dataclass(frozen=True)
class SqlCheck:
    name: str
    object_name: str
    sql: str
    warn: float
    crit: float
    higher_is_bad: bool = True
    transform: Optional[Callable] = None
    details: str = ""


def grade(check: SqlCheck, value) -> CheckResult:
    """Сравнивает значение с порогами: критичный порог проверяется первым."""
    if value is None:
        return CheckResult(check.name, "FAIL", "CRITICAL", check.object_name,
                           details="пустой результат (нет данных)")
    v = float(value)
    if check.higher_is_bad:
        crit_hit, warn_hit = v > check.crit, v > check.warn
    else:
        crit_hit, warn_hit = v < check.crit, v < check.warn
    if crit_hit:
        return CheckResult(check.name, "FAIL", "CRITICAL", check.object_name, v, check.crit, check.details)
    if warn_hit:
        return CheckResult(check.name, "FAIL", "WARN", check.object_name, v, check.warn, check.details)
    return CheckResult(check.name, "PASS", "INFO", check.object_name, v, check.warn, check.details)


def run_sql_checks(conn, checks, today=None):
    """Каждая проверка в своей транзакции: ошибка одной не останавливает остальные."""
    results = []
    for c in checks:
        try:
            with conn.cursor() as cur:
                cur.execute(c.sql)
                row = cur.fetchone()
            conn.rollback()
            value = row[0] if row else None
            if c.transform is not None:
                value = c.transform(value, today) if today else c.transform(value)
            results.append(grade(c, value))
        except Exception as exc:
            conn.rollback()
            results.append(error_result(c.name, exc, c.object_name))
    return results


def core_flow_result(state) -> CheckResult:
    """Состояние последнего запуска cf_core_daily_flow: без свежей загрузки проверять данные рано."""
    name, obj = "core_flow_last_run", "cf_core_daily_flow"
    if state == "success":
        return CheckResult(name, "PASS", "INFO", obj, details="success")
    if state in ("running", "queued"):
        return CheckResult(name, "FAIL", "WARN", obj, details=f"запуск ещё идёт ({state}): данные могут быть неполными")
    if state is None:
        return CheckResult(name, "FAIL", "WARN", obj, details="запусков не найдено")
    return CheckResult(name, "FAIL", "CRITICAL", obj, details=f"последний запуск: {state}")


_STOCK_MAX = "(SELECT max(tradedate) FROM idl.stock_daily)"

CHECKS = [
    SqlCheck("stock_daily_freshness_weekdays", "idl.stock_daily",
             "SELECT max(tradedate) FROM idl.stock_daily", warn=1, crit=4, transform=weekday_lag,
             details="пропущено будних дней после последней даты"),
    SqlCheck("bond_daily_freshness_weekdays", "idl.bond_daily",
             "SELECT max(tradedate) FROM idl.bond_daily", warn=1, crit=4, transform=weekday_lag,
             details="пропущено будних дней после последней даты"),
    SqlCheck("stock_features_lag_days", "idl.stock_features",
             f"SELECT {_STOCK_MAX} - (SELECT max(tradedate) FROM idl.stock_features)", warn=3, crit=7,
             details="отставание признаков от цен, дней"),
    SqlCheck("stock_daily_duplicates", "idl.stock_daily",
             "SELECT count(*) FROM (SELECT 1 FROM idl.stock_daily GROUP BY hk_ticker, tradedate "
             "HAVING count(*) > 1) t", warn=0, crit=0, details="дублей по (hk_ticker, tradedate)"),
    SqlCheck("bond_daily_duplicates", "idl.bond_daily",
             "SELECT count(*) FROM (SELECT 1 FROM idl.bond_daily GROUP BY hk_bond, tradedate "
             "HAVING count(*) > 1) t", warn=0, crit=0, details="дублей по (hk_bond, tradedate)"),
    SqlCheck("stock_daily_null_close_traded", "idl.stock_daily",
             "SELECT count(*) FROM idl.stock_daily WHERE traded_flg AND (close IS NULL OR adj_close IS NULL)",
             warn=0, crit=10, details="торговых дней без close или adj_close"),
    SqlCheck("stock_daily_nonpositive_price", "idl.stock_daily",
             "SELECT count(*) FROM idl.stock_daily WHERE traded_flg AND close <= 0",
             warn=0, crit=0, details="торговых дней с ценой <= 0"),
    SqlCheck("stock_daily_rows_ratio_last_vs_prev", "idl.stock_daily",
             "SELECT round(a.n::numeric / nullif(b.n, 0), 3) FROM "
             f"(SELECT count(*) AS n FROM idl.stock_daily WHERE traded_flg AND tradedate = {_STOCK_MAX}) a, "
             "(SELECT count(*) AS n FROM idl.stock_daily WHERE traded_flg AND tradedate = "
             f"(SELECT max(tradedate) FROM idl.stock_daily WHERE tradedate < {_STOCK_MAX})) b",
             warn=0.9, crit=0.5, higher_is_bad=False,
             details="торговых строк в последний день / в предыдущий"),
]
