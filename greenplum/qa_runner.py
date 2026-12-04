"""Блок 2 (тестировщик): раннер SQL-тестов. Тест = один SELECT-файл в qa/<слой>/, ничего не пишет в данные.

Контракт файла: каждая строка результата = одна проверка, колонки строго по порядку:
check_name, object_name, value, warn, crit, higher_is_bad, details.
higher_is_bad = true: плохо, когда value больше порога (дубли, отставание);
false: плохо, когда меньше (число строк). Файлы heavy_*.sql запускаются только в тяжёлые дни.
"""
import os
import re
from pathlib import Path

from greenplum.check_results import INSERT_SQL, CheckResult, error_result

DEFAULT_SQL_DIR = "/opt/airflow/backend_parsing/sql_csripts"
HEAVY_PREFIX = "heavy_"
N_COLUMNS = 7
_FORBIDDEN = re.compile(
    r"\b(insert|update|delete|truncate|drop|alter|create|grant|revoke|copy|vacuum)\b", re.I)


def sql_dir():
    return Path(os.environ.get("QA_SQL_DIR", DEFAULT_SQL_DIR))


def strip_sql(sql):
    """Убирает комментарии и содержимое строковых литералов: по остатку проверяем запрещённые слова."""
    sql = re.sub(r"/\*.*?\*/", " ", sql, flags=re.S)
    sql = re.sub(r"--[^\n]*", " ", sql)
    return re.sub(r"'(?:[^']|'')*'", "''", sql)


def validate_sql(sql):
    """Тест обязан быть одним читающим запросом: SELECT или WITH, без записи и без нескольких команд."""
    body = strip_sql(sql).strip().rstrip(";").strip()
    if not body:
        raise ValueError("пустой SQL-файл")
    if not re.match(r"(select|with)\b", body, re.I):
        raise ValueError("файл должен начинаться с SELECT или WITH")
    if ";" in body:
        raise ValueError("в файле больше одной команды")
    bad = _FORBIDDEN.search(body)
    if bad:
        raise ValueError(f"запрещённое слово: {bad.group(0)}")
    return sql.strip().rstrip(";")


def list_sql_files(layer, heavy=False, base_dir=None):
    folder = Path(base_dir or sql_dir()) / "qa" / layer
    if not folder.is_dir():
        return None
    files = sorted(folder.glob("*.sql"))
    return [f for f in files if heavy or not f.name.startswith(HEAVY_PREFIX)]


def grade(check_name, object_name, value, warn, crit, higher_is_bad=True, details=""):
    """Критичный порог проверяется первым. value=None (пустой результат) = критично."""
    if value is None:
        return CheckResult(check_name, "FAIL", "CRITICAL", object_name,
                           details=(details + " | " if details else "") + "значение NULL (нет данных)")
    if warn is None or crit is None:
        raise ValueError("warn и crit обязательны")
    v, warn, crit = float(value), float(warn), float(crit)
    bad = (lambda x, t: x > t) if higher_is_bad in (None, True) else (lambda x, t: x < t)
    if bad(v, crit):
        return CheckResult(check_name, "FAIL", "CRITICAL", object_name, v, crit, details)
    if bad(v, warn):
        return CheckResult(check_name, "FAIL", "WARN", object_name, v, warn, details)
    return CheckResult(check_name, "PASS", "INFO", object_name, v, warn, details)


def run_sql_file(conn, path):
    """Одна проверка-файл в своей транзакции: ошибка файла = ERROR, остальные файлы идут дальше."""
    path = Path(path)
    try:
        sql = validate_sql(path.read_text(encoding="utf-8"))
        with conn.cursor() as cur:
            cur.execute(sql)
            rows = cur.fetchall()
        conn.rollback()
        if not rows:
            raise ValueError("запрос не вернул строк")
        results = []
        for row in rows:
            if len(row) != N_COLUMNS:
                raise ValueError(f"ожидалось {N_COLUMNS} колонок, получено {len(row)}")
            results.append(grade(*row))
        return results
    except Exception as exc:
        conn.rollback()
        return [error_result(path.stem, exc, path.name)]


def run_layer(conn, layer, heavy=False, base_dir=None):
    files = list_sql_files(layer, heavy, base_dir)
    if not files:
        return [CheckResult(f"qa_{layer}_has_tests", "FAIL", "WARN", f"qa/{layer}",
                            details="нет SQL-тестов для слоя")]
    results = []
    for f in files:
        results.extend(run_sql_file(conn, f))
    return results


def missing_blocks_results(present_blocks, expected_blocks):
    """Слой, от которого нет ни одной строки результата (дочерний поток упал), считаем критичной проблемой."""
    return [CheckResult(f"{b}_ran", "FAIL", "CRITICAL", b, details="поток не записал результаты")
            for b in expected_blocks if b not in set(present_blocks)]


def core_flow_result(state):
    name, obj = "core_flow_last_run", "cf_core_daily_flow"
    if state == "success":
        return CheckResult(name, "PASS", "INFO", obj, details="success")
    if state in ("running", "queued"):
        return CheckResult(name, "FAIL", "WARN", obj, details=f"запуск ещё идёт ({state}): данные могут быть неполными")
    if state is None:
        return CheckResult(name, "FAIL", "WARN", obj, details="запусков не найдено")
    return CheckResult(name, "FAIL", "CRITICAL", obj, details=f"последний запуск: {state}")


DELETE_SQL = "DELETE FROM ops.check_result WHERE check_run_id = %s AND block = %s"


def replace_results(conn, run_id, block, results):
    """Идемпотентная запись: повторный запуск того же run_id заменяет строки блока, а не дублирует."""
    rows = [(run_id, block, r.check_name, r.object_name, r.status, r.severity,
             r.value, r.threshold, r.details) for r in results]
    with conn.cursor() as cur:
        cur.execute(DELETE_SQL, (run_id, block))
        cur.executemany(INSERT_SQL, rows)
    conn.commit()
    return len(rows)
