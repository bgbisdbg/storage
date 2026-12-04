from dataclasses import dataclass
from typing import Optional

STATUSES = {"PASS", "FAIL", "ERROR"}
SEVERITIES = {"INFO", "WARN", "CRITICAL"}


@dataclass(frozen=True)
class CheckResult:
    check_name: str
    status: str
    severity: str
    object_name: Optional[str] = None
    value: Optional[float] = None
    threshold: Optional[float] = None
    details: str = ""

    def __post_init__(self):
        if self.status not in STATUSES:
            raise ValueError(f"bad status: {self.status}")
        if self.severity not in SEVERITIES:
            raise ValueError(f"bad severity: {self.severity}")


def evaluate_max(check_name, value, threshold, severity="WARN", object_name=None, details=""):
    """PASS, если value <= threshold."""
    status = "PASS" if value <= threshold else "FAIL"
    return CheckResult(check_name, status, severity, object_name, value, threshold, details)


def error_result(check_name, exc, object_name=None):
    """Сама проверка упала: фиксируем ERROR, а не молчим."""
    return CheckResult(check_name, "ERROR", "CRITICAL", object_name, details=str(exc)[:500])


INSERT_SQL = """
INSERT INTO ops.check_result
    (check_run_id, block, check_name, object_name, status, severity, value, threshold, details)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
"""


def save_results(conn, run_id, block, results):
    rows = [(run_id, block, r.check_name, r.object_name, r.status, r.severity,
             r.value, r.threshold, r.details) for r in results]
    with conn.cursor() as cur:
        cur.executemany(INSERT_SQL, rows)
    conn.commit()
    return len(rows)
