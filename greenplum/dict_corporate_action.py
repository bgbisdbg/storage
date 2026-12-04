"""
Загрузка справочника дроблений и консолидаций Мосбиржи (ISS) -> dict.corporate_action.

Источник: https://iss.moex.com/iss/statistics/engines/stock/splits
Колонки: tradedate, secid, before, after. split_coef = after / before:
  1 -> 10 даёт 10, 5000 -> 1 даёт 0.0002 (как в idl_stock_daily.sql).

Перед сохранением запись сверяется с ценами rdv.bridge_stock:
  first_close * split_coef / prev_close - 1 в пределах +-35% -> verified_primary,
  иначе detected_needs_review (в расчёт не попадает).
Если цен нет (нет бумаги в данных или история короче) -> loaded_from_moex_iss.
Ручные и уже подтверждённые записи не перезаписываются и не понижаются.
"""
import logging
from collections import Counter
from datetime import date
from decimal import Decimal

ISS_SPLITS_URL = 'https://iss.moex.com/iss/statistics/engines/stock/splits.json'
ISS_REF = 'https://iss.moex.com/iss/statistics/engines/stock/splits'
REQUIRED_COLUMNS = ('secid', 'tradedate', 'before', 'after')
MAX_PRICE_RESIDUAL = 0.35
MAX_PAGES = 50
SOURCE_SYSTEM = 'moex_iss'
LOADER_NAME = 'wf_load_dict_corporate_action'

MAP_SQL = "SELECT DISTINCT secid, hk_ticker FROM rdv.bridge_stock WHERE secid IS NOT NULL"

PRICE_SQL = """
SELECT
    (SELECT close_price FROM rdv.bridge_stock
      WHERE hk_ticker = %(hk)s AND tradedate < %(d)s
        AND NOT coalesce(deleted_flg, false) AND close_price > 0
      ORDER BY tradedate DESC LIMIT 1),
    (SELECT close_price FROM rdv.bridge_stock
      WHERE hk_ticker = %(hk)s AND tradedate >= %(d)s
        AND NOT coalesce(deleted_flg, false) AND close_price > 0
      ORDER BY tradedate ASC LIMIT 1)
"""

INSERT_SQL = """
INSERT INTO dict.corporate_action (
    hk_ticker, secid, effective_date, action_type, split_coef,
    verification_status, source_system, source_ref, source_note, checked_by, checked_at
)
SELECT %(hk)s, %(secid)s, %(d)s, %(action)s, %(coef)s,
       %(status)s, %(source)s, %(ref)s, %(note)s, %(by)s, now()
WHERE NOT EXISTS (
    SELECT 1 FROM dict.corporate_action
    WHERE hk_ticker = %(hk)s AND effective_date = %(d)s
)
"""

UPDATE_SQL = """
UPDATE dict.corporate_action
SET split_coef = %(coef)s, action_type = %(action)s,
    verification_status = %(status)s, source_note = %(note)s, checked_at = now()
WHERE hk_ticker = %(hk)s AND effective_date = %(d)s
  AND source_system = %(source)s
  AND verification_status IN ('loaded_from_moex_iss', 'detected_needs_review')
"""


def _find_block(payload: dict):
    for block in payload.values():
        if not isinstance(block, dict):
            continue
        columns = [str(c).lower() for c in block.get('columns', [])]
        if set(REQUIRED_COLUMNS) <= set(columns):
            return block, columns
    raise ValueError('ISS response has no block with columns secid, tradedate, before, after')


def raw_row_count(payload: dict) -> int:
    block, _ = _find_block(payload)
    return len(block.get('data', []))


def parse_splits(payload: dict) -> list:
    """Разбирает ответ ISS; некорректные строки пропускаются, дубли secid+дата убираются."""
    block, columns = _find_block(payload)
    idx = {name: columns.index(name) for name in REQUIRED_COLUMNS}
    rows, seen = [], set()
    for raw in block.get('data', []):
        try:
            secid = str(raw[idx['secid']]).strip()
            effective = date.fromisoformat(str(raw[idx['tradedate']])[:10])
            before = int(raw[idx['before']])
            after = int(raw[idx['after']])
        except (TypeError, ValueError, IndexError):
            continue
        if not secid or before <= 0 or after <= 0 or before == after:
            continue
        key = (secid, effective)
        if key in seen:
            continue
        seen.add(key)
        coef = Decimal(after) / Decimal(before)
        rows.append({
            'secid': secid, 'effective_date': effective,
            'before': before, 'after': after, 'split_coef': coef,
            'action_type': 'split' if coef > 1 else 'consolidation',
        })
    return rows


def fetch_splits(session=None) -> list:
    """Загружает справочник ISS постранично (параметр start) до пустой или повторной страницы."""
    if session is None:
        import requests
        session = requests.Session()
    rows, seen, start = [], set(), 0
    for _ in range(MAX_PAGES):
        resp = session.get(ISS_SPLITS_URL, params={'iss.meta': 'off', 'start': start}, timeout=60)
        resp.raise_for_status()
        payload = resp.json()
        raw_count = raw_row_count(payload)
        if raw_count == 0:
            break
        fresh = [r for r in parse_splits(payload) if (r['secid'], r['effective_date']) not in seen]
        if not fresh:
            break
        for r in fresh:
            seen.add((r['secid'], r['effective_date']))
        rows.extend(fresh)
        start += raw_count
    return rows


def classify(split_coef, prev_close, first_close):
    """Возвращает (статус, остаточное движение цены после применения коэффициента)."""
    if prev_close is None or first_close is None or float(prev_close) <= 0 or float(first_close) <= 0:
        return 'loaded_from_moex_iss', None
    residual = float(first_close) * float(split_coef) / float(prev_close) - 1
    status = 'verified_primary' if abs(residual) <= MAX_PRICE_RESIDUAL else 'detected_needs_review'
    return status, residual


def run(conn, rows=None) -> dict:
    """Загружает записи в dict.corporate_action на переданном соединении (psycopg2)."""
    rows = fetch_splits() if rows is None else rows
    if not rows:
        raise ValueError('MOEX ISS returned no splits; dict.corporate_action was not changed')
    stats = Counter()
    with conn.cursor() as cur:
        cur.execute(MAP_SQL)
        mapping = {}
        for secid, hk in cur.fetchall():
            mapping.setdefault(secid, set()).add(hk)
        for row in rows:
            hks = mapping.get(row['secid'])
            if not hks:
                stats['skipped_not_in_stock_universe'] += 1
                continue
            if len(hks) > 1:
                stats['skipped_ambiguous_ticker'] += 1
                continue
            hk = next(iter(hks))
            cur.execute(PRICE_SQL, {'hk': hk, 'd': row['effective_date']})
            prev_close, first_close = cur.fetchone()
            status, residual = classify(row['split_coef'], prev_close, first_close)
            if residual is None:
                note = f"MOEX ISS split {row['before']}->{row['after']}; no prices to validate"
            else:
                note = (f"MOEX ISS split {row['before']}->{row['after']}; "
                        f"price check residual {residual:+.4f}")
            params = {
                'hk': hk, 'secid': row['secid'], 'd': row['effective_date'],
                'action': row['action_type'], 'coef': row['split_coef'], 'status': status,
                'source': SOURCE_SYSTEM, 'ref': ISS_REF, 'note': note, 'by': LOADER_NAME,
            }
            cur.execute(INSERT_SQL, params)
            if cur.rowcount:
                stats[f'inserted_{status}'] += 1
            else:
                cur.execute(UPDATE_SQL, params)
                stats[f'revalidated_{status}' if cur.rowcount else 'unchanged_or_manual'] += 1
            if status == 'detected_needs_review':
                logging.warning('Corporate action needs review: %s %s coef=%s %s',
                                row['secid'], row['effective_date'], row['split_coef'], note)
    conn.commit()
    logging.info('dict.corporate_action load: %s', dict(stats))
    return dict(stats)


def load_dict_corporate_action(**context) -> dict:
    """Точка входа для Airflow PythonOperator."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    conn = PostgresHook(postgres_conn_id='greenplum').get_conn()
    try:
        return run(conn)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
