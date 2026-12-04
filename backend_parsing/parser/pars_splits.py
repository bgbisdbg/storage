"""
MOEX ISS: справочник дроблений и консолидаций -> Postgres (rdv.splits).

Первый поток концепции MOEX -> Postgres -> Kafka: здесь только загрузка в Postgres,
в Kafka уходит KafkaMetods.send_new_rows('moex.splits', source_table='splits').
Второй поток (Kafka -> Greenplum) — DAG wf_kafka_gp_dict_corporate_action.

Ответ ISS: {"splits": {"columns": ["tradedate", "secid", "before", "after"], "data": [[...]]}}.
before/after хранятся как shares_before/shares_after (слова BEFORE/AFTER в SQL не нужны).
src_rk = left(md5('splits|<secid>|<дата>'), 16) — тот же формат, что Parser.generate_src_rk.
Повторная наблюдаемая запись (secid + дата) не обновляется: исправления коэффициента делаются вручную.
"""
import hashlib
from datetime import date

SPLITS_URL = 'https://iss.moex.com/iss/statistics/engines/stock/splits.json?iss.meta=off'
REQUIRED_COLUMNS = ('secid', 'tradedate', 'before', 'after')
TARGET_TABLE = 'splits'
TARGET_COLUMNS = ['SRC_RK', 'SECID', 'TRADEDATE', 'SHARES_BEFORE', 'SHARES_AFTER']
MAX_PAGES = 50


def _find_block(payload):
    for block in payload.values():
        if not isinstance(block, dict):
            continue
        columns = [str(c).lower() for c in block.get('columns', [])]
        if set(REQUIRED_COLUMNS) <= set(columns):
            return block, columns
    raise ValueError('ISS response has no block with columns secid, tradedate, before, after')


def raw_row_count(payload):
    block, _ = _find_block(payload)
    return len(block.get('data', []))


def parse_splits(payload):
    """Разбирает ответ ISS; некорректные строки пропускаются, дубли secid+дата убираются."""
    block, columns = _find_block(payload)
    idx = {name: columns.index(name) for name in REQUIRED_COLUMNS}
    rows, seen = [], set()
    for raw in block.get('data', []):
        try:
            secid = str(raw[idx['secid']]).strip().upper()
            tradedate = date.fromisoformat(str(raw[idx['tradedate']])[:10])
            before = int(raw[idx['before']])
            after = int(raw[idx['after']])
        except (TypeError, ValueError, IndexError):
            continue
        if not secid or before <= 0 or after <= 0 or before == after:
            continue
        if (secid, tradedate) in seen:
            continue
        seen.add((secid, tradedate))
        rows.append({'secid': secid, 'tradedate': tradedate,
                     'shares_before': before, 'shares_after': after})
    return rows


def make_src_rk(secid, tradedate):
    key = '|'.join([TARGET_TABLE, str(secid).strip(), str(tradedate).strip()])
    return hashlib.md5(key.encode('utf-8')).hexdigest()[:16]


def fetch_splits(get_json):
    """get_json(url, params) -> dict. Страницы (start) до пустой или повторной страницы."""
    rows, seen, start = [], set(), 0
    for _ in range(MAX_PAGES):
        payload = get_json(SPLITS_URL, {'start': start} if start else None)
        raw_count = raw_row_count(payload)
        if raw_count == 0:
            break
        fresh = [r for r in parse_splits(payload) if (r['secid'], r['tradedate']) not in seen]
        if not fresh:
            break
        for r in fresh:
            seen.add((r['secid'], r['tradedate']))
        rows.extend(fresh)
        start += raw_count
    return rows


def build_rows(rows, existing_keys):
    """Добавляет SRC_RK, отсекает уже загруженные. Возвращает (строки в порядке TARGET_COLUMNS, ключи)."""
    new_rows, keys = [], []
    for r in rows:
        key = make_src_rk(r['secid'], r['tradedate'])
        if key in existing_keys:
            continue
        new_rows.append([key, r['secid'], r['tradedate'], r['shares_before'], r['shares_after']])
        keys.append(key)
    return new_rows, keys


def load_splits(**context):
    """Точка входа для Airflow: ISS -> rdv.splits (Postgres backend) через те же клиенты, что у остальных потоков."""
    from backend_parsing.parser.norm_request import MyRequest
    from backend_parsing.parser.parser_confg import SqlSripts

    sql = SqlSripts()
    client = MyRequest()
    rows = fetch_splits(lambda url, params: client.get_json(url, params=params))
    if not rows:
        raise ValueError('MOEX ISS returned no splits; nothing loaded')
    new_rows, keys = build_rows(rows, sql.check_double())
    inserted = sql.insert_batch_with_src(TARGET_TABLE, TARGET_COLUMNS, new_rows, keys)
    print(f'MOEX splits: получено {len(rows)}, новых {len(new_rows)}, вставлено {inserted}')
    return inserted or 0
