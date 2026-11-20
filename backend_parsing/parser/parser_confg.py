import hashlib
import json
import math
import threading
import time
from collections import defaultdict
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

import psycopg
import pandas as pd
import requests
from datetime import date, timedelta
from backend_parsing.parser.norm_request import MyRequest
from airflow.providers.postgres.hooks.postgres import PostgresHook

urls = {
    # без борда в пути: MOEX отдаёт все борды (ETF до 22.06.2026 торговались на TQTF), лишние отсекаются по rdv.trading_platform
    'wf_loading_stocks_kafka_dag': "https://iss.moex.com/iss/history/engines/stock/markets/shares/securities/{ticker}.json?iss.meta=off&from={from_date}&till={to_date}",
    'wf_loading_dividends_kafka_dag': "https://iss.moex.com/iss/securities/{ticker}/dividends.json?iss.meta=off&from={from_date}",
    'wf_loading_bonds_kafka_dag': "https://iss.moex.com/iss/history/engines/stock/markets/bonds/securities/{ticker}.json?iss.meta=off&from={from_date}&till={to_date}"
}


# «Все бумаги рынка за один день» — для ежедневной дельты.
# Облигации: ~35 запросов в день вместо ~2600, акции: ~6 вместо ~60.
# У дивидендов такого запроса у MOEX нет — они всегда грузятся по тикеру.
urls_by_date = {
    'wf_loading_stocks_kafka_dag': "https://iss.moex.com/iss/history/engines/stock/markets/shares/securities.json?iss.meta=off&date={date}",
    'wf_loading_bonds_kafka_dag': "https://iss.moex.com/iss/history/engines/stock/markets/bonds/securities.json?iss.meta=off&date={date}",
}


# Натуральный ключ для src_rk по каждой целевой таблице (имена колонок в верхнем регистре, как в common_cols)
SRC_RK_KEYS = {
    'stocks': ('SECID', 'TRADEDATE'),
    'dividends': ('SECID', 'REGISTRYCLOSEDATE'),
    'bonds': ('SECID', 'TRADEDATE'),
}


# Колонка с датой для каждой целевой таблицы (для дивидендов это registryclosedate)
TIME_COLUMNS = {
    'stocks': 'tradedate',
    'dividends': 'registryclosedate',
    'bonds': 'tradedate',
}

# С какой даты грузить тикер, по которому в базе ещё нет данных
DEFAULT_FROM_DATE = '2022-01-01'

# Пауза между запросами к MOEX ISS, сек
MOEX_REQUEST_PAUSE = 0.1

# Если последняя загруженная дата тикера не старше стольких дней — он кандидат на загрузку «по дате»,
# иначе (новый тикер, долгий пропуск, from_date в conf) — отдельными запросами по тикеру
DATE_MODE_MAX_LAG_DAYS = 30

# Примерно строк в ответе «весь рынок за день» (MOEX отдаёт по 100 на страницу)
MARKET_ROWS_PER_DAY = {
    'wf_loading_stocks_kafka_dag': 550,
    'wf_loading_bonds_kafka_dag': 3500,
}
# Страница «весь рынок» отвечает ~1–2.5 c, запрос по одному тикеру ~0.2 c — примерно в 5 раз дольше.
# Режим «по дате» включается, только если он дешевле: дни * страниц_в_день * 5 < число тикеров.
MARKET_PAGE_COST = 5

# Сколько параллельных запросов к MOEX
MOEX_WORKERS = 4

# Если у бумаги в один день несколько бордов, в таблицу попадает один (src_rk = таблица|secid|дата).
# Берём борд, который раньше в списке; неизвестные — в конце.
BOARD_PRIORITY = ('TQBR', 'TQTF', 'TQCB', 'TQOB', 'TQRD', 'TQOY', 'TQIR', 'TQOD', 'EQBR', 'FQBR', 'TQNB', 'TQIF')
_BOARD_RANK = {board: i for i, board in enumerate(BOARD_PRIORITY)}

# Защита от бесконечного цикла пагинации (100 строк на страницу → до 100 000 строк на тикер)
MOEX_MAX_PAGES = 1000

class Pandas_operator():

    def get_filtered_data_pandas(self, target_columns, moex_columns, moex_data):
        moex_columns_upper = [col.upper() for col in moex_columns]
        target_columns_upper = [col.upper() for col in target_columns]

        # dtype=object: без него колонка int с пропусками становится float (19 -> 19.0) и большие суммы теряют точность
        df = pd.DataFrame(moex_data, columns=moex_columns_upper, dtype=object)

        common_cols = [col for col in target_columns_upper if col in df.columns]
        df_filtered = df[common_cols].astype(object).where(pd.notna(df[common_cols]), None)

        return common_cols, df_filtered.values.tolist()


class SqlSripts():

    def __init__(self):
        self.hook = PostgresHook(postgres_conn_id='postgres-db')

    def get_connection(self):
        return self.hook.get_conn()

    def to_perform(self, query, rows=None, only_first_column=False):
        conn = self.get_connection()
        try:
            with conn.cursor() as cur:
                if rows is not None and len(rows) > 0:
                    cur.executemany(query, rows)
                    inserted = cur.rowcount
                    conn.commit()
                    return inserted
                elif rows is not None and len(rows) == 0:
                    print("Нет данных для вставки")
                    return 0
                else:
                    cur.execute(query)
                    result = cur.fetchall()
                    if only_first_column:
                        result_list = [row[0] for row in result]
                    else:
                        result_list = [row for row in result]
                    conn.commit()
                    return result_list
        except Exception as e:
            conn.rollback()
            print(f"Ошибка: {e}")
            return None

    def sql_select_target_colum(self, column, table_name):

        query = f"SELECT {column} FROM rdv.{table_name}"
        result = self.to_perform(query, only_first_column=True)
        return result

    def sql_select_all_colum(self, target_table, scheme=None):
        if scheme is None:
            scheme = "'rdv'"
        else:
            scheme
        query = f"""
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = {scheme}
            AND table_name = '{target_table}'
            ORDER BY ordinal_position
        """
        result = self.to_perform(query, only_first_column=True)
        return result

    def check_double(self):
        query = 'SELECT src_rk FROM rdv.src;'
        result = self.to_perform(query, only_first_column=True)
        return set(result or [])


    def inser_data(self, json_data=None, columns=None, key=None, table_name=None):
        if json_data is not None:
            columns_list = json_data['columns']
            rows = json_data['data']

            columns_str = ', '.join([f'"{col.lower()}"' for col in columns_list])
            placeholders = ', '.join(['%s'] * len(columns_list))

            query = f"INSERT INTO rdv.{table_name} ({columns_str}) VALUES ({placeholders}) ON CONFLICT DO NOTHING"
            return self.to_perform(query, rows)
        elif json_data is None and columns[0] == 'SRC_RK':
            rows = [(k,) for k in key]
            columns_str = columns[0].lower()
            placeholders = ', '.join(['%s'])

            query = f"INSERT INTO rdv.{table_name} ({columns_str}) VALUES ({placeholders}) ON CONFLICT DO NOTHING"

            return self.to_perform(query, rows)


    def insert_batch_with_src(self, table_name, columns, rows, keys):
        """
        Вставляет ключи в rdv.src и строки в rdv.<table_name> в одной транзакции.
        Если вставка строк упадёт, ключи в rdv.src тоже откатятся,
        и при следующем запуске эти строки не будут ошибочно считаться загруженными.
        """
        if not rows:
            return 0

        columns_str = ', '.join([f'"{col.lower()}"' for col in columns])
        placeholders = ', '.join(['%s'] * len(columns))
        query_src = "INSERT INTO rdv.src (src_rk) VALUES (%s) ON CONFLICT DO NOTHING"
        query_rows = f"INSERT INTO rdv.{table_name} ({columns_str}) VALUES ({placeholders}) ON CONFLICT DO NOTHING"

        conn = self.get_connection()
        try:
            with conn.cursor() as cur:
                cur.executemany(query_src, [(k,) for k in keys])
                cur.executemany(query_rows, rows)
                inserted = cur.rowcount
            conn.commit()
            return inserted
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def select_max_date_by_secid(self, target_table):
        """{secid: последняя загруженная дата} по целевой таблице"""
        time_column = TIME_COLUMNS[target_table]
        query = f"SELECT secid, MAX({time_column}) FROM rdv.{target_table} GROUP BY secid"
        result = self.to_perform(query)
        if result is None:
            raise RuntimeError(f"Не удалось получить последние даты из rdv.{target_table}")
        return {secid: max_date for secid, max_date in result}

    def select_platforms(self):
        result = self.to_perform("SELECT platform_name FROM rdv.trading_platform", only_first_column=True)
        return set(result or [])

    def select_numeric_limits(self, target_table):
        """{COLUMN: (предел по модулю, scale)} для numeric(p,s) колонок rdv.<target_table>"""
        query = f"""
            SELECT upper(column_name), numeric_precision, numeric_scale
            FROM information_schema.columns
            WHERE table_schema = 'rdv' AND table_name = '{target_table}'
              AND data_type = 'numeric' AND numeric_precision IS NOT NULL
        """
        result = self.to_perform(query)
        if result is None:
            raise RuntimeError(f"Не удалось получить типы колонок rdv.{target_table}")
        return {col: (10 ** (prec - (scale or 0)), scale or 0) for col, prec, scale in result}

    def select_finished_secids(self, target_table):
        """
        Бумаги, по которым история уже закончилась и запрашивать MOEX незачем.
        Сейчас это только облигации: погашены и загружены почти до даты погашения.
        """
        if target_table != 'bonds':
            return set()
        query = f"""
            SELECT secid FROM rdv.bonds
            GROUP BY secid
            HAVING MAX(matdate) < CURRENT_DATE
               AND MAX(tradedate) >= MAX(matdate) - {DATE_MODE_MAX_LAG_DAYS}
        """
        result = self.to_perform(query, only_first_column=True)
        if result is None:
            raise RuntimeError("Не удалось получить погашенные облигации из rdv.bonds")
        return set(result)

class FlowParams():

    def flow_column(self, flow_name):
        if flow_name == 'wf_loading_stocks_kafka_dag':  # Поток для цен
            column = 'tickers_name'
            table_name = 'tickers'
            target_table = 'stocks'
            first_key = 'history'
            return column, table_name, target_table, first_key
        elif flow_name == 'wf_loading_dividends_kafka_dag':  # Поток для дивидендов
            column = 'tickers_name'
            table_name = 'tickers'
            target_table = 'dividends'
            first_key = 'dividends'
            return column, table_name, target_table, first_key
        elif flow_name == 'wf_loading_bonds_kafka_dag':  # Поток по облигациям
            column = 'tickers_bonds'
            table_name = 'tickers_bonds'
            target_table = 'bonds'
            first_key = 'history'
            return column, table_name, target_table, first_key
        elif flow_name == 'wf_loading_tickers_bonds':  # Поток для тикеров облицгаций
            column = 'tickers_bonds'
            table_name = 'tickers_bonds'
            target_table = 'tickers_bonds'
            first_key = 'history'
            return column, table_name, target_table, first_key


class Parser:

    def __init__(self):
        self.sql = SqlSripts()
        self.flow_params = FlowParams()
        self.pand_operator = Pandas_operator()
        # requests.Session не потокобезопасен: у каждого потока свой клиент
        self.request_factory = MyRequest
        self._local = threading.local()

    def _client(self):
        client = getattr(self._local, 'client', None)
        if client is None:
            client = self._local.client = self.request_factory()
        return client

    def fetch_moex(self, url, first_key):
        """
        Забирает все страницы ответа MOEX ISS.
        history-эндпоинты отдают по 100 строк и блок '<first_key>.cursor' с INDEX/TOTAL/PAGESIZE.
        Если курсора нет (например, дивиденды) — это один запрос.
        """
        client = self._client()
        moex_columns = None
        moex_data = []
        start = 0

        for page in range(MOEX_MAX_PAGES):
            data = client.get_json(url, params={'start': start} if start else None)
            block = data.get(first_key)
            if block is None:
                # MOEX не знает тикер: вместо блока first_key отдаёт карточку бумаги (description/boards)
                print(f"⚠️ В ответе MOEX нет блока '{first_key}' (пришло: {list(data.keys())}), {url}")
                break
            if moex_columns is None:
                moex_columns = block['columns']
            moex_data.extend(block['data'])

            cursor = data.get(f'{first_key}.cursor')
            if not cursor or not cursor.get('data'):
                break

            cur = dict(zip(cursor['columns'], cursor['data'][0]))
            start = cur['INDEX'] + cur['PAGESIZE']
            if start >= cur['TOTAL'] or not block['data']:
                break

            time.sleep(MOEX_REQUEST_PAUSE)
        else:
            raise RuntimeError(f"Превышен лимит страниц ({MOEX_MAX_PAGES}) для {url}")

        return moex_columns or [], moex_data

    def _parallel(self, func, items, workers=MOEX_WORKERS):
        """
        Выполняет func(item) в нескольких потоках и отдаёт (item, result, error) по мере готовности.
        В работе не больше workers*2 задач, чтобы при медленной вставке в БД ответы не копились в памяти.
        """
        items = iter(items)
        with ThreadPoolExecutor(max_workers=workers) as executor:
            running = {}

            def submit_next():
                for item in items:
                    running[executor.submit(func, item)] = item
                    return True
                return False

            for _ in range(workers * 2):
                if not submit_next():
                    break

            while running:
                done, _ = wait(running, return_when=FIRST_COMPLETED)
                for future in done:
                    item = running.pop(future)
                    try:
                        yield item, future.result(), None
                    except Exception as e:
                        yield item, None, e
                    submit_next()

    def iter_data(self, conf, from_date=None, to_date=None):
        """
        Отдаёт данные по одному тикеру за раз: (ticker, ticker_from, common_cols, rows, error).
        error != None — тикер не загрузился (ошибка запроса), остальные поля None.

        from_date=None  → автоматический режим:
            - тикеры, загруженные не больше DATE_MODE_MAX_LAG_DAYS дней назад, — «по дате»
              (один запрос на весь рынок за каждый день, если поток это поддерживает);
            - новые и отставшие тикеры — по тикеру, со своей последней даты или DEFAULT_FROM_DATE;
            - погашенные облигации с полной историей пропускаются.
        from_date='...' → все тикеры по тикеру с этой даты (разовая дозагрузка).
        """
        column, table_name, target_table, first_key = self.flow_params.flow_column(conf)

        ticker_list = self.sql.sql_select_target_colum(column, table_name)
        target_colums = self.sql.sql_select_all_colum(target_table)
        if not ticker_list or not target_colums:
            raise RuntimeError(f"Пустой список тикеров rdv.{table_name} или колонок rdv.{target_table}")

        to_date = to_date or date.today().strftime('%Y-%m-%d')
        to_dt = date.fromisoformat(str(to_date))

        if from_date:
            last_dates, finished, date_url = {}, set(), None
        else:
            last_dates = self.sql.select_max_date_by_secid(target_table)
            finished = self.sql.select_finished_secids(target_table)
            date_url = urls_by_date.get(conf)

        candidates, by_ticker = [], []
        for ticker in ticker_list:
            if ticker in finished:
                continue
            last = last_dates.get(ticker)
            if date_url and last and (to_dt - last).days <= DATE_MODE_MAX_LAG_DAYS:
                candidates.append(ticker)
            else:
                by_ticker.append(ticker)

        by_date, lagging = self._split_by_date(conf, candidates, last_dates, to_dt)
        if lagging:
            print(f"{target_table}: {len(lagging)} отставших тикеров (последняя дата раньше "
                  f"{min(last_dates[t] for t in by_date) if by_date else '-'}) — по тикеру")
        by_ticker = lagging + by_ticker

        print(f"{target_table}: по дате {len(by_date)}, по тикеру {len(by_ticker)}, "
              f"пропущено погашенных {len(finished & set(ticker_list))}")

        if by_date:
            yield from self._iter_by_date(date_url, first_key, target_colums, by_date, last_dates, to_dt)
        if by_ticker:
            yield from self._iter_by_ticker(urls[conf], first_key, target_colums, by_ticker,
                                            last_dates, from_date, to_date)

    def _split_by_date(self, conf, candidates, last_dates, to_dt):
        """
        Делит кандидатов на «по дате» и «по тикеру» так, чтобы запросов было меньше всего.
        Для каждой возможной даты начала: стоимость = дни * страниц_в_день * MARKET_PAGE_COST
        + число тикеров, отставших сильнее (их грузим по тикеру).
        Один давно не торговавшийся тикер не тянет весь рынок на месяц назад.
        """
        if not candidates:
            return [], []
        pages_per_day = -(-MARKET_ROWS_PER_DAY.get(conf, 100) // 100)
        ordered = sorted(candidates, key=lambda t: last_dates[t])

        best_cost, best_i = len(ordered), None  # вариант «всё по тикеру»
        for i, ticker in enumerate(ordered):
            if i and last_dates[ticker] == last_dates[ordered[i - 1]]:
                continue
            days = (to_dt - last_dates[ticker]).days + 1
            cost = days * pages_per_day * MARKET_PAGE_COST + i
            if cost < best_cost:
                best_cost, best_i = cost, i

        if best_i is None:
            return [], ordered
        return ordered[best_i:], ordered[:best_i]

    def _iter_by_ticker(self, url_template, first_key, target_colums, tickers, last_dates, from_date, to_date):
        def ticker_from_date(ticker):
            if from_date:
                return from_date
            if last_dates.get(ticker):
                return last_dates[ticker].strftime('%Y-%m-%d')
            return DEFAULT_FROM_DATE

        def fetch(ticker):
            url = url_template.format(ticker=ticker, from_date=ticker_from_date(ticker), to_date=to_date)
            return self.fetch_moex(url, first_key)

        for ticker, result, error in self._parallel(fetch, tickers):
            ticker_from = ticker_from_date(ticker)
            if error is not None:
                yield ticker, ticker_from, None, None, error
                continue
            moex_columns, moex_data = result
            if not moex_data:
                print(f"⚠️ {ticker}: MOEX не вернул данных с {ticker_from}, пропускаю")
                continue
            common_cols, filtered_rows = self.pand_operator.get_filtered_data_pandas(
                target_colums, moex_columns, moex_data
            )
            yield ticker, ticker_from, common_cols, filtered_rows, None

    def _iter_by_date(self, url_template, first_key, target_colums, tickers, last_dates, to_dt):
        """
        Один запрос на весь рынок за каждый день с самой ранней из последних дат до to_dt.
        Если хоть один день не скачался — падаем до вставки, чтобы не оставить дыру:
        следующий запуск начнёт с max(tradedate) и пропущенный день уже не догрузит.
        """
        start_dt = min(last_dates[t] for t in tickers)
        days = [(start_dt + timedelta(days=i)).isoformat() for i in range((to_dt - start_dt).days + 1)]
        wanted = set(tickers)

        moex_columns = None
        grouped = defaultdict(list)
        failed_days = []

        def fetch_page(task):
            day, start = task
            data = self._client().get_json(url_template.format(date=day), params={'start': start} if start else None)
            time.sleep(MOEX_REQUEST_PAUSE)
            block = data.get(first_key)
            if block is None:
                raise RuntimeError(f"нет блока '{first_key}' в ответе MOEX (пришло: {list(data.keys())})")
            cursor = data.get(f'{first_key}.cursor') or {}
            cur = dict(zip(cursor['columns'], cursor['data'][0])) if cursor.get('data') else {}
            return block['columns'], block['data'], cur.get('TOTAL', 0), cur.get('PAGESIZE') or 100

        # Сначала первая страница каждого дня (из неё узнаём TOTAL), потом остальные страницы — тоже параллельно
        pages = []
        rest = []
        for (day, start), result, error in self._parallel(fetch_page, [(d, 0) for d in days]):
            if error is not None:
                failed_days.append(f"{day}: {type(error).__name__}: {error}")
                continue
            columns, data, total, page_size = result
            pages.append((day, columns, data))
            rest.extend((day, st) for st in range(page_size, total, page_size))
        if len(rest) > MOEX_MAX_PAGES * 10:
            raise RuntimeError(f"Слишком много страниц по дате: {len(rest)}")
        for (day, start), result, error in self._parallel(fetch_page, rest):
            if error is not None:
                failed_days.append(f"{day} (start={start}): {type(error).__name__}: {error}")
                continue
            columns, data, _, _ = result
            pages.append((day, columns, data))

        for day, columns, data in pages:
            if not data:
                continue
            upper = [c.upper() for c in columns]
            if moex_columns is None:
                moex_columns = upper
            elif upper != moex_columns:
                raise RuntimeError(f"MOEX вернул другой набор колонок за {day}")
            secid_idx = moex_columns.index('SECID')
            for row in data:
                if row[secid_idx] in wanted:
                    grouped[row[secid_idx]].append(row)

        if failed_days:
            raise RuntimeError(f"Не загрузились дни ({len(failed_days)}): {failed_days[:5]}")

        print(f"По дате: {len(days)} дн. с {start_dt}, есть данные по {len(grouped)} из {len(tickers)} тикеров")
        if not grouped:
            return

        # Отбор колонок одним проходом pandas по всем строкам, а не по каждому тикеру (их тысячи)
        date_idx = moex_columns.index('TRADEDATE')
        all_rows = []
        for ticker in sorted(grouped):
            ticker_from = last_dates[ticker].isoformat()
            rows = [r for r in grouped[ticker] if str(r[date_idx]) >= ticker_from]
            rows.sort(key=lambda r: str(r[date_idx]))
            all_rows.extend(rows)
        if not all_rows:
            return

        common_cols, filtered_all = self.pand_operator.get_filtered_data_pandas(
            target_colums, moex_columns, all_rows
        )
        secid_idx = common_cols.index('SECID')
        by_ticker = defaultdict(list)
        for row in filtered_all:
            by_ticker[row[secid_idx]].append(row)

        for ticker, rows in by_ticker.items():
            yield ticker, last_dates[ticker].isoformat(), common_cols, rows, None

    def generate_src_rk(self, target_table, key_values):
        """
        Ключ src_rk = md5('<таблица>|<secid>|<дата>')[:16].
        Тот же ключ можно получить в SQL:
            left(md5('stocks|' || secid || '|' || tradedate::text), 16)
        """
        key = '|'.join([target_table] + [str(v).strip() for v in key_values])
        return hashlib.md5(key.encode('utf-8')).hexdigest()[:16]

    def insetr_key_storage(self, common_cols, all_rows, target_table, existing_hashes):
        """
        Добавляет SRC_RK к строкам, отсекает уже загруженные и дубли внутри пачки.
        Возвращает (колонки с SRC_RK, новые строки, новые ключи). В БД ничего не пишет.
        """
        key_cols = SRC_RK_KEYS[target_table]
        missing = [col for col in key_cols if col not in common_cols]
        if missing:
            raise KeyError(f"Для {target_table} в ответе MOEX нет колонок {missing}, src_rk не построить")

        key_idx = [common_cols.index(col) for col in key_cols]
        new_rows = []
        key_list = []
        seen = set()
        skipped_null = 0

        for row in all_rows:
            key_values = [row[i] for i in key_idx]
            if any(v is None or str(v).strip() == '' for v in key_values):
                skipped_null += 1
                continue

            key = self.generate_src_rk(target_table, key_values)
            if key in existing_hashes or key in seen:
                continue

            seen.add(key)
            key_list.append(key)
            new_rows.append([key] + row)

        if skipped_null:
            print(f"⚠️ Пропущено строк без {key_cols}: {skipped_null}")

        return ['SRC_RK'] + common_cols, new_rows, key_list


class Loade():

    def __init__(self):
        self.sql = SqlSripts()
        self.delta = Parser()

    def load_delta(self, name_flow, from_date=None, to_date=None):
        """
        Грузит данные по каждому тикеру отдельной транзакцией.
        Ошибка по одному тикеру не останавливает остальные, но в конце DAG упадёт со списком ошибок.
        """
        column, table_name, target_table, first_key = self.delta.flow_params.flow_column(name_flow)
        existing_hashes = self.sql.check_double()
        platforms = self.sql.select_platforms()
        numeric_limits = self.sql.select_numeric_limits(target_table)

        total_inserted = 0
        total_fetched = 0
        failed = []

        for ticker, ticker_from, common_cols, rows, error in self.delta.iter_data(name_flow, from_date, to_date):
            if error is not None:
                print(f"❌ {ticker}: запрос к MOEX: {type(error).__name__}: {error}")
                failed.append(ticker)
                continue
            try:
                total_fetched += len(rows)

                # Строки с бордом, которого нет в rdv.trading_platform, иначе упадут по FK
                if 'BOARDID' in common_cols and platforms:
                    b_idx = common_cols.index('BOARDID')
                    unknown = {r[b_idx] for r in rows if r[b_idx] not in platforms}
                    if unknown:
                        print(f"⚠️ {ticker}: пропускаю борды {sorted(unknown)} (нет в rdv.trading_platform)")
                        rows = [r for r in rows if r[b_idx] in platforms]

                self._clean_numeric(ticker, common_cols, rows, numeric_limits)

                # Несколько бордов в один день → оставляем борд с наивысшим приоритетом (сортировка стабильная)
                if 'BOARDID' in common_cols:
                    b_idx = common_cols.index('BOARDID')
                    rows.sort(key=lambda r: _BOARD_RANK.get(r[b_idx], len(_BOARD_RANK)))

                cols, new_rows, keys = self.delta.insetr_key_storage(
                    common_cols, rows, target_table, existing_hashes
                )
                inserted = self.sql.insert_batch_with_src(target_table, cols, new_rows, keys)
                existing_hashes.update(keys)
                total_inserted += inserted or 0

                if new_rows:
                    print(f"{ticker}: с {ticker_from} получено {len(rows)}, новых {len(new_rows)}, вставлено {inserted}")
            except Exception as e:
                print(f"❌ {ticker}: {type(e).__name__}: {e}")
                failed.append(ticker)

        print(f"ИТОГО {target_table}: получено с MOEX {total_fetched}, вставлено {total_inserted}")
        if failed:
            raise RuntimeError(f"Ошибки загрузки по {len(failed)} тикерам: {failed[:20]}")
        return total_inserted

    @staticmethod
    def _clean_numeric(ticker, common_cols, rows, numeric_limits):
        """
        NaN/inf и значения, которые не влезают в numeric(p,s) колонки, заменяет на None.
        Иначе одно «мусорное» значение MOEX (например, ZSPREAD = 4 388 525) роняет всю вставку тикера.
        """
        checks = [(i, col) + numeric_limits[col] for i, col in enumerate(common_cols) if col in numeric_limits]
        if not checks:
            return
        cleaned = defaultdict(int)
        for row in rows:
            for i, col, limit, scale in checks:
                v = row[i]
                if isinstance(v, bool) or not isinstance(v, (int, float)):
                    continue
                if (isinstance(v, float) and not math.isfinite(v)) or abs(round(v, scale)) >= limit:
                    row[i] = None
                    cleaned[col] += 1
        if cleaned:
            print(f"⚠️ {ticker}: значения вне диапазона колонок заменены на NULL: {dict(cleaned)}")
