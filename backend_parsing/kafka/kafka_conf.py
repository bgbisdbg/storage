import json
import math
import os
import time
from datetime import date, datetime, timezone
from decimal import Decimal

from kafka import KafkaProducer, KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic, ConfigResource, ConfigResourceType
from kafka.errors import KafkaError, TopicAlreadyExistsError
from airflow.providers.postgres.hooks.postgres import PostgresHook

from backend_parsing.parser.parser_confg import SqlSripts, FlowParams

# Адрес брокера берём из окружения (в docker-compose: KAFKA_BOOTSTRAP_SERVERS=kafka:9092)
BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092').split(',')
PG_CONN_ID = 'postgres-db'

# Топик -> таблица-источник в Postgres (rdv.<table>)
TOPIC_SOURCES = {
    'moex.stocks': 'stocks',
    'moex.bonds': 'bonds',
    'moex.dividends': 'dividends',
}

# Настройки наших топиков. Хранение 30 дней: если выгрузка в Greenplum
# не работала неделю, данные в Kafka всё равно дождутся.
TOPIC_CONFIG = {
    'retention.ms': str(30 * 24 * 3600 * 1000),
    'cleanup.policy': 'delete',
}

PG_FETCH_SIZE = 20000          # строк за одну выборку из Postgres (server-side cursor)
PROGRESS_EVERY = 100000        # как часто печатать прогресс

# Отметка «что уже отправлено в Kafka»: max(created_at) последней успешной отправки.
WATERMARK_DDL = """
CREATE SCHEMA IF NOT EXISTS etl;
CREATE TABLE IF NOT EXISTS etl.kafka_watermark (
    topic            text PRIMARY KEY,
    source_table     text        NOT NULL,
    last_created_at  timestamp,
    rows_sent        bigint      NOT NULL DEFAULT 0,
    updated_at       timestamp   NOT NULL DEFAULT now()
);
"""


def _json_default(value):
    """Сериализация типов, которые json не умеет: даты -> ISO, Decimal -> число."""
    if isinstance(value, Decimal):
        if not value.is_finite():
            return None
        # целые без хвоста, дробные — строкой, чтобы не терять точность numeric
        return int(value) if value == value.to_integral_value() and abs(value) < 2 ** 53 else str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    raise TypeError(f'Не умею сериализовать {type(value).__name__}')


def _clean(value):
    """NaN/inf -> None (json.dumps иначе запишет невалидный NaN)."""
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, Decimal) and not value.is_finite():
        return None
    return value


def serialize_row(row: dict) -> bytes:
    return json.dumps({k: _clean(v) for k, v in row.items()},
                      default=_json_default, ensure_ascii=False).encode('utf-8')


def to_date(value):
    """Дата из сообщения: поддерживает и новый формат (ISO-строка), и старый (миллисекунды epoch)."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value / 1000, tz=timezone.utc).date()
    if isinstance(value, str):
        return date.fromisoformat(value[:10])
    if isinstance(value, datetime):
        return value.date()
    return value


class KafkaMetods():

    def __init__(self):
        self.sql = SqlSripts()
        self.flow_params = FlowParams()

    # ------------------------------------------------------------------ клиенты
    def get_producer(self):
        """Producer с пакетной отправкой: сообщения копятся в батчи и сжимаются."""
        return KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            acks='all',
            retries=5,
            linger_ms=20,
            batch_size=512 * 1024,
            buffer_memory=64 * 1024 * 1024,
            max_in_flight_requests_per_connection=5,
            compression_type='gzip',
            request_timeout_ms=30000,
            key_serializer=lambda k: None if k is None else str(k).encode('utf-8'),
        )

    def get_consumer(self, topic_name, group_id):
        """Старый consumer (используется только chek_delte для дивидендов)."""
        return KafkaConsumer(
            topic_name,
            bootstrap_servers=BOOTSTRAP_SERVERS,
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            group_id=group_id,
            consumer_timeout_ms=5000,
            value_deserializer=lambda v: json.loads(v.decode('utf-8'))
        )

    def check_connection(self):
        """Реальная проверка брокера: падает, если Kafka недоступна."""
        consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP_SERVERS, request_timeout_ms=15000)
        try:
            topics = consumer.topics()
            print(f'✅ Kafka доступна ({",".join(BOOTSTRAP_SERVERS)}), топиков: {len(topics)}')
            return sorted(topics)
        finally:
            consumer.close()

    def ensure_topic(self, topic_name, partitions=1):
        """Создаёт топик, если его нет, и выставляет ему наши настройки хранения."""
        admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
        try:
            if topic_name not in admin.list_topics():
                try:
                    admin.create_topics([NewTopic(topic_name, num_partitions=partitions,
                                                  replication_factor=1, topic_configs=TOPIC_CONFIG)])
                    print(f'🆕 Создан топик {topic_name}')
                except TopicAlreadyExistsError:
                    pass
            else:
                admin.alter_configs([ConfigResource(ConfigResourceType.TOPIC, topic_name, configs=TOPIC_CONFIG)])
        finally:
            admin.close()

    # ------------------------------------------------------------ отправка
    def _send_rows(self, producer, topic_name, rows_iter, key_column='src_rk'):
        """Асинхронная отправка с контролем ошибок. Возвращает число отправленных строк.
        Ошибка любой строки -> исключение после flush (отметка не сдвигается, повтор безопасен)."""
        errors = []
        sent = 0
        started = time.time()

        def on_error(exc):
            if not errors:
                errors.append(exc)

        for row in rows_iter:
            if errors:
                break
            producer.send(topic_name, key=row.get(key_column), value=serialize_row(row)).add_errback(on_error)
            sent += 1
            if sent % PROGRESS_EVERY == 0:
                print(f'  … поставлено в очередь {sent} ({sent / max(time.time() - started, 0.001):.0f} строк/с)')

        producer.flush()
        if errors:
            raise KafkaError(f'Ошибка отправки в {topic_name}: {errors[0]!r}')
        print(f'🎉 В {topic_name} отправлено {sent} строк за {time.time() - started:.1f} с')
        return sent

    def send_new_rows(self, topic_name, source_table=None, **context):
        """Отправляет в Kafka все строки rdv.<table>, вставленные после прошлой успешной отправки.

        Дельта считается по created_at (время вставки), а не по tradedate — поэтому
        дозагрузка истории за прошлые годы тоже уходит в Kafka.
        Отметка хранится в etl.kafka_watermark и сдвигается только после успешного flush.

        Повторная отправка вручную: conf {"kafka_resend_from": "2026-11-16 00:00:00"}
        (отправит всё, что вставлено после этого момента; "1900-01-01" — всю таблицу).
        """
        source_table = source_table or TOPIC_SOURCES[topic_name]
        dag_run = context.get('dag_run')
        conf = (dag_run.conf if dag_run and dag_run.conf else {}) or {}

        self.ensure_topic(topic_name)

        conn = PostgresHook(postgres_conn_id=PG_CONN_ID).get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT to_regclass('etl.kafka_watermark')")
                if cur.fetchone()[0] is None:
                    raise RuntimeError('Нет таблицы etl.kafka_watermark — примените kafka_watermark.sql')

                cur.execute('SELECT last_created_at FROM etl.kafka_watermark WHERE topic = %s', (topic_name,))
                row = cur.fetchone()
                watermark = row[0] if row else None
                if conf.get('kafka_resend_from'):
                    watermark = datetime.fromisoformat(conf['kafka_resend_from'])
                    print(f'↩️  Ручная переотправка: всё, что вставлено после {watermark}')

                # верхнюю границу фиксируем сразу: строки, вставленные во время отправки, уйдут в следующий раз
                cur.execute(f'SELECT max(created_at) FROM rdv.{source_table}')
                upper = cur.fetchone()[0]
            conn.commit()

            print(f'Отметка {topic_name}: {watermark or "нет (первая отправка — вся таблица)"}; '
                  f'max(created_at) в rdv.{source_table}: {upper}')
            if upper is None or (watermark is not None and upper <= watermark):
                print('Новых строк нет, в Kafka ничего не отправляю')
                return 0

            lower = watermark or datetime(1900, 1, 1)
            producer = self.get_producer()
            try:
                # server-side cursor: строки читаются порциями, вся таблица в память не грузится
                with conn.cursor(name=f'kafka_{source_table}') as cur:
                    cur.itersize = PG_FETCH_SIZE
                    cur.execute(f'SELECT * FROM rdv.{source_table} '
                                f'WHERE created_at > %s AND created_at <= %s', (lower, upper))

                    def rows():
                        columns = None
                        for record in cur:
                            if columns is None:
                                columns = [d[0] for d in cur.description]
                            yield dict(zip(columns, record))

                    sent = self._send_rows(producer, topic_name, rows())
            finally:
                producer.close()
            conn.commit()

            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO etl.kafka_watermark (topic, source_table, last_created_at, rows_sent, updated_at)
                    VALUES (%s, %s, %s, %s, now())
                    ON CONFLICT (topic) DO UPDATE
                       SET last_created_at = GREATEST(etl.kafka_watermark.last_created_at, EXCLUDED.last_created_at),
                           source_table    = EXCLUDED.source_table,
                           rows_sent       = etl.kafka_watermark.rows_sent + EXCLUDED.rows_sent,
                           updated_at      = now()
                """, (topic_name, source_table, upper, sent))
            conn.commit()
            print(f'✅ Отметка {topic_name} сдвинута до {upper}')
            return sent
        finally:
            conn.close()

    def post_data_kafka(self, result, topic_name):
        """Отправка готового набора строк (используется для ticker_bonds и дивидендов).
        Принимает {"columns": [...], "data": [...]}, список словарей или DataFrame."""
        if result is None:
            print('⚠️ Нет данных для отправки в Kafka')
            return 0
        if isinstance(result, dict) and 'columns' in result and 'data' in result:
            columns = list(result['columns'])
            rows = [dict(zip(columns, r)) if not isinstance(r, dict) else r for r in result['data']]
        elif isinstance(result, list):
            rows = result
        elif hasattr(result, 'to_dict'):  # pandas.DataFrame
            rows = result.astype(object).where(result.notna(), None).to_dict('records')
        else:
            print('⚠️ Неизвестный тип данных для отправки в Kafka')
            return 0
        if not rows:
            print('⚠️ Нет данных для отправки в Kafka (пустой список)')
            return 0

        self.ensure_topic(topic_name)
        producer = self.get_producer()
        try:
            key_column = 'src_rk' if 'src_rk' in rows[0] else None
            return self._send_rows(producer, topic_name, iter(rows), key_column=key_column or '')
        finally:
            producer.close()

    # ------------------------------------------------------------ дивиденды (старый механизм, не трогаем)
    def chek_delte(self, topic_name, group_id, **context):
        dag_id = context['dag'].dag_id
        column, table_name, target_table, first_key = self.flow_params.flow_column(dag_id)

        consumer = self.get_consumer(topic_name, group_id)

        if dag_id == 'wf_loading_dividends_kafka_dag':
            time_column = 'registryclosedate'
        else:
            time_column = 'tradedate'

        query = f"select max({time_column}) from rdv.{target_table}"

        result = self.sql.to_perform(query)
        max_date = result[0][0]
        last_tradedate = max_date.strftime("%Y-%m-%d")

        max_tradedate_kafka = None

        for msg in consumer:
            # to_date понимает и старый формат (миллисекунды), и новый (ISO-строка)
            tradedate = to_date(msg.value.get(time_column))
            if tradedate is not None and (max_tradedate_kafka is None or tradedate > max_tradedate_kafka):
                max_tradedate_kafka = tradedate
        consumer.close()

        if max_tradedate_kafka is None:
            date_db = last_tradedate
            date_kafka = '1999-01-01'
        else:
            date_db = max_date
            date_kafka = max_tradedate_kafka

        print("Дата БД:", date_db)
        print("Дата Кафки:", date_kafka)

        query_2 = f"""
            select *
            from rdv.{target_table}
            where {time_column} between '{date_kafka}' and '{date_db}'
        """

        all_rows = self.sql.to_perform(query_2)
        common_cols = self.sql.sql_select_all_colum(target_table)

        if not all_rows:
            print('Нет данных для вставки')
            return None
        json_data = {
            "columns": common_cols,
            "data": all_rows
        }
        print(f'count_delta_row = {len(all_rows)}')
        return json_data

    def get_joined_tickers_bonds(self, **context):
        """Получает объединенные данные тикеров и облигаций"""
        query = """
        SELECT 
            t.tickers_name,
            t.long_name AS ticker_long_name,
            tb.tickers_bonds as isin,
            tb.long_name AS bonds_long_name
        FROM rdv.tickers_bonds tb
        LEFT JOIN rdv.tickers t 
            ON tb.long_name LIKE '%' || t.long_name || '%'
        ORDER BY tb.tickers_id
        """

        result = self.sql.to_perform(query)

        columns = ['tickers_name', 'ticker_long_name', 'tickers_bonds', 'bonds_long_name']

        if not result:
            print('⚠️ Нет данных для отправки в Kafka')
            return None

        json_data = {
            "columns": columns,
            "data": result
        }

        print(f'✅ Получено {len(result)} записей для отправки в Kafka')
        return json_data
