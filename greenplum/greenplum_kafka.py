import io
import json
import time

from kafka import KafkaConsumer, TopicPartition
from kafka.structs import OffsetAndMetadata

from backend_parsing.kafka.kafka_conf import KafkaMetods, BOOTSTRAP_SERVERS, to_date
from greenplum.greenplum_conf import Sql_gp, DATE_FIELDS

sql = Sql_gp()
kafka = KafkaMetods()

COPY_BATCH = 50000          # строк в одном COPY в Greenplum
POLL_RECORDS = 5000
STALL_TIMEOUT_S = 120       # если столько секунд нет ни одного сообщения до известного конца — падаем
IGNORED_FIELDS = {'created_at'}  # служебные поля Postgres, в stg их нет намеренно


def _copy_text(value):
    """Значение в формат COPY ... FROM STDIN (text): NULL -> \\N, экранирование спецсимволов."""
    if value is None:
        return '\\N'
    if isinstance(value, bool):
        return 't' if value else 'f'
    s = str(value)
    return s.replace('\\', '\\\\').replace('\t', '\\t').replace('\n', '\\n').replace('\r', '\\r')


def _make_offset(offset):
    try:
        return OffsetAndMetadata(offset, '', -1)   # kafka-python >= 2.1 (leader_epoch)
    except TypeError:
        return OffsetAndMetadata(offset, '')       # kafka-python-ng


def kafka_to_stg(topic_name, stg_table, group_id, version_id):
    """Читает из топика только новые сообщения (после закоммиченного offset группы)
    и пишет их в stg.<stg_table> через COPY.

    Конец чтения фиксируется в начале (end_offsets), поэтому задача не зависает
    и не зависит от consumer_timeout. Offset коммитится в Kafka только после
    commit в Greenplum: при падении сообщения прочитаются повторно (at-least-once),
    дубли убирает дедупликация по src_rk в load_hub_sat_*.sql.
    """
    consumer = KafkaConsumer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset='earliest',
        max_poll_records=POLL_RECORDS,
        fetch_max_bytes=50 * 1024 * 1024,
        max_partition_fetch_bytes=10 * 1024 * 1024,
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    )
    gp_conn = None
    try:
        partitions = consumer.partitions_for_topic(topic_name)
        if not partitions:
            print(f'⚠️ Топика {topic_name} нет — читать нечего')
            return 0
        tps = [TopicPartition(topic_name, p) for p in sorted(partitions)]
        consumer.assign(tps)

        begin = consumer.beginning_offsets(tps)
        end = consumer.end_offsets(tps)
        for tp in tps:
            committed = consumer.committed(tp)
            if committed is None:
                start = begin[tp]
                print(f'{tp.topic}[{tp.partition}]: группа {group_id} читает впервые — с начала ({start})')
            elif committed < begin[tp]:
                start = begin[tp]
                print(f'❗ {tp.topic}[{tp.partition}]: offset {committed} уже удалён по retention, '
                      f'читаю с {start}. Сообщения {committed}..{start - 1} потеряны для Greenplum!')
            else:
                start = committed
            consumer.seek(tp, start)
            print(f'{tp.topic}[{tp.partition}]: читаю {start}..{end[tp] - 1} ({end[tp] - start} сообщений)')

        total_expected = sum(end[tp] - consumer.position(tp) for tp in tps)
        if total_expected == 0:
            print('Новых сообщений нет')
            return 0

        stg_columns = sql.select_all_colums(stg_table, scheme="'stg'")
        gp_conn = sql.get_connection()
        columns = None
        buffer = []
        loaded = 0
        started = time.time()
        last_progress = time.time()

        def flush():
            nonlocal loaded
            if not buffer:
                return
            data = io.StringIO()
            for item in buffer:
                values = []
                for col in columns:
                    if col == 'version_id':
                        v = version_id
                    else:
                        v = item.get(col)
                        if col in DATE_FIELDS:
                            v = to_date(v)
                    values.append(_copy_text(v))
                data.write('\t'.join(values))
                data.write('\n')
            data.seek(0)
            with gp_conn.cursor() as cur:
                cur.copy_expert(f'COPY stg.{stg_table} ({", ".join(columns)}) FROM STDIN', data)
            loaded += len(buffer)
            buffer.clear()
            print(f'  … в stg.{stg_table} записано {loaded}/{total_expected}')

        def done():
            return all(consumer.position(tp) >= end[tp] for tp in tps)

        while not done():
            batch = consumer.poll(timeout_ms=1000, max_records=POLL_RECORDS)
            if not batch:
                if time.time() - last_progress > STALL_TIMEOUT_S:
                    raise TimeoutError(f'{STALL_TIMEOUT_S} с нет сообщений из {topic_name}, '
                                       f'прочитано {loaded + len(buffer)} из {total_expected}')
                continue
            last_progress = time.time()
            for tp, messages in batch.items():
                for msg in messages:
                    if msg.offset >= end[tp]:
                        continue  # пришло уже после старта задачи — заберём в следующий раз
                    if columns is None:
                        # только те колонки stg, что есть в сообщении (+version_id);
                        # остальные (load_ts и т.п.) получат DEFAULT
                        columns = [c for c in stg_columns if c == 'version_id' or c in msg.value]
                        skipped = sorted(set(msg.value) - set(stg_columns) - IGNORED_FIELDS)
                        if skipped:
                            print(f'⚠️ Поля сообщения, которых нет в stg.{stg_table} (не загружаются): {skipped}')
                    buffer.append(msg.value)
            if len(buffer) >= COPY_BATCH:
                flush()
        flush()
        gp_conn.commit()

        consumer.commit({tp: _make_offset(end[tp]) for tp in tps})
        print(f'✅ {topic_name} -> stg.{stg_table}: {loaded} строк за {time.time() - started:.1f} с, '
              f'offset группы {group_id} закоммичен: {[end[tp] for tp in tps]}')
        return loaded
    except Exception:
        if gp_conn is not None:
            gp_conn.rollback()
        raise
    finally:
        if gp_conn is not None:
            gp_conn.close()
        consumer.close()


# ---------------------------------------------------------------- старый механизм (дивиденды)
def read_kafka_all(topic_name, group_id):
    list_kafka_offset = []
    consumer = kafka.get_consumer(topic_name, group_id)

    for msg in consumer:
        list_kafka_offset.append(msg.value)
    consumer.close()

    return list_kafka_offset


def prepara_for_stg_gp(topic_name, target_table, group_id):
    colums = sql.select_all_colums(target_table, scheme="'stg'")
    value = read_kafka_all(topic_name, group_id)

    json_data = {
        "columns": colums,
        "data": value
    }

    return json_data
