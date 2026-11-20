from backend_parsing.kafka.kafka_conf import KafkaMetods
from greenplum.greenplum_conf import Sql_gp
import json

sql = Sql_gp()
kafka = KafkaMetods()


def read_kafka_all(topic_name, group_id):
    list_kafka_offset = []
    consumer = kafka.get_consumer(topic_name, group_id)

    for msg in consumer:
        list_kafka_offset.append(msg.value)

    return list_kafka_offset


def prepara_for_stg_gp(topic_name, target_table, group_id):
    colums = sql.select_all_colums(target_table, scheme="'stg'")
    value = read_kafka_all(topic_name, group_id)

    json_data = {
        "columns": colums,
        "data": value
    }

    return json_data

