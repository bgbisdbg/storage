from backend_parsing.kafka.kafka_conf import KafkaMetods
from backend_parsing.parser.parser_confg import SqlSripts
import json

sql = SqlSripts()
kafka = KafkaMetods()


def read_kafka_all(topic_name, group_id):
    list_kafka_offset = []
    consumer = kafka.get_consumer(topic_name, group_id)

    for msg in consumer:
        list_kafka_offset.append(msg.value)

    return list_kafka_offset


def insert_for_stg_gp(topic_name, target_table, group_id):
    colums = sql.sql_select_all_colum(target_table, scheme="'stg'")
    value = read_kafka_all(topic_name, group_id)

    json_data = {
        "columns": colums,
        "data": value
    }

    return print(json_data)


def test_colums(target_table):
    colums = sql.sql_select_all_colum(target_table, scheme="'stg'")

    return print(colums)