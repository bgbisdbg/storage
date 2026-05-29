# test_real_send.py
from kafka import KafkaProducer
import json

producer = KafkaProducer(bootstrap_servers='localhost:9092')

# Отправляем с проверкой
future = producer.send('moex.stocks', b'test message')
try:
    record_metadata = future.get(timeout=5)
    print(f"✅ Успешно! Offset: {record_metadata.offset}")
except Exception as e:
    print(f"❌ Ошибка: {e}")

producer.flush()