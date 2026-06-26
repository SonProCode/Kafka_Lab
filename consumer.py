from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'demo-topic',
    # One HAProxy bootstrap endpoint. Kafka metadata supplies broker endpoints.
    bootstrap_servers=['localhost:19092'],
    security_protocol='SSL',
    ssl_cafile='certs/ca/ca.crt',
    ssl_check_hostname=True,
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='demo-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Waiting for messages...")

for message in consumer:
    print(f"""
Received:
Topic: {message.topic}
Partition: {message.partition}
Offset: {message.offset}
Value: {message.value}
""")
