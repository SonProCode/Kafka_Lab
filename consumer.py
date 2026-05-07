from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'demo-topic',
    bootstrap_servers=[
        'localhost:19092',
        'localhost:29092',
        'localhost:39092'
    ],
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