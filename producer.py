from kafka import KafkaProducer
import json
import time

producer = KafkaProducer(
    bootstrap_servers=[
        'localhost:19092',
        'localhost:29092',
        'localhost:39092'
    ],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    acks='all'
)

for i in range(5):
    message = {
        "id": i,
        "message": f"Hello Kafka {i}"
    }

    producer.send("demo-topic", value=message)

    print(f"Sent: {message}")

    time.sleep(1)

producer.flush()

print("Done sending messages")