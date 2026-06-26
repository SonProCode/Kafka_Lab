from kafka import KafkaProducer
import json
import time

producer = KafkaProducer(
    # One HAProxy bootstrap endpoint. Kafka metadata supplies broker endpoints.
    bootstrap_servers=['localhost:19092'],
    security_protocol='SSL',
    ssl_cafile='certs/ca/ca.crt',
    ssl_check_hostname=True,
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
