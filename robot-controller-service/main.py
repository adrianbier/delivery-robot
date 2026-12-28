import os
import json
import time

from kafka import KafkaConsumer, KafkaProducer


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
)


consumer = KafkaConsumer(
    "deliveries.events",
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    group_id="robot-controller-service",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    max_poll_records=1,
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    key_serializer=lambda key: key.encode("utf-8"),
    acks="all",
    retries=3
)


print("Robot Controller Service started", flush=True)


try:
    for message in consumer:
        event = message.value

        if event["eventType"] != "DeliveryRequested":
            consumer.commit()
            continue

        delivery_id = event["deliveryId"]
        target_zone = event["targetZone"]
        weight = event["packageWeightKg"]

        print(
            f"Processing delivery {delivery_id} to {target_zone}",
            flush=True
        )

        # Simulate the delivery
        time.sleep(3)

        if weight > 10:
            event_type = "DeliveryFailed"
            status = "FAILED"
        else:
            event_type = "DeliveryCompleted"
            status = "COMPLETED"

        status_event = {
            "eventType": event_type,
            "deliveryId": delivery_id,
            "status": status
        }

        producer.send(
            "deliveries.status",
            key=delivery_id,
            value=status_event
        ).get(timeout=10)

        consumer.commit()

        print(
            f"Delivery {delivery_id}: {status}",
            flush=True
        )

finally:
    consumer.close()
    producer.close()