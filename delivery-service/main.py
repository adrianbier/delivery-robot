import os
import json
import yaml
import uuid

from pathlib import Path
from threading import Thread, Event, Lock
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, ConfigDict
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
)

deliveries = {}
lock = Lock()


class DeliveryRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    targetZone: str = Field(min_length=1, max_length=100)
    packageWeightKg: float = Field(gt=0, allow_inf_nan=False)
    priority: Literal["LOW", "NORMAL", "HIGH"]


class Delivery(DeliveryRequest):
    deliveryId: str
    status: Literal["PENDING", "COMPLETED", "FAILED"]


def consume_status(stop_event):
    consumer = KafkaConsumer(
        "deliveries.status",
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id="delivery-service",
        auto_offset_reset="earliest",
        value_deserializer=lambda value: json.loads(value.decode("utf-8"))
    )

    try:
        while not stop_event.is_set():
            batches = consumer.poll(timeout_ms=1000)

            for messages in batches.values():
                for message in messages:
                    event = message.value
                    delivery_id = event["deliveryId"]

                    status = {
                        "DeliveryCompleted": "COMPLETED",
                        "DeliveryFailed": "FAILED"
                    }.get(event["eventType"])

                    with lock:
                        if delivery_id in deliveries and status:
                            deliveries[delivery_id]["status"] = status

                            print(
                                f"Delivery {delivery_id}: {status}",
                                flush=True
                            )
    finally:
        consumer.close()


@asynccontextmanager
async def lifespan(app):
    app.state.producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
        acks="all",
        retries=3,
        max_block_ms=10000
    )

    stop_event = Event()

    worker = Thread(
        target=consume_status,
        args=(stop_event,),
        daemon=True
    )

    worker.start()

    try:
        yield
    finally:
        stop_event.set()
        worker.join(timeout=5)
        app.state.producer.close(timeout=5)


app = FastAPI(lifespan=lifespan)

# Use the API-first OpenAPI specification
with open(
    Path(__file__).with_name("openapi.yaml"),
    encoding="utf-8"
) as file:
    app.openapi_schema = yaml.safe_load(file)


@app.post(
    "/api/v1/deliveries",
    status_code=202,
    response_model=Delivery
)
def create_delivery(request: DeliveryRequest):
    delivery_id = str(uuid.uuid4())

    delivery = {
        "deliveryId": delivery_id,
        **request.model_dump(),
        "status": "PENDING"
    }

    with lock:
        deliveries[delivery_id] = delivery.copy()

    event = {
        "eventType": "DeliveryRequested",
        **delivery
    }

    try:
        app.state.producer.send(
            "deliveries.events",
            key=delivery_id,
            value=event
        ).get(timeout=10)

    except KafkaError:
        with lock:
            deliveries.pop(delivery_id, None)

        raise HTTPException(
            status_code=503,
            detail="Kafka unavailable"
        )

    print(f"Delivery requested: {delivery_id}", flush=True)

    return delivery


@app.get(
    "/api/v1/deliveries/{deliveryId}",
    response_model=Delivery
)
def get_delivery(deliveryId: str):
    with lock:
        delivery = deliveries.get(deliveryId)

        if delivery is None:
            raise HTTPException(
                status_code=404,
                detail="Delivery not found"
            )

        return delivery.copy()