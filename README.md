# Autonomous Delivery Robot

## Overview

This project implements two containerized microservices communicating asynchronously through Apache Kafka.

- **Delivery Service:** REST API for creating deliveries and retrieving their current status.
- **Robot Controller Service:** Processes delivery requests and simulates deliveries.
- **Apache Kafka:** Provides asynchronous event communication.
- **Kafbat UI:** Provides access to Kafka topics and messages.

## Requirements

- Docker
- Docker Compose

## Start the application

```bash
docker compose up --build -d
```

## Interfaces

- Swagger UI: http://localhost:8000/docs
- Kafbat UI: http://localhost:8080

## Create a delivery

```bash
curl -X POST http://localhost:8000/api/v1/deliveries \
  -H "Content-Type: application/json" \
  -d '{
    "targetZone": "Zone A",
    "packageWeightKg": 3.5,
    "priority": "HIGH"
  }'
```

## Retrieve the delivery status

Replace DELIVERY_ID with the returned delivery ID.

```bash
curl http://localhost:8000/api/v1/deliveries/DELIVERY_ID
```

## Delivery states

- PENDING: The delivery has been accepted.
- COMPLETED: The delivery was successful.
- FAILED: The package exceeds the maximum weight of 10 kg.

## Kafka topics

- deliveries.events: DeliveryRequested events
- deliveries.status: DeliveryCompleted and DeliveryFailed events

## Stop the application

```bash
docker compose down
```

## Limitations

Delivery records are stored in memory and are lost when the Delivery Service restarts. The application is intended for local demonstration purposes.