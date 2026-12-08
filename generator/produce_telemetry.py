import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
RAW_TOPIC = os.getenv("RAW_TOPIC", "fleet.telemetry.raw")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "fleet.telemetry.dlq")

VEHICLES = ["VEH-101", "VEH-102", "VEH-103", "VEH-104", "VEH-105"]
ROUTES = ["R-NORTH", "R-SOUTH", "R-COAST", "R-HUB"]


def create_producer(retries: int = 15) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP.split(","),
                value_serializer=lambda v: v.encode("utf-8") if isinstance(v, str) else json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
            )
        except Exception as exc:
            print(f"Kafka not ready (attempt {attempt}/{retries}): {exc}")
            time.sleep(3)
    raise RuntimeError("Could not connect to Kafka")


def build_valid_event(late: bool = False) -> dict:
    now = datetime.now(timezone.utc)
    # Simulate late-arriving GPS packets up to 45 minutes old
    event_time = now - timedelta(minutes=random.randint(15, 45)) if late else now
    vehicle_id = random.choice(VEHICLES)
    return {
        "event_id": str(uuid.uuid4()),
        "vehicle_id": vehicle_id,
        "route_id": random.choice(ROUTES),
        "event_timestamp": event_time.isoformat(),
        "latitude": round(33.5731 + random.uniform(-0.08, 0.08), 6),
        "longitude": round(-7.5898 + random.uniform(-0.08, 0.08), 6),
        "speed_kmh": round(random.uniform(0.0, 95.0), 2),
        "engine_temp_c": round(random.uniform(78.0, 108.0), 1),
        "fuel_level_pct": round(random.uniform(12.0, 100.0), 1),
        "delivery_delay_min": random.choice([0, 0, 0, 5, 12, 25]),
    }


def main() -> None:
    producer = create_producer()
    print(f"Publishing telemetry to '{RAW_TOPIC}' and bad records to '{DLQ_TOPIC}'...")

    while True:
        roll = random.random()
        if roll < 0.08:
            # 8% malformed payload -> route to dead-letter topic
            bad_payload = "{corrupt_json_payload"
            producer.send(DLQ_TOPIC, key="malformed", value=bad_payload)
            print("Sent malformed record to DLQ")
        else:
            is_late = roll < 0.20  # ~12% late-arriving events
            event = build_valid_event(late=is_late)
            producer.send(RAW_TOPIC, key=event["vehicle_id"], value=event)
            tag = "LATE" if is_late else "ON-TIME"
            print(f"Sent [{tag}] {event['vehicle_id']} @ {event['speed_kmh']} km/h")

        producer.flush()
        time.sleep(1.5)


if __name__ == "__main__":
    main()