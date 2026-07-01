import json
import logging
import os
import random
import uuid
from pathlib import Path

from kafka import KafkaProducer
import yaml

from job_event import JobEvent

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [producer] %(message)s",
)

DEFAULT_TTL_SECONDS = int(os.getenv("JOB_TTL_SECONDS", "300"))
DEFAULT_EVENT_COUNT = int(os.getenv("JOB_EVENT_COUNT", "2"))
JOBS_DIRECTORY = Path(os.getenv("JOBS_DIRECTORY", "jobs"))
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "jobs")


def generate_job_id() -> str:
    return uuid.uuid4().hex[:12]


def pick_supported_job_type() -> str:
    return random.choice(load_supported_job_types())


def load_supported_job_types() -> list[str]:
    supported_job_types: list[str] = []
    for path in sorted(JOBS_DIRECTORY.glob("*.yaml")):
        with path.open("r", encoding="utf-8") as handle:
            payload = yaml.safe_load(handle) or {}
        supported_job_types.append(str(payload.get("type", path.stem)))

    if not supported_job_types:
        raise RuntimeError(f"No supported job types found in {JOBS_DIRECTORY}")

    return supported_job_types


def build_sample_events() -> list[JobEvent]:
    return [
        JobEvent.from_template(
            generate_job_id(),
            pick_supported_job_type(),
            container_ttl_seconds=DEFAULT_TTL_SECONDS,
        )
        for _ in range(DEFAULT_EVENT_COUNT)
    ]


def build_kafka_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda payload: json.dumps(payload).encode("utf-8"),
        key_serializer=lambda value: value.encode("utf-8"),
    )


def publish(event: JobEvent, producer: KafkaProducer) -> None:
    future = producer.send(KAFKA_TOPIC, key=event.jobId, value=event.to_dict())
    metadata = future.get(timeout=10)
    logging.info(
        "Produced event: %s topic=%s partition=%s offset=%s",
        event.to_dict(),
        metadata.topic,
        metadata.partition,
        metadata.offset,
    )


def main() -> None:
    producer = build_kafka_producer()
    try:
        for event in build_sample_events():
            publish(event, producer)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
