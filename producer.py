import json
import logging
import os
import random
import uuid
from pathlib import Path
from urllib import request

import yaml

from job_event import JobEvent

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [producer] %(message)s",
)

DEFAULT_PRODUCER_ENDPOINT = os.getenv("PRODUCER_ENDPOINT", "http://127.0.0.1:8000/jobs")
DEFAULT_TTL_SECONDS = int(os.getenv("JOB_TTL_SECONDS", "300"))
DEFAULT_EVENT_COUNT = int(os.getenv("JOB_EVENT_COUNT", "2"))
JOBS_DIRECTORY = Path(os.getenv("JOBS_DIRECTORY", "jobs"))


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


def publish(event: JobEvent, endpoint: str = DEFAULT_PRODUCER_ENDPOINT) -> None:
    payload = event.to_json_bytes()
    http_request = request.Request(
        endpoint,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    with request.urlopen(http_request) as response:
        response_body = response.read().decode("utf-8")
        logging.info("Produced event: %s", event.to_dict())
        logging.info("Consumer response: %s", response_body)


def main() -> None:
    for event in build_sample_events():
        publish(event)


if __name__ == "__main__":
    main()
