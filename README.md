# Local Producer/Consumer Demo

This is a minimal local Python producer/shepherd setup with a lightweight Kafka-compatible broker container in the middle, plus a separate observer process for observability.

## Run

```bash
pip install -r requirements.txt
```

In another terminal:

```bash
docker compose up -d kafka
```

In another terminal:

```bash
python3 shepherd.py
```

In another terminal:

```bash
python3 observer.py
```

In another terminal:

```bash
python3 producer.py
```

## Behavior

- The producer emits these events:
  - `{ "jobId": "<random id>", "type": "<random supported type>", "containerTTLSeconds": 300, "status": "created", "createdAt": "<UTC timestamp>" }`
- The producer publishes jobs into Kafka topic `jobs`.
- The shepherd consumes jobs from Kafka with consumer group `shepherd-workers`.
- If the shepherd is offline, the broker keeps unconsumed jobs in the topic until the shepherd comes back and processes them.
- The observer runs as a separate Python process and reads `shepherd_events.jsonl` for persisted state.
- The observer also checks Docker directly, so it can still show the last known jobs and live container presence even when shepherd is not running.
- Jobs are created through a template factory, so only `jobId` and `type` are required inputs.
- The producer randomizes `jobId` values and picks each job `type` from the supported list: `http`, `browser`.
- The shepherd runs on `127.0.0.1:8001`.
- The observer dashboard runs on `127.0.0.1:8010`.
- A lightweight Redpanda broker, using the Kafka protocol, runs on `127.0.0.1:9092` via `docker compose`.
- `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `KAFKA_GROUP_ID`, `SHEPHERD_PORT`, `JOB_TTL_SECONDS`, and `JOB_EVENT_COUNT` can be overridden via environment variables.
- The shared `jobs/` directory holds YAML job definitions, and both the producer and shepherd read supported job types from there.
- The shepherd starts Docker containers with randomized host ports:
  - `jobs/http.yaml` defines the Apache container and health check
  - `jobs/browser.yaml` defines the headless browser container and health check
- The shepherd probes containers regularly, shuts them down when TTL expires, stores a live dashboard at `http://127.0.0.1:8001/`, and writes logs to `shepherd.log`.
- The shepherd also writes append-only structured events to `shepherd_events.jsonl`.
- Unknown job types are recorded as failed jobs and remain visible in the shepherd log and dashboard history.
