# Local Producer/Consumer Demo

This is a minimal local Python producer/consumer/shepherd setup built with Python standard libraries plus local Docker.

## Run

```bash
python3 shepherd.py
```

In another terminal:

```bash
python3 consumer.py
```

In another terminal:

```bash
python3 producer.py
```

## Behavior

- The producer emits these events:
  - `{ "jobId": "<random id>", "type": "<random supported type>", "containerTTLSeconds": 300, "status": "created", "createdAt": "<UTC timestamp>" }`
- The consumer routes events by `type`.
- The consumer forwards accepted jobs to the shepherd server.
- Jobs are created through a template factory, so only `jobId` and `type` are required inputs.
- The consumer runs as a local HTTP server on `127.0.0.1:8000`.
- The producer sends `POST` requests to `/jobs`.
- The producer randomizes `jobId` values and picks each job `type` from the supported list: `http`, `browser`.
- The shepherd runs on `127.0.0.1:8001`.
- `CONSUMER_PORT`, `PRODUCER_ENDPOINT`, `SHEPHERD_ENDPOINT`, `SHEPHERD_PORT`, `JOB_TTL_SECONDS`, and `JOB_EVENT_COUNT` can be overridden via environment variables.
- The shared `jobs/` directory holds YAML job definitions, and both the producer and shepherd read supported job types from there.
- The shepherd starts Docker containers with randomized host ports:
  - `jobs/http.yaml` defines the Apache container and health check
  - `jobs/browser.yaml` defines the headless browser container and health check
- The shepherd probes containers regularly, shuts them down when TTL expires, stores a live dashboard at `http://127.0.0.1:8001/`, and writes logs to `shepherd.log`.
- Unknown job types are recorded as failed jobs and remain visible in the shepherd log and dashboard history.
