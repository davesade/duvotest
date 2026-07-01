import json
import logging
import os
import subprocess
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from html import escape
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib import error, request

from kafka import KafkaConsumer
import yaml

from job_event import JobEvent


LOG_PATH = Path("shepherd.log")
EVENT_LOG_PATH = Path(os.getenv("SHEPHERD_EVENT_LOG_PATH", "shepherd_events.jsonl"))
JOBS_DIRECTORY = Path(os.getenv("JOBS_DIRECTORY", "jobs"))
STATE_LOCK = threading.Lock()
EVENT_LOG_LOCK = threading.Lock()
RUNNING_CONTAINERS: dict[str, "ContainerRecord"] = {}
HISTORY_CONTAINERS: list["ContainerRecord"] = []
MONITOR_INTERVAL_SECONDS = int(os.getenv("SHEPHERD_MONITOR_INTERVAL_SECONDS", "5"))
SHEPHERD_HOST = os.getenv("SHEPHERD_HOST", "127.0.0.1")
SHEPHERD_PORT = int(os.getenv("SHEPHERD_PORT", "8001"))
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "jobs")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "shepherd-workers")
JOB_DEFINITIONS: dict[str, "JobTypeDefinition"] = {}
SHUTDOWN_EVENT = threading.Event()


logger = logging.getLogger("shepherd")
logger.setLevel(logging.INFO)
logger.handlers.clear()
formatter = logging.Formatter("%(asctime)s %(levelname)s [shepherd] %(message)s")

stream_handler = logging.StreamHandler()
stream_handler.setFormatter(formatter)
logger.addHandler(stream_handler)

file_handler = logging.FileHandler(LOG_PATH, encoding="utf-8")
file_handler.setFormatter(formatter)
logger.addHandler(file_handler)


@dataclass
class ContainerRecord:
    job_id: str
    job_type: str
    ttl_seconds: int
    status: str
    created_at: str
    docker_container_name: str
    docker_image: str
    exposed_port: int | None
    started_at: float
    last_checked_at: str | None = None
    last_alive_at: str | None = None
    ended_at: str | None = None
    shutdown_reason: str | None = None
    error_message: str | None = None

    def remaining_ttl_seconds(self) -> int:
        elapsed = int(time.time() - self.started_at)
        return max(self.ttl_seconds - elapsed, 0)

    def to_dict(self) -> dict:
        return {
            "jobId": self.job_id,
            "type": self.job_type,
            "ttlSeconds": self.ttl_seconds,
            "remainingTTLSeconds": self.remaining_ttl_seconds(),
            "status": self.status,
            "createdAt": self.created_at,
            "containerName": self.docker_container_name,
            "image": self.docker_image,
            "port": self.exposed_port,
            "startedAtEpoch": self.started_at,
            "lastCheckedAt": self.last_checked_at,
            "lastAliveAt": self.last_alive_at,
            "endedAt": self.ended_at,
            "shutdownReason": self.shutdown_reason,
            "errorMessage": self.error_message,
        }


class DockerRuntimeError(RuntimeError):
    pass


class ShepherdProcessingError(RuntimeError):
    pass


@dataclass(frozen=True)
class JobTypeDefinition:
    job_type: str
    image: str
    container_port: int
    healthcheck_url: str


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def append_event(event_type: str, record: ContainerRecord, **metadata: object) -> None:
    event = {
        "timestamp": utc_now_iso(),
        "eventType": event_type,
        "record": record.to_dict(),
        "metadata": metadata,
    }
    with EVENT_LOG_LOCK:
        with EVENT_LOG_PATH.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(event) + "\n")


def run_docker_command(args: list[str]) -> str:
    command = ["docker", *args]
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise DockerRuntimeError(result.stderr.strip() or result.stdout.strip() or "docker command failed")
    return result.stdout.strip()


def load_job_definitions() -> dict[str, JobTypeDefinition]:
    definitions: dict[str, JobTypeDefinition] = {}

    if not JOBS_DIRECTORY.exists():
        raise DockerRuntimeError(f"Jobs directory does not exist: {JOBS_DIRECTORY}")

    for path in sorted(JOBS_DIRECTORY.glob("*.yaml")):
        with path.open("r", encoding="utf-8") as handle:
            payload = yaml.safe_load(handle) or {}

        job_type = str(payload.get("type", path.stem))
        image = payload.get("image")
        container_port = payload.get("container_port")
        healthcheck_url = payload.get("healthcheck_url")

        if not image or not container_port or not healthcheck_url:
            raise DockerRuntimeError(f"Invalid job definition in {path}")

        definitions[job_type] = JobTypeDefinition(
            job_type=job_type,
            image=str(image),
            container_port=int(container_port),
            healthcheck_url=str(healthcheck_url),
        )

    if not definitions:
        raise DockerRuntimeError(f"No job definitions found in {JOBS_DIRECTORY}")

    return definitions


def job_definition_for(job_type: str) -> JobTypeDefinition:
    definition = JOB_DEFINITIONS.get(job_type)
    if definition is None:
        raise DockerRuntimeError(f"Unsupported job type: {job_type}")
    return definition


def build_failed_record(job: JobEvent, reason: str, error_message: str) -> ContainerRecord:
    return ContainerRecord(
        job_id=job.jobId,
        job_type=job.type,
        ttl_seconds=job.containerTTLSeconds,
        status="failed",
        created_at=job.createdAt,
        docker_container_name="-",
        docker_image="-",
        exposed_port=None,
        started_at=time.time(),
        ended_at=utc_now_iso(),
        shutdown_reason=reason,
        error_message=error_message,
    )


def remember_failed_job(job: JobEvent, reason: str, error_message: str) -> ContainerRecord:
    record = build_failed_record(job, reason, error_message)
    with STATE_LOCK:
        HISTORY_CONTAINERS.insert(0, record)
    append_event("job_failed", record)
    logger.warning(
        "Rejected job %s type=%s port=%s reason=%s error=%s",
        job.jobId,
        job.type,
        "-",
        reason,
        error_message,
    )
    return record


def build_kafka_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
        consumer_timeout_ms=1000,
    )


def create_container(job: JobEvent) -> ContainerRecord:
    definition = job_definition_for(job.type)
    container_name = f"shepherd-{job.jobId}-{job.type}-{int(time.time())}"
    port_mapping = f"127.0.0.1::{definition.container_port}"
    run_docker_command(["run", "-d", "--rm", "--name", container_name, "-p", port_mapping, definition.image])
    host_port = discover_host_port(container_name, definition.container_port)
    record = ContainerRecord(
        job_id=job.jobId,
        job_type=job.type,
        ttl_seconds=job.containerTTLSeconds,
        status="running",
        created_at=job.createdAt,
        docker_container_name=container_name,
        docker_image=definition.image,
        exposed_port=host_port,
        started_at=time.time(),
    )
    logger.info(
        "Started job %s type=%s container=%s random_port=%s",
        job.jobId,
        job.type,
        container_name,
        host_port,
    )
    append_event("job_started", record)
    return record


def process_job(job: JobEvent) -> ContainerRecord:
    logger.info("Received job %s type=%s from queue", job.jobId, job.type)
    try:
        record = create_container(job)
    except DockerRuntimeError as exc:
        return remember_failed_job(job, "job-rejected", str(exc))

    replace_existing_record(job.jobId)

    with STATE_LOCK:
        RUNNING_CONTAINERS[job.jobId] = record

    return record


def discover_host_port(container_name: str, container_port: int) -> int:
    port_output = run_docker_command(["port", container_name, f"{container_port}/tcp"])
    _, port_text = port_output.rsplit(":", 1)
    return int(port_text)


def stop_container(record: ContainerRecord, reason: str) -> None:
    try:
        run_docker_command(["stop", record.docker_container_name])
    except DockerRuntimeError as exc:
        logger.warning(
            "Failed stopping job %s type=%s container=%s random_port=%s error=%s",
            record.job_id,
            record.job_type,
            record.docker_container_name,
            record.exposed_port,
            exc,
        )
    record.status = "stopped"
    record.ended_at = utc_now_iso()
    record.shutdown_reason = reason
    logger.info(
        "Stopped job %s type=%s container=%s random_port=%s reason=%s",
        record.job_id,
        record.job_type,
        record.docker_container_name,
        record.exposed_port,
        reason,
    )
    append_event("job_stopped", record)


def check_alive(record: ContainerRecord) -> bool:
    record.last_checked_at = utc_now_iso()

    if record.exposed_port is None:
        return False

    try:
        definition = job_definition_for(record.job_type)
    except DockerRuntimeError:
        return False

    probe_url = definition.healthcheck_url.format(port=record.exposed_port)

    try:
        with request.urlopen(probe_url, timeout=3) as response:
            if response.status == HTTPStatus.OK:
                record.last_alive_at = utc_now_iso()
                return True
    except (error.URLError, TimeoutError):
        return False

    return False


def monitor_loop() -> None:
    while True:
        time.sleep(MONITOR_INTERVAL_SECONDS)
        with STATE_LOCK:
            records = list(RUNNING_CONTAINERS.values())

        for record in records:
            if record.remaining_ttl_seconds() <= 0:
                retire_record(record.job_id, "ttl-expired")
                continue

            alive = check_alive(record)
            record.status = "running" if alive else "unhealthy"
            logger.info(
                "Checked job %s type=%s container=%s random_port=%s status=%s remaining_ttl=%ss",
                record.job_id,
                record.job_type,
                record.docker_container_name,
                record.exposed_port,
                record.status,
                record.remaining_ttl_seconds(),
            )
            append_event("job_healthcheck", record, alive=alive)


def retire_record(job_id: str, reason: str) -> None:
    with STATE_LOCK:
        record = RUNNING_CONTAINERS.pop(job_id, None)

    if record is None:
        return

    stop_container(record, reason)

    with STATE_LOCK:
        HISTORY_CONTAINERS.insert(0, record)


def kill_running_job(job_id: str) -> ContainerRecord | None:
    with STATE_LOCK:
        record = RUNNING_CONTAINERS.pop(job_id, None)

    if record is None:
        return None

    stop_container(record, "manual-kill")

    with STATE_LOCK:
        HISTORY_CONTAINERS.insert(0, record)

    logger.info(
        "Killed job %s type=%s container=%s random_port=%s",
        record.job_id,
        record.job_type,
        record.docker_container_name,
        record.exposed_port,
    )
    return record


def replace_existing_record(job_id: str) -> None:
    with STATE_LOCK:
        existing = RUNNING_CONTAINERS.pop(job_id, None)

    if existing is None:
        return

    stop_container(existing, "replaced-by-new-job")

    with STATE_LOCK:
        HISTORY_CONTAINERS.insert(0, existing)


class ShepherdHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        if self.path.startswith("/api/jobs/") and self.path.endswith("/kill"):
            job_id = self.path.removeprefix("/api/jobs/").removesuffix("/kill").strip("/")
            if not job_id:
                self.send_error(HTTPStatus.BAD_REQUEST, "Missing job id")
                return

            record = kill_running_job(job_id)
            if record is None:
                self.send_error(HTTPStatus.NOT_FOUND, "Job not found or already stopped")
                return

            self.respond(
                {
                    "accepted": True,
                    "jobId": record.job_id,
                    "type": record.job_type,
                    "status": record.status,
                    "reason": record.shutdown_reason,
                    "port": record.exposed_port,
                }
            )
            return

        if self.path != "/jobs":
            self.send_error(HTTPStatus.NOT_FOUND, "Route not found")
            return

        content_length = int(self.headers.get("Content-Length", "0"))
        raw_body = self.rfile.read(content_length)

        try:
            payload = json.loads(raw_body)
            job = JobEvent(**payload)
        except (json.JSONDecodeError, TypeError):
            self.send_error(HTTPStatus.BAD_REQUEST, "Invalid job payload")
            return

        record = process_job(job)

        self.respond(
            {
                "accepted": record.status != "failed",
                "jobId": job.jobId,
                "type": job.type,
                "containerName": record.docker_container_name,
                "port": record.exposed_port,
                "status": record.status,
                "reason": record.shutdown_reason,
                "error": record.error_message,
            }
        )

    def do_GET(self) -> None:
        if self.path == "/" or self.path.startswith("/?"):
            self.respond_html(render_dashboard())
            return
        if self.path == "/api/containers":
            self.respond_json(current_state())
            return
        self.send_error(HTTPStatus.NOT_FOUND, "Route not found")

    def respond(self, payload: dict) -> None:
        self.respond_json(payload)

    def respond_json(self, payload: dict | list) -> None:
        response_body = json.dumps(payload).encode("utf-8")
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response_body)))
        self.end_headers()
        self.wfile.write(response_body)

    def respond_html(self, html: str) -> None:
        response_body = html.encode("utf-8")
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(response_body)))
        self.end_headers()
        self.wfile.write(response_body)

    def log_message(self, format: str, *args) -> None:
        return


def current_state() -> dict:
    with STATE_LOCK:
        running = [record.to_dict() for record in RUNNING_CONTAINERS.values()]
        history = [record.to_dict() for record in HISTORY_CONTAINERS]
    return {"running": running, "history": history}


def render_table(rows: list[dict], empty_label: str) -> str:
    if not rows:
        return f"<p>{empty_label}</p>"

    row_html = []
    for row in rows:
        row_html.append(
            "<tr>"
            f"<td>{escape(str(row['jobId']))}</td>"
            f"<td>{escape(str(row['type']))}</td>"
            f"<td>{escape(str(row['status']))}</td>"
            f"<td>{escape(str(row['port'] or '-'))}</td>"
            f"<td>{escape(str(row['remainingTTLSeconds']))}</td>"
            f"<td>{escape(str(row['createdAt']))}</td>"
            f"<td>{escape(str(row['containerName']))}</td>"
            f"<td>{escape(str(row['shutdownReason'] or '-'))}</td>"
            f"<td>{escape(str(row['errorMessage'] or '-'))}</td>"
            f"<td>{escape(str(row.get('actionLabel', '-')))}</td>"
            "</tr>"
        )

    return (
        "<table>"
        "<thead><tr>"
        "<th>Job ID</th><th>Type</th><th>Status</th><th>Port</th>"
        "<th>Remaining TTL</th><th>Created At</th><th>Container</th><th>Shutdown Reason</th><th>Error</th><th>Action</th>"
        "</tr></thead>"
        f"<tbody>{''.join(row_html)}</tbody>"
        "</table>"
    )


def render_dashboard() -> str:
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Shepherd Dashboard</title>
  <style>
    :root {{
      --bg: #f4efe7;
      --panel: #fffaf2;
      --ink: #1e1b18;
      --accent: #9b3d12;
      --line: #decfbd;
    }}
    body {{
      margin: 0;
      font-family: Georgia, "Times New Roman", serif;
      color: var(--ink);
      background: radial-gradient(circle at top, #fff7eb, var(--bg) 65%);
    }}
    main {{
      max-width: 1100px;
      margin: 0 auto;
      padding: 32px 20px 48px;
    }}
    h1 {{
      margin-bottom: 8px;
    }}
    .card {{
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 16px;
      padding: 18px;
      margin-top: 20px;
      box-shadow: 0 10px 30px rgba(0, 0, 0, 0.06);
    }}
    table {{
      width: 100%;
      border-collapse: collapse;
      font-size: 14px;
    }}
    th, td {{
      text-align: left;
      padding: 10px 8px;
      border-bottom: 1px solid var(--line);
      vertical-align: top;
    }}
    th {{
      color: var(--accent);
    }}
    code {{
      background: #f2e6d7;
      padding: 2px 6px;
      border-radius: 6px;
    }}
    .stamp {{
      color: #6e6255;
      font-size: 14px;
    }}
    button.kill {{
      border: 0;
      border-radius: 999px;
      padding: 8px 12px;
      font: inherit;
      background: #9b3d12;
      color: #fffaf2;
      cursor: pointer;
    }}
    button.kill:disabled {{
      opacity: 0.5;
      cursor: wait;
    }}
  </style>
</head>
<body>
  <main>
    <h1>Shepherd Dashboard</h1>
    <p>Observe active and retired job containers. JSON state is available at <code>/api/containers</code>.</p>
    <p class="stamp">Auto-refreshes every 5 seconds.</p>
    <section class="card">
      <h2>Running Containers</h2>
      <div id="running-table">Loading...</div>
    </section>
    <section class="card">
      <h2>Historical Containers</h2>
      <div id="history-table">Loading...</div>
    </section>
  </main>
  <script>
    async function killJob(jobId) {{
      const button = document.querySelector(`[data-kill-job="${{jobId}}"]`);
      if (button) {{
        button.disabled = true;
      }}

      try {{
        const response = await fetch(`/api/jobs/${{encodeURIComponent(jobId)}}/kill`, {{
          method: 'POST'
        }});

        if (!response.ok) {{
          const message = await response.text();
          throw new Error(message || 'Kill request failed');
        }}

        await refresh();
      }} catch (error) {{
        alert(`Failed to kill job ${{jobId}}: ${{error.message}}`);
      }} finally {{
        if (button) {{
          button.disabled = false;
        }}
      }}
    }}

    function renderTable(rows, emptyLabel) {{
      if (!rows.length) {{
        return `<p>${{emptyLabel}}</p>`;
      }}

      const actionCell = (row) => {{
        if (row.status === 'running' || row.status === 'unhealthy') {{
          return `<button class="kill" data-kill-job="${{row.jobId}}" onclick="killJob('${{row.jobId}}')">Kill</button>`;
        }}
        return '-';
      }};

      const body = rows.map((row) => `
        <tr>
          <td>${{row.jobId}}</td>
          <td>${{row.type}}</td>
          <td>${{row.status}}</td>
          <td>${{row.port ?? '-'}}</td>
          <td>${{row.remainingTTLSeconds}}</td>
          <td>${{row.createdAt}}</td>
          <td>${{row.containerName}}</td>
          <td>${{row.shutdownReason ?? '-'}}</td>
          <td>${{row.errorMessage ?? '-'}}</td>
          <td>${{actionCell(row)}}</td>
        </tr>
      `).join('');

      return `
        <table>
          <thead>
            <tr>
              <th>Job ID</th>
              <th>Type</th>
              <th>Status</th>
              <th>Port</th>
              <th>Remaining TTL</th>
              <th>Created At</th>
              <th>Container</th>
              <th>Shutdown Reason</th>
              <th>Error</th>
              <th>Action</th>
            </tr>
          </thead>
          <tbody>${{body}}</tbody>
        </table>
      `;
    }}

    async function refresh() {{
      const response = await fetch('/api/containers');
      const payload = await response.json();
      document.getElementById('running-table').innerHTML = renderTable(payload.running, 'No running containers.');
      document.getElementById('history-table').innerHTML = renderTable(payload.history, 'No stopped containers yet.');
    }}

    refresh();
    setInterval(refresh, 5000);
  </script>
</body>
</html>"""


def shutdown_all_running(reason: str) -> None:
    with STATE_LOCK:
        job_ids = list(RUNNING_CONTAINERS.keys())

    for job_id in job_ids:
        retire_record(job_id, reason)


def kafka_consume_loop() -> None:
    consumer = build_kafka_consumer()
    logger.info(
        "Kafka consumer listening on topic=%s bootstrap_servers=%s group_id=%s",
        KAFKA_TOPIC,
        KAFKA_BOOTSTRAP_SERVERS,
        KAFKA_GROUP_ID,
    )
    try:
        while not SHUTDOWN_EVENT.is_set():
            for message in consumer:
                if SHUTDOWN_EVENT.is_set():
                    break

                try:
                    job = JobEvent(**message.value)
                except TypeError as exc:
                    logger.warning(
                        "Skipping invalid Kafka message topic=%s partition=%s offset=%s error=%s payload=%s",
                        message.topic,
                        message.partition,
                        message.offset,
                        exc,
                        message.value,
                    )
                    consumer.commit()
                    continue

                record = process_job(job)
                logger.info(
                    "Consumed Kafka job topic=%s partition=%s offset=%s job_id=%s type=%s status=%s",
                    message.topic,
                    message.partition,
                    message.offset,
                    job.jobId,
                    job.type,
                    record.status,
                )
                consumer.commit()
    finally:
        consumer.close()


def main() -> None:
    global JOB_DEFINITIONS
    JOB_DEFINITIONS = load_job_definitions()
    logger.info("Loaded job definitions: %s", ", ".join(sorted(JOB_DEFINITIONS)))
    kafka_thread = threading.Thread(target=kafka_consume_loop, name="shepherd-kafka", daemon=True)
    kafka_thread.start()
    monitor_thread = threading.Thread(target=monitor_loop, name="shepherd-monitor", daemon=True)
    monitor_thread.start()

    server = ThreadingHTTPServer((SHEPHERD_HOST, SHEPHERD_PORT), ShepherdHandler)
    logger.info("Shepherd listening on http://%s:%s", SHEPHERD_HOST, SHEPHERD_PORT)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("Shepherd shutting down.")
    finally:
        SHUTDOWN_EVENT.set()
        shutdown_all_running("shepherd-shutdown")
        server.server_close()


if __name__ == "__main__":
    main()
