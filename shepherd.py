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

import yaml

from job_event import JobEvent


LOG_PATH = Path("shepherd.log")
JOBS_DIRECTORY = Path(os.getenv("JOBS_DIRECTORY", "jobs"))
STATE_LOCK = threading.Lock()
RUNNING_CONTAINERS: dict[str, "ContainerRecord"] = {}
HISTORY_CONTAINERS: list["ContainerRecord"] = []
MONITOR_INTERVAL_SECONDS = int(os.getenv("SHEPHERD_MONITOR_INTERVAL_SECONDS", "5"))
SHEPHERD_HOST = os.getenv("SHEPHERD_HOST", "127.0.0.1")
SHEPHERD_PORT = int(os.getenv("SHEPHERD_PORT", "8001"))
JOB_DEFINITIONS: dict[str, "JobTypeDefinition"] = {}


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
            "lastCheckedAt": self.last_checked_at,
            "lastAliveAt": self.last_alive_at,
            "endedAt": self.ended_at,
            "shutdownReason": self.shutdown_reason,
            "errorMessage": self.error_message,
        }


class DockerRuntimeError(RuntimeError):
    pass


@dataclass(frozen=True)
class JobTypeDefinition:
    job_type: str
    image: str
    container_port: int
    healthcheck_url: str


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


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
    logger.warning(
        "Rejected job %s type=%s port=%s reason=%s error=%s",
        job.jobId,
        job.type,
        "-",
        reason,
        error_message,
    )
    return record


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


def retire_record(job_id: str, reason: str) -> None:
    with STATE_LOCK:
        record = RUNNING_CONTAINERS.pop(job_id, None)

    if record is None:
        return

    stop_container(record, reason)

    with STATE_LOCK:
        HISTORY_CONTAINERS.insert(0, record)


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

        try:
            record = create_container(job)
        except DockerRuntimeError as exc:
            failed_record = remember_failed_job(job, "job-rejected", str(exc))
            self.respond(
                {
                    "accepted": False,
                    "jobId": job.jobId,
                    "type": job.type,
                    "status": failed_record.status,
                    "reason": failed_record.shutdown_reason,
                    "error": failed_record.error_message,
                }
            )
            return

        replace_existing_record(job.jobId)

        with STATE_LOCK:
            RUNNING_CONTAINERS[job.jobId] = record

        self.respond(
            {
                "accepted": True,
                "jobId": job.jobId,
                "type": job.type,
                "containerName": record.docker_container_name,
                "port": record.exposed_port,
                "status": record.status,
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
            "</tr>"
        )

    return (
        "<table>"
        "<thead><tr>"
        "<th>Job ID</th><th>Type</th><th>Status</th><th>Port</th>"
        "<th>Remaining TTL</th><th>Created At</th><th>Container</th><th>Shutdown Reason</th><th>Error</th>"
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
    function renderTable(rows, emptyLabel) {{
      if (!rows.length) {{
        return `<p>${{emptyLabel}}</p>`;
      }}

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


def main() -> None:
    global JOB_DEFINITIONS
    JOB_DEFINITIONS = load_job_definitions()
    logger.info("Loaded job definitions: %s", ", ".join(sorted(JOB_DEFINITIONS)))
    monitor_thread = threading.Thread(target=monitor_loop, name="shepherd-monitor", daemon=True)
    monitor_thread.start()

    server = ThreadingHTTPServer((SHEPHERD_HOST, SHEPHERD_PORT), ShepherdHandler)
    logger.info("Shepherd listening on http://%s:%s", SHEPHERD_HOST, SHEPHERD_PORT)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("Shepherd shutting down.")
    finally:
        shutdown_all_running("shepherd-shutdown")
        server.server_close()


if __name__ == "__main__":
    main()
