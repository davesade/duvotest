import json
import logging
import os
import subprocess
import time
from dataclasses import dataclass
from html import escape
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib import error, request

import yaml


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [observer] %(message)s",
)

EVENT_LOG_PATH = Path(os.getenv("SHEPHERD_EVENT_LOG_PATH", "shepherd_events.jsonl"))
JOBS_DIRECTORY = Path(os.getenv("JOBS_DIRECTORY", "jobs"))
OBSERVER_HOST = os.getenv("OBSERVER_HOST", "127.0.0.1")
OBSERVER_PORT = int(os.getenv("OBSERVER_PORT", "8010"))


@dataclass(frozen=True)
class JobTypeDefinition:
    job_type: str
    healthcheck_url: str


def utc_now_epoch() -> float:
    return time.time()


def run_docker_command(args: list[str]) -> str:
    result = subprocess.run(["docker", *args], capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip() or "docker command failed")
    return result.stdout.strip()


def load_job_definitions() -> dict[str, JobTypeDefinition]:
    definitions: dict[str, JobTypeDefinition] = {}
    for path in sorted(JOBS_DIRECTORY.glob("*.yaml")):
        with path.open("r", encoding="utf-8") as handle:
            payload = yaml.safe_load(handle) or {}
        job_type = str(payload.get("type", path.stem))
        healthcheck_url = payload.get("healthcheck_url")
        if healthcheck_url:
            definitions[job_type] = JobTypeDefinition(job_type=job_type, healthcheck_url=str(healthcheck_url))
    return definitions


def load_event_log() -> list[dict]:
    if not EVENT_LOG_PATH.exists():
        return []

    events: list[dict] = []
    with EVENT_LOG_PATH.open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                logging.warning("Skipping malformed event log line")
    return events


def rebuild_state() -> dict:
    running: dict[str, dict] = {}
    history: list[dict] = []

    for event in load_event_log():
        record = dict(event.get("record", {}))
        event_type = event.get("eventType")
        if not record:
            continue

        record["lastEventType"] = event_type
        if event_type in {"job_started", "job_healthcheck"}:
            running[record["jobId"]] = record
            continue

        if event_type in {"job_stopped", "job_killed", "job_failed"}:
            running.pop(record["jobId"], None)
            history.insert(0, record)

    return {"running": list(running.values()), "history": history}


def refresh_docker_state(rows: list[dict], definitions: dict[str, JobTypeDefinition]) -> list[dict]:
    refreshed: list[dict] = []
    for row in rows:
        row = dict(row)
        row["remainingTTLSeconds"] = compute_remaining_ttl(row)
        row["liveState"] = "unknown"

        container_name = row.get("containerName")
        if not container_name or container_name == "-":
            refreshed.append(row)
            continue

        try:
            output = run_docker_command(["ps", "--filter", f"name={container_name}", "--format", "{{.Names}}"])
            exists = any(line.strip() == container_name for line in output.splitlines())
        except RuntimeError as exc:
            row["liveState"] = f"docker-error: {exc}"
            refreshed.append(row)
            continue

        if not exists:
            row["status"] = "missing"
            row["liveState"] = "container-not-found"
            refreshed.append(row)
            continue

        row["liveState"] = "container-running"
        definition = definitions.get(str(row.get("type")))
        port = row.get("port")
        if definition and port:
            probe_url = definition.healthcheck_url.format(port=port)
            try:
                with request.urlopen(probe_url, timeout=3) as response:
                    row["status"] = "running" if response.status == HTTPStatus.OK else "unhealthy"
                    row["liveState"] = f"healthcheck:{response.status}"
            except (error.URLError, TimeoutError):
                row["status"] = "unhealthy"
                row["liveState"] = "healthcheck-failed"

        refreshed.append(row)
    return refreshed


def compute_remaining_ttl(row: dict) -> int:
    started_at = float(row.get("startedAtEpoch") or utc_now_epoch())
    ttl_seconds = int(row.get("ttlSeconds") or 0)
    elapsed = int(utc_now_epoch() - started_at)
    return max(ttl_seconds - elapsed, 0)


def current_state() -> dict:
    definitions = load_job_definitions()
    state = rebuild_state()
    state["running"] = refresh_docker_state(state["running"], definitions)
    return state


def render_dashboard() -> str:
    return """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Job Observer</title>
  <style>
    :root {
      --bg: #eef2e8;
      --panel: #fbfdf7;
      --ink: #1a1d18;
      --accent: #31603b;
      --line: #cfd9ca;
    }
    body {
      margin: 0;
      font-family: Georgia, "Times New Roman", serif;
      color: var(--ink);
      background: linear-gradient(180deg, #f7fbf2 0%, var(--bg) 100%);
    }
    main {
      max-width: 1200px;
      margin: 0 auto;
      padding: 32px 20px 48px;
    }
    .card {
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 16px;
      padding: 18px;
      margin-top: 20px;
      box-shadow: 0 12px 28px rgba(0, 0, 0, 0.05);
    }
    table {
      width: 100%;
      border-collapse: collapse;
      font-size: 14px;
    }
    th, td {
      text-align: left;
      padding: 10px 8px;
      border-bottom: 1px solid var(--line);
      vertical-align: top;
    }
    th {
      color: var(--accent);
    }
    code {
      background: #e3ecdf;
      padding: 2px 6px;
      border-radius: 6px;
    }
  </style>
</head>
<body>
  <main>
    <h1>Observer Dashboard</h1>
    <p>This process reads <code>shepherd_events.jsonl</code> and cross-checks Docker directly, so it can keep showing state even if shepherd is down.</p>
    <section class="card">
      <h2>Running Jobs</h2>
      <div id="running-table">Loading...</div>
    </section>
    <section class="card">
      <h2>Historical Jobs</h2>
      <div id="history-table">Loading...</div>
    </section>
  </main>
  <script>
    function renderTable(rows, emptyLabel) {
      if (!rows.length) {
        return `<p>${emptyLabel}</p>`;
      }

      const body = rows.map((row) => `
        <tr>
          <td>${row.jobId}</td>
          <td>${row.type}</td>
          <td>${row.status}</td>
          <td>${row.port ?? '-'}</td>
          <td>${row.remainingTTLSeconds ?? '-'}</td>
          <td>${row.createdAt}</td>
          <td>${row.containerName}</td>
          <td>${row.shutdownReason ?? '-'}</td>
          <td>${row.errorMessage ?? '-'}</td>
          <td>${row.liveState ?? '-'}</td>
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
              <th>Observed Live State</th>
            </tr>
          </thead>
          <tbody>${body}</tbody>
        </table>
      `;
    }

    async function refresh() {
      const response = await fetch('/api/state');
      const payload = await response.json();
      document.getElementById('running-table').innerHTML = renderTable(payload.running, 'No running jobs.');
      document.getElementById('history-table').innerHTML = renderTable(payload.history, 'No historical jobs.');
    }

    refresh();
    setInterval(refresh, 5000);
  </script>
</body>
</html>"""


class ObserverHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path == "/" or self.path.startswith("/?"):
            self.respond_html(render_dashboard())
            return
        if self.path == "/api/state":
            self.respond_json(current_state())
            return
        self.send_error(HTTPStatus.NOT_FOUND, "Route not found")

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


def main() -> None:
    server = ThreadingHTTPServer((OBSERVER_HOST, OBSERVER_PORT), ObserverHandler)
    logging.info("Observer listening on http://%s:%s", OBSERVER_HOST, OBSERVER_PORT)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logging.info("Observer shutting down.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
