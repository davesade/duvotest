import json
import logging
import os
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib import error, request

from job_event import JobEvent


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [consumer] %(message)s",
)

CONSUMER_HOST = os.getenv("CONSUMER_HOST", "127.0.0.1")
CONSUMER_PORT = int(os.getenv("CONSUMER_PORT", "8000"))
SHEPHERD_ENDPOINT = os.getenv("SHEPHERD_ENDPOINT", "http://127.0.0.1:8001/jobs")


class JobConsumerHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        if self.path != "/jobs":
            self.send_error(HTTPStatus.NOT_FOUND, "Route not found")
            return

        content_length = int(self.headers.get("Content-Length", "0"))
        raw_body = self.rfile.read(content_length)

        try:
            event_payload = json.loads(raw_body)
        except json.JSONDecodeError:
            self.send_error(HTTPStatus.BAD_REQUEST, "Invalid JSON payload")
            return

        try:
            event = JobEvent(**event_payload)
        except TypeError:
            self.send_error(HTTPStatus.BAD_REQUEST, "Invalid job payload")
            return

        self.route_event(event)
        try:
            shepherd_response = self.forward_to_shepherd(event)
        except RuntimeError as exc:
            self.send_error(HTTPStatus.BAD_GATEWAY, str(exc))
            return

        self.respond(
            {
                "accepted": True,
                "jobId": event.jobId,
                "type": event.type,
                "shepherd": shepherd_response,
            }
        )

    def route_event(self, event: JobEvent) -> None:
        handlers = {
            "http": self.handle_http,
            "browser": self.handle_browser,
        }
        handler = handlers.get(event.type, self.handle_unknown)
        handler(event)

    def handle_http(self, event: JobEvent) -> None:
        logging.info("Accepted HTTP event: %s", event.to_dict())

    def handle_browser(self, event: JobEvent) -> None:
        logging.info("Accepted browser event: %s", event.to_dict())

    def handle_unknown(self, event: JobEvent) -> None:
        logging.warning("Accepted unknown event type: %s", event.to_dict())

    def forward_to_shepherd(self, event: JobEvent) -> dict:
        shepherd_request = request.Request(
            SHEPHERD_ENDPOINT,
            data=event.to_json_bytes(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )

        try:
            with request.urlopen(shepherd_request) as response:
                return json.loads(response.read().decode("utf-8"))
        except error.URLError as exc:
            raise RuntimeError(f"Failed forwarding to shepherd: {exc}") from exc

    def respond(self, payload: dict) -> None:
        response_body = json.dumps(payload).encode("utf-8")
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response_body)))
        self.end_headers()
        self.wfile.write(response_body)

    def log_message(self, format: str, *args) -> None:
        return


def main() -> None:
    server = ThreadingHTTPServer((CONSUMER_HOST, CONSUMER_PORT), JobConsumerHandler)
    logging.info("Consumer listening on http://%s:%s/jobs", CONSUMER_HOST, CONSUMER_PORT)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logging.info("Consumer shutting down.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
