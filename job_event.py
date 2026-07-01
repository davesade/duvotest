import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone


@dataclass(frozen=True)
class JobEvent:
    jobId: str
    type: str
    containerTTLSeconds: int
    status: str
    createdAt: str

    @classmethod
    def from_template(
        cls,
        job_id: str,
        job_type: str,
        *,
        container_ttl_seconds: int = 300,
        status: str = "created",
    ) -> "JobEvent":
        return cls(
            jobId=job_id,
            type=job_type,
            containerTTLSeconds=container_ttl_seconds,
            status=status,
            createdAt=datetime.now(timezone.utc).isoformat(),
        )

    def to_dict(self) -> dict:
        return asdict(self)

    def to_json_bytes(self) -> bytes:
        return json.dumps(self.to_dict()).encode("utf-8")
