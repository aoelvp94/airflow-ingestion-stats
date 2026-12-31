from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, fields
from typing import Any, Literal
from urllib.parse import urlsplit, urlunsplit

XCOM_KEY = "transfer_stats"
SCHEMA_VERSION = 1

COUNT_FIELDS = (
    "rows_read",
    "rows_written",
    "bytes_read",
    "bytes_written",
    "files_read",
    "files_written",
)


def strip_credentials(uri: str) -> str:
    parts = urlsplit(uri)
    return urlunsplit(parts._replace(netloc=parts.netloc.rpartition("@")[2]))


@dataclass(frozen=True, slots=True, kw_only=True)
class TransferStats:
    """What one stream of a transfer knows about itself. ``None`` means unknown, never zero."""

    stream: str | None = None
    source_uri: str | None = None
    destination_uri: str | None = None
    rows_read: int | None = None
    rows_written: int | None = None
    bytes_read: int | None = None
    bytes_written: int | None = None
    files_read: int | None = None
    files_written: int | None = None
    started_at: str | None = None
    ended_at: str | None = None
    duration_s: float | None = None
    cursor_field: str | None = None
    cursor_value: str | None = None
    status: Literal["running", "success", "failed"] | None = None
    requeried_fields: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        for name in COUNT_FIELDS:
            value = getattr(self, name)
            if value is not None and (type(value) is not int or value < 0):
                raise ValueError(f"{name} must be a non-negative int or None, got {value!r}")
        if self.status not in (None, "running", "success", "failed"):
            raise ValueError(f"status must be 'running', 'success', 'failed' or None, got {self.status!r}")
        if unknown := set(self.requeried_fields) - set(COUNT_FIELDS):
            raise ValueError(f"requeried_fields has unknown names: {sorted(unknown)}")
        for name in ("source_uri", "destination_uri"):
            if uri := getattr(self, name):
                object.__setattr__(self, name, strip_credentials(uri))
        object.__setattr__(self, "requeried_fields", tuple(self.requeried_fields))

    def to_dict(self) -> dict[str, Any]:
        data = {f.name: getattr(self, f.name) for f in fields(self)}
        data["requeried_fields"] = list(self.requeried_fields) or None
        return {name: value for name, value in data.items() if value is not None}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> TransferStats:
        known = {f.name for f in fields(cls)}
        return cls(**{name: value for name, value in data.items() if name in known})


def dump_streams(streams: Iterable[TransferStats]) -> dict[str, Any]:
    return {"schema_version": SCHEMA_VERSION, "streams": [s.to_dict() for s in streams]}


def load_streams(payload: Mapping[str, Any]) -> list[TransferStats]:
    if payload.get("schema_version") != SCHEMA_VERSION:
        raise ValueError(f"unsupported transfer stats schema_version: {payload.get('schema_version')!r}")
    return [TransferStats.from_dict(s) for s in payload["streams"]]
