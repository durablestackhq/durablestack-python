from __future__ import annotations

from datetime import UTC, datetime

from durablestack.core.utils import deserialize_payload
from durablestack.postgres.store import _row_to_run


def _row(payload: object) -> dict[str, object]:
    now = datetime.now(tz=UTC)
    return {
        "id": "6d9c4f5b-5163-442b-aafa-78f385b601b5",
        "job_name": "job",
        "status": "pending",
        "payload_json": payload,
        "attempt": 0,
        "max_attempts": 3,
        "created_at_utc": now,
        "scheduled_for_utc": now,
        "lease_owner": None,
        "lease_until_utc": None,
        "started_at_utc": None,
        "completed_at_utc": None,
        "error_message": None,
        "schedule_slot_utc": None,
    }


def test_jsonb_text_from_asyncpg_is_not_double_encoded() -> None:
    run = _row_to_run(_row('{"to": "hello@example.com"}'))  # type: ignore[arg-type]

    assert deserialize_payload(run.payload_json) == {"to": "hello@example.com"}


def test_jsonb_string_payload_round_trips() -> None:
    run = _row_to_run(_row('"hello"'))  # type: ignore[arg-type]

    assert deserialize_payload(run.payload_json) == "hello"


def test_decoded_jsonb_value_is_encoded_once() -> None:
    run = _row_to_run(_row({"to": "hello@example.com"}))  # type: ignore[arg-type]

    assert deserialize_payload(run.payload_json) == {"to": "hello@example.com"}


def test_missing_payload_stays_none() -> None:
    run = _row_to_run(_row(None))  # type: ignore[arg-type]

    assert run.payload_json is None
