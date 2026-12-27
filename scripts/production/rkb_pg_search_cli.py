"""Small persistent read-only RKB search CLI for the rkb-comments OpenCode tool.

One process owns one rkb_reader connection and one pinned BGE encoder. It accepts
newline-delimited JSON on stdin and returns one JSON result per request on stdout.
No recovery journal, controller authority, or per-run operation receipts are used.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import sys
import time
from pathlib import Path
from uuid import UUID

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts" / "production"))

from psycopg import AsyncConnection
from psycopg.rows import tuple_row

from regional_knowledge.kaggle_protocol import QueryFilters
from regional_knowledge.kaggle_search import fused_search

MAX_REQUEST_BYTES = 16 * 1024
MAX_RESULT_BYTES = 240 * 1024
MAX_BODY_CHARS = 6000
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


def _unique_pairs(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate_json_key")
        value[key] = item
    return value


def parse_request(raw: bytes) -> dict:
    if len(raw) > MAX_REQUEST_BYTES:
        raise ValueError("request_too_large")
    value = json.loads(
        raw.decode("utf-8"),
        object_pairs_hook=_unique_pairs,
        parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite_json")),
    )
    required = {
        "query", "source_ids", "opencode_session_id",
        "opencode_message_id", "opencode_tool_call_id", "invocation_id",
    }
    if not isinstance(value, dict) or set(value) != required:
        raise ValueError("invalid_request_shape")
    query = value["query"]
    if (not isinstance(query, str) or not query.strip() or len(query) > 1000
            or len(query.encode("utf-8")) > 4096):
        raise ValueError("query_out_of_bounds")
    ids = value["source_ids"]
    if ids is not None:
        if not isinstance(ids, list) or not 1 <= len(ids) <= 32:
            raise ValueError("source_ids_out_of_bounds")
        for item in ids:
            if not isinstance(item, str):
                raise ValueError("source_id_must_be_text")
            UUID(item)
        if len(set(ids)) != len(ids):
            raise ValueError("duplicate_source_id")
    for field in ("opencode_session_id", "opencode_message_id", "opencode_tool_call_id"):
        item = value[field]
        if not isinstance(item, str) or not item or len(item) > 256:
            raise ValueError("invalid_" + field)
    if not isinstance(value["invocation_id"], str):
        raise ValueError("invalid_invocation_id")
    UUID(value["invocation_id"])
    return value


def correlation_id_from_raw(raw: bytes) -> str | None:
    """Recover only an unambiguous valid invocation ID for an error response."""
    if not isinstance(raw, bytes) or len(raw) > MAX_REQUEST_BYTES:
        return None
    try:
        value = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_unique_pairs,
            parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite_json")),
        )
    except (UnicodeDecodeError, ValueError, TypeError):
        return None
    if not isinstance(value, dict) or not isinstance(value.get("invocation_id"), str):
        return None
    invocation_id = value["invocation_id"]
    try:
        UUID(invocation_id)
    except ValueError:
        return None
    return invocation_id


def read_snapshot(path: str | Path) -> dict:
    source = Path(path)
    if source.is_symlink() or not source.is_file() or source.stat().st_size > 32 * 1024:
        raise RuntimeError("snapshot_manifest_unavailable")
    value = json.loads(source.read_text(encoding="utf-8"), object_pairs_hook=_unique_pairs)
    required = {
        "dataset_slug", "dataset_version", "manifest_sha256",
        "database_generation", "base_sequence", "snapshot_time", "coverage",
    }
    if not isinstance(value, dict) or set(value) != required:
        raise RuntimeError("snapshot_manifest_invalid")
    if (value["dataset_slug"] != "zigomaro/rkb-pg-checkpoints"
            or type(value["dataset_version"]) is not int or value["dataset_version"] < 1
            or not isinstance(value["manifest_sha256"], str)
            or not _SHA256.fullmatch(value["manifest_sha256"])
            or not isinstance(value["database_generation"], str) or not value["database_generation"]
            or type(value["base_sequence"]) is not int or value["base_sequence"] < 0
            or not isinstance(value["snapshot_time"], str)
            or not isinstance(value["coverage"], dict)
            or type(value["coverage"].get("source_heads")) is not int
            or value["coverage"]["source_heads"] < 1
            or type(value["coverage"].get("min_sequence")) is not int
            or value["coverage"]["min_sequence"] < 0
            or type(value["coverage"].get("max_sequence")) is not int
            or not value["coverage"]["min_sequence"] <= value["coverage"]["max_sequence"] <= value["base_sequence"]):
        raise RuntimeError("snapshot_manifest_invalid")
    return value


async def open_reader(*, socket_dir: str, port: int, snapshot: dict):
    connection = await AsyncConnection.connect(
        host=socket_dir,
        port=port,
        dbname="rkb",
        user="rkb_reader",
        row_factory=tuple_row,
        autocommit=False,
        connect_timeout=5,
    )
    try:
        async with connection.transaction():
            async with connection.cursor() as cursor:
                await cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                await cursor.execute(
                    """SELECT current_database(), current_user,
                              current_setting('transaction_read_only'),
                              current_setting('server_version_num'),
                              (SELECT extversion FROM pg_extension WHERE extname='vector'),
                              (SELECT database_generation FROM rkb_v4.recovery_state WHERE singleton),
                              (SELECT applied_seq FROM rkb_v4.recovery_state WHERE singleton)"""
                )
                row = await cursor.fetchone()
        database, role, read_only, pg_version, vector, generation, applied_sequence = row
        if (database != "rkb" or role != "rkb_reader" or read_only != "on"
                or not str(pg_version).startswith("17") or vector != "0.8.4"
                or generation != snapshot["database_generation"]
                or type(applied_sequence) is not int
                or applied_sequence < snapshot["base_sequence"]):
            raise RuntimeError("postgres_snapshot_mismatch")
        snapshot = {
            **snapshot,
            "postgres_version": str(pg_version),
            "pgvector_version": vector,
            "applied_sequence": applied_sequence,
        }
        return connection, snapshot
    except Exception:
        await connection.close()
        raise


def serialize_result(result, request: dict, snapshot: dict, elapsed_ms: float) -> dict:
    evidence = []
    for item in result.evidence[:3]:
        provenance = item.source_provenance if isinstance(item.source_provenance, dict) else {}
        evidence.append({
            "passage_id": item.passage_id,
            "source_id": item.source_id,
            "revision": item.revision,
            "locator": item.locator,
            "title": str(provenance.get("title") or "")[:200],
            "body": item.body[:MAX_BODY_CHARS],
            "bibliography": item.bibliography[:1500],
        })
    return {
        "codec": "rkb.local-search-result.v1",
        "status": "evidence_returned" if evidence else "no_passages_in_snapshot",
        "invocation_id": request["invocation_id"],
        "opencode_session_id": request["opencode_session_id"],
        "opencode_message_id": request["opencode_message_id"],
        "opencode_tool_call_id": request["opencode_tool_call_id"],
        "snapshot": snapshot,
        "query_sha256": hashlib.sha256(request["query"].encode()).hexdigest(),
        "result_incomplete": result.incomplete,
        "limitation": result.limitation,
        "elapsed_ms": round(elapsed_ms, 3),
        "evidence": evidence,
    }


async def search_request(connection, encode, request: dict, snapshot: dict, *, search_impl=None) -> dict:
    search_impl = search_impl or fused_search
    started = time.monotonic()
    filters = QueryFilters(
        kinds=("source",),
        source_ids=tuple(request["source_ids"]) if request["source_ids"] is not None else None,
    )
    result = await search_impl(
        connection,
        request["query"],
        encode=encode,
        filters=filters,
        top_k=3,
        candidate_budget=100,
        timeout_seconds=2.0,
    )
    return serialize_result(result, request, snapshot, (time.monotonic() - started) * 1000)


async def serve() -> int:
    snapshot = read_snapshot(os.environ["RKB_PG_SNAPSHOT_INFO"])
    socket_dir = os.environ["RKB_PG_SOCKET_DIR"]
    port = int(os.environ.get("RKB_PG_PORT", "5432"))
    if not 1 <= port <= 65535:
        raise RuntimeError("postgres_port_invalid")

    from bge_kaggle_worker import load_encoder
    encoder = load_encoder()

    async def encode(text: str):
        return await asyncio.to_thread(encoder, text)

    connection, snapshot = await open_reader(
        socket_dir=socket_dir,
        port=port,
        snapshot=snapshot,
    )
    ready = {"type": "ready", "snapshot": snapshot}
    sys.stdout.write(json.dumps(ready, ensure_ascii=False, separators=(",", ":")) + "\n")
    sys.stdout.flush()
    try:
        for raw in sys.stdin.buffer:
            request = None
            try:
                request = parse_request(raw)
                result = await search_request(connection, encode, request, snapshot)
            except Exception as error:
                result = {
                    "codec": "rkb.local-search-result.v1",
                    "status": "unavailable",
                    "invocation_id": (
                        request.get("invocation_id") if request
                        else correlation_id_from_raw(raw)
                    ),
                    "error_type": type(error).__name__,
                    "reason": str(error)[:200],
                    "snapshot": snapshot,
                    "evidence": [],
                }
            output = json.dumps(result, ensure_ascii=False, separators=(",", ":")).encode()
            if len(output) > MAX_RESULT_BYTES:
                output = json.dumps({
                    "codec": "rkb.local-search-result.v1",
                    "status": "unavailable",
                    "invocation_id": result.get("invocation_id"),
                    "reason": "result_too_large",
                    "snapshot": snapshot,
                    "evidence": [],
                }, separators=(",", ":")).encode()
            sys.stdout.buffer.write(output + b"\n")
            sys.stdout.buffer.flush()
    finally:
        await connection.close()
    return 0


def main() -> int:
    try:
        return asyncio.run(serve())
    except Exception as error:
        sys.stderr.write(type(error).__name__ + ": " + str(error)[:240] + "\n")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
