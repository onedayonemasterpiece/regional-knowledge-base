import json
from types import SimpleNamespace
from uuid import uuid4

import pytest

import scripts.production.rkb_pg_search_cli as cli
from scripts.production.rkb_pg_search_cli import (
    open_reader,
    parse_request,
    read_snapshot,
    search_request,
)


def request(**changes):
    value = {
        "query": "Königsberg old town",
        "source_ids": None,
        "opencode_session_id": "session-1",
        "opencode_message_id": "message-1",
        "opencode_tool_call_id": "tool-call-1",
        "invocation_id": str(uuid4()),
    }
    value.update(changes)
    return json.dumps(value, ensure_ascii=False).encode()


def snapshot():
    return {
        "dataset_slug": "zigomaro/rkb-pg-checkpoints",
        "dataset_version": 1188,
        "manifest_sha256": "a" * 64,
        "database_generation": "rkb-v4-generation",
        "base_sequence": 66843,
        "snapshot_time": "2026-12-27T10:00:00Z",
        "coverage": {"source_heads": 140, "min_sequence": 568, "max_sequence": 66843},
    }


def test_parse_request_accepts_bounded_context_and_source_filter():
    source_id = str(uuid4())
    value = parse_request(request(source_ids=[source_id]))
    assert value["query"] == "Königsberg old town"
    assert value["source_ids"] == [source_id]
    assert value["opencode_tool_call_id"] == "tool-call-1"


@pytest.mark.parametrize("raw", [
    b'{"query":"a","query":"b"}',
    request(query=" "),
    request(query="x" * 1001),
    request(source_ids=[]),
    request(source_ids=["not-a-uuid"]),
    request(extra="not-allowed"),
])
def test_parse_request_rejects_bad_or_ambiguous_input(raw):
    with pytest.raises((ValueError, json.JSONDecodeError)):
        parse_request(raw)


def test_parser_error_preserves_only_unambiguous_invocation_id():
    value = json.loads(request(query=""))
    raw = json.dumps(value).encode()
    with pytest.raises(ValueError):
        parse_request(raw)

    correlate = getattr(cli, "correlation_id_from_raw", None)
    assert callable(correlate)
    assert correlate(raw) == value["invocation_id"]
    ambiguous = (b'{"invocation_id":"' + value["invocation_id"].encode()
                 + b'","invocation_id":"' + value["invocation_id"].encode() + b'"}')
    assert correlate(ambiguous) is None


def test_snapshot_requires_only_dataset_manifest_and_coverage(tmp_path):
    path = tmp_path / "snapshot.json"
    path.write_text(json.dumps(snapshot()), encoding="utf-8")
    observed = read_snapshot(path)
    assert observed["database_generation"] == "rkb-v4-generation"
    assert observed["base_sequence"] == 66843
    assert observed["coverage"]["source_heads"] == 140
    assert "journal" not in json.dumps(observed).lower()


def test_read_snapshot_rejects_unknown_coverage(tmp_path):
    value = snapshot()
    value["coverage"] = {}
    path = tmp_path / "snapshot.json"
    path.write_text(json.dumps(value), encoding="utf-8")
    with pytest.raises(RuntimeError, match="snapshot_manifest_invalid"):
        read_snapshot(path)


class FakeCursor:
    def __init__(self):
        self.statements = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def execute(self, statement, params=None):
        self.statements.append(statement)

    async def fetchone(self):
        return ("rkb", "rkb_reader", "on", "170011", "0.8.4", "rkb-v4-generation", 66850)


class FakeTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class FakeConnection:
    def __init__(self):
        self.fake_cursor = FakeCursor()
        self.closed = False

    def transaction(self):
        return FakeTransaction()

    def cursor(self):
        return self.fake_cursor

    async def close(self):
        self.closed = True


@pytest.mark.asyncio
async def test_open_reader_accepts_read_only_snapshot_and_sequence(monkeypatch):
    connection = FakeConnection()
    observed = {}

    async def connect(**kwargs):
        observed.update(kwargs)
        return connection

    monkeypatch.setattr("scripts.production.rkb_pg_search_cli.AsyncConnection.connect", connect)
    result_connection, result_snapshot = await open_reader(
        socket_dir="/tmp/rkb-pg/socket",
        port=55439,
        snapshot=snapshot(),
    )
    assert result_connection is connection
    assert observed["dbname"] == "rkb"
    assert observed["user"] == "rkb_reader"
    assert observed["row_factory"] is not None
    assert "REPEATABLE READ READ ONLY" in connection.fake_cursor.statements[0]
    assert result_snapshot["applied_sequence"] == 66850
    assert result_snapshot["manifest_sha256"] == "a" * 64


@pytest.mark.asyncio
async def test_search_request_returns_actual_passage_and_source_ids():
    source_id = str(uuid4())
    passage_id = str(uuid4())
    request_data = parse_request(request())
    calls = {}

    async def fake_search(connection, query, **kwargs):
        calls.update(query=query, **kwargs)
        return SimpleNamespace(
            evidence=(SimpleNamespace(
                passage_id=passage_id,
                source_id=source_id,
                revision=2,
                locator="p. 14",
                body="A historically relevant passage.",
                bibliography="Book title, p. 14",
                source_provenance={"title": "Book title"},
            ),),
            incomplete=True,
            limitation="bounded_ann_recall_unverified",
        )

    result = await search_request(
        object(), lambda text: [0.0], request_data, snapshot(), search_impl=fake_search
    )
    assert calls["query"] == "Königsberg old town"
    assert calls["filters"].kinds == ("source",)
    assert result["status"] == "evidence_returned"
    assert result["evidence"][0]["passage_id"] == passage_id
    assert result["evidence"][0]["source_id"] == source_id
    assert result["snapshot"]["database_generation"] == "rkb-v4-generation"


@pytest.mark.asyncio
async def test_empty_snapshot_result_is_not_corpus_wide_not_found():
    request_data = parse_request(request())

    async def fake_search(connection, query, **kwargs):
        return SimpleNamespace(evidence=(), incomplete=True, limitation="bounded_ann_recall_unverified")

    result = await search_request(
        object(), lambda text: [0.0], request_data, snapshot(), search_impl=fake_search
    )
    assert result["status"] == "no_passages_in_snapshot"
    assert result["evidence"] == []
    assert "not_found" not in result["status"]
