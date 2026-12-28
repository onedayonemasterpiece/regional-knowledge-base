import json
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest


ROOT = Path(__file__).resolve().parents[1]
CLI_PATH = ROOT / "scripts" / "production" / "rkb_pg_search_cli.py"
CLI_SPEC = spec_from_file_location("rkb_pg_search_cli", CLI_PATH)
if CLI_SPEC is None or CLI_SPEC.loader is None:
    raise ImportError(f"Cannot load RKB CLI from {CLI_PATH}")
cli = module_from_spec(CLI_SPEC)
CLI_SPEC.loader.exec_module(cli)

open_reader = cli.open_reader
parse_request = cli.parse_request
read_snapshot = cli.read_snapshot
search_request = cli.search_request


def request(**changes):
    value = {
        "query": "Königsberg old town",
        "source_ids": None,
        "invocation_id": str(uuid4()),
    }
    value.update(changes)
    return json.dumps(value, ensure_ascii=False).encode()


def snapshot():
    return {
        "dataset_slug": "zigomaro/rkb-pg-checkpoints",
        "manifest_sha256": "a" * 64,
    }


def test_parse_request_accepts_bounded_context_and_source_filter():
    source_id = str(uuid4())
    value = parse_request(request(source_ids=[source_id]))
    assert value["query"] == "Königsberg old town"
    assert value["source_ids"] == [source_id]
    assert "opencode_session_id" not in value
    assert "opencode_tool_call_id" not in value
    assert value["invocation_id"]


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


def test_snapshot_requires_only_dataset_identity_and_manifest_digest(tmp_path):
    path = tmp_path / "snapshot.json"
    path.write_text(json.dumps(snapshot()), encoding="utf-8")
    observed = read_snapshot(path)
    assert observed == snapshot()
    assert "dataset_version" not in observed
    assert "database_generation" not in observed
    assert "base_sequence" not in observed


def test_read_snapshot_does_not_require_version_generation_or_sequence(tmp_path):
    value = snapshot()
    path = tmp_path / "snapshot.json"
    path.write_text(json.dumps(value), encoding="utf-8")

    observed = read_snapshot(path)

    assert observed["dataset_slug"] == "zigomaro/rkb-pg-checkpoints"
    assert observed["manifest_sha256"] == "a" * 64


def test_read_snapshot_rejects_invalid_manifest_digest(tmp_path):
    value = snapshot()
    value["manifest_sha256"] = "not-a-sha"
    path = tmp_path / "snapshot.json"
    path.write_text(json.dumps(value), encoding="utf-8")
    with pytest.raises(RuntimeError, match="snapshot_manifest_invalid"):
        read_snapshot(path)


class FakeCursor:
    def __init__(self, row):
        self.row = row
        self.statements = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def execute(self, statement, params=None):
        self.statements.append(statement)

    async def fetchone(self):
        return self.row


class FakeTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class FakeConnection:
    def __init__(self, row):
        self.fake_cursor = FakeCursor(row)
        self.closed = False

    def transaction(self):
        return FakeTransaction()

    def cursor(self):
        return self.fake_cursor

    async def close(self):
        self.closed = True


@pytest.mark.asyncio
async def test_open_reader_accepts_read_only_dataset_database(monkeypatch):
    connection = FakeConnection(("rkb", "rkb_reader", "on", "170011", True))
    observed = {}

    async def connect(**kwargs):
        observed.update(kwargs)
        return connection

    monkeypatch.setattr(cli.AsyncConnection, "connect", connect)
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
    assert "recovery_state" not in " ".join(connection.fake_cursor.statements)
    assert result_snapshot["postgres_version"] == "170011"
    assert result_snapshot["pgvector_available"] is True
    assert result_snapshot["manifest_sha256"] == "a" * 64


@pytest.mark.asyncio
@pytest.mark.parametrize("row", [
    ("other", "rkb_reader", "on", "170011", True),
    ("rkb", "other", "on", "170011", True),
    ("rkb", "rkb_reader", "off", "170011", True),
    ("rkb", "rkb_reader", "on", "170011", False),
])
async def test_open_reader_rejects_non_rkb_or_non_read_only_database(monkeypatch, row):
    connection = FakeConnection(row)

    async def connect(**kwargs):
        return connection

    monkeypatch.setattr(cli.AsyncConnection, "connect", connect)
    with pytest.raises(RuntimeError, match="postgres_reader_unavailable"):
        await open_reader(
            socket_dir="/tmp/rkb-pg/socket",
            port=55439,
            snapshot=snapshot(),
        )
    assert connection.closed is True


@pytest.mark.asyncio
async def test_search_request_does_not_require_snapshot_generation_or_sequence_guard():
    request_data = parse_request(request())
    calls = {}

    async def fake_search(connection, query, **kwargs):
        calls.update(query=query, **kwargs)
        return SimpleNamespace(evidence=(), incomplete=False, limitation=None)

    result = await search_request(
        object(), lambda text: [0.0], request_data, snapshot(), search_impl=fake_search    )

    assert result["status"] == "no_passages_in_snapshot"
    assert result["evidence"] == []
    assert calls["query"] == "Königsberg old town"
    assert "snapshot_guard" not in calls
    assert "database_generation" not in result["snapshot"]
    assert "base_sequence" not in result["snapshot"]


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
    assert "snapshot_guard" not in calls
    assert result["status"] == "evidence_returned"
    assert result["evidence"][0]["passage_id"] == passage_id
    assert result["evidence"][0]["source_id"] == source_id
    assert result["evidence"][0]["locator"] == "p. 14"
    assert result["evidence"][0]["body"] == "A historically relevant passage."
    assert result["snapshot"]["dataset_slug"] == "zigomaro/rkb-pg-checkpoints"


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