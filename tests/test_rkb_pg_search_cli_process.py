import json
import os
import subprocess
import sys
import uuid
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
CLI = ROOT / "scripts" / "production" / "rkb_pg_search_cli.py"

SOURCE_ID = "3b415103-a921-4008-b5d6-b0d418b06588"
PASSAGE_ID = "c44b4edc-c544-5fe9-9d42-ad578af43485"


def _request(invocation_id: str, *, query: str = "Königsberg old town") -> str:
    return json.dumps(
        {
            "query": query,
            "source_ids": None,
            "invocation_id": invocation_id,
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )


def test_cli_persistent_child_process_handles_error_and_next_request(tmp_path):
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text(
        json.dumps(
            {
                "dataset_slug": "zigomaro/rkb-pg-checkpoints",
                "manifest_sha256": "a" * 64,
            }
        ),
        encoding="utf-8",
    )

    first_id = str(uuid.uuid4())
    malformed_id = str(uuid.uuid4())
    second_id = str(uuid.uuid4())
    input_jsonl = "\n".join(
        [
            _request(first_id),
            _request(malformed_id, query=" "),
            _request(second_id, query="Königsberg wool trade"),
            "",
        ]
    )

    bootstrap = r"""
import runpy
import sys
import types
from pathlib import Path

root = Path(sys.argv[1])
cli_path = Path(sys.argv[2])

class AsyncContext:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

class FakeCursor:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def execute(self, statement, params=None):
        return None

    async def fetchone(self):
        return ("rkb", "rkb_reader", "on", "170011", True)

class FakeConnection:
    def transaction(self):
        return AsyncContext()

    def cursor(self):
        return FakeCursor()

    async def close(self):
        return None

connection = FakeConnection()

class FakeAsyncConnection:
    @staticmethod
    async def connect(**kwargs):
        return connection

psycopg = types.ModuleType("psycopg")
psycopg.__path__ = []
psycopg.AsyncConnection = FakeAsyncConnection
rows = types.ModuleType("psycopg.rows")
rows.tuple_row = object()
psycopg.rows = rows
sys.modules["psycopg"] = psycopg
sys.modules["psycopg.rows"] = rows

package = types.ModuleType("regional_knowledge")
package.__path__ = [str(root / "src" / "regional_knowledge")]
sys.modules["regional_knowledge"] = package

protocol = types.ModuleType("regional_knowledge.kaggle_protocol")
class QueryFilters:
    def __init__(self, *, kinds, source_ids):
        self.kinds = kinds
        self.source_ids = source_ids
protocol.QueryFilters = QueryFilters
sys.modules[protocol.__name__] = protocol

search = types.ModuleType("regional_knowledge.kaggle_search")
async def fused_search(connection, query, **kwargs):
    evidence = types.SimpleNamespace(
        passage_id="c44b4edc-c544-5fe9-9d42-ad578af43485",
        source_id="3b415103-a921-4008-b5d6-b0d418b06588",
        revision=1,
        locator="p. 309",
        body="Fixture passage about historical wool trade in Königsberg.",
        bibliography="Karl Faber, Die Haupt- und Residenz-Stadt Königsberg in Preußen (1840)",
        source_provenance={"title": "Die Haupt- und Residenz-Stadt Königsberg in Preußen"},
    )
    return types.SimpleNamespace(
        evidence=(evidence,),
        incomplete=False,
        limitation=None,
    )
search.fused_search = fused_search
sys.modules[search.__name__] = search

encoder = types.ModuleType("bge_kaggle_worker")
encoder.load_encoder = lambda: (lambda text: [0.1, 0.2])
sys.modules[encoder.__name__] = encoder

sys.argv = [str(cli_path)]
runpy.run_path(str(cli_path), run_name="__main__")
"""

    env = {
        **os.environ,
        "RKB_PG_SNAPSHOT_INFO": str(snapshot),
        "RKB_PG_SOCKET_DIR": str(tmp_path / "unused-postgres-socket"),
        "RKB_PG_PORT": "5432",
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    completed = subprocess.run(
        [sys.executable, "-c", bootstrap, str(ROOT), str(CLI)],
        input=input_jsonl,
        text=True,
        capture_output=True,
        cwd=ROOT,
        env=env,
        timeout=15,
        check=False,
    )

    assert completed.returncode == 0, completed.stderr
    frames = [json.loads(line) for line in completed.stdout.splitlines()]
    assert len(frames) == 4

    assert frames[0]["type"] == "ready"
    assert frames[0]["snapshot"]["dataset_slug"] == "zigomaro/rkb-pg-checkpoints"

    first, malformed, second = frames[1:]
    assert first["status"] == "evidence_returned"
    assert first["invocation_id"] == first_id
    assert first["evidence"][0]["source_id"] == SOURCE_ID
    assert first["evidence"][0]["passage_id"] == PASSAGE_ID
    assert first["evidence"][0]["locator"] == "p. 309"

    assert malformed["status"] == "unavailable"
    assert malformed["invocation_id"] == malformed_id
    assert malformed["reason"] == "query_out_of_bounds"

    assert second["status"] == "evidence_returned"
    assert second["invocation_id"] == second_id
    assert second["evidence"][0]["source_id"] == SOURCE_ID
    assert second["evidence"][0]["passage_id"] == PASSAGE_ID
