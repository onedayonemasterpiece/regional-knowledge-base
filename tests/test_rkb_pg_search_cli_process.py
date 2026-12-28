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


def _request(invocation_id: str, *, query: str = "Königsberg old town", source_ids=None) -> str:
    return json.dumps(
        {
            "query": query,
            "source_ids": source_ids,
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
            _request(first_id, query="торговля шерстью и сахарные рафинадные заводы Кёнигсберга", source_ids=[SOURCE_ID]),
            _request(malformed_id, query=" "),
            _request(second_id, query="торговля шерстью и сахарные рафинадные заводы Кёнигсберга", source_ids=[SOURCE_ID]),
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

SOURCE_ID = "3b415103-a921-4008-b5d6-b0d418b06588"
PASSAGE_ID = "c44b4edc-c544-5fe9-9d42-ad578af43485"
EXPECTED_QUERY = "торговля шерстью и сахарные рафинадные заводы Кёнигсберга"
EXPECTED_BODY = "Siebenter Abſchnitt. Handel und Gewerbe in Königsberg. Der Wollhandel in Königsberg hat in ſeinem Junitermin in den vier Jahren 1837 bis 1840 durchſchnittlich ſchon über 9000 Zentner jährlich zu Markte geſtellt und mindeſtens im jährlichen Durchſchnitt 540,000 Thaler in Umlauf geſetzt. Die Induſtrie der Zuckerraffinerien hat in gleicher Zeit einen grö-ßeren Abſatz an dieſer Colonialwaare für Königsbergs Land-handel erworben und demnach die Einfuhr von Rohzucker beträchtlich verſtärkt. –"
protocol.QueryFilters = QueryFilters
sys.modules[protocol.__name__] = protocol

search = types.ModuleType("regional_knowledge.kaggle_search")
async def fused_search(connection, query, **kwargs):
    assert query == EXPECTED_QUERY
    assert kwargs["filters"].source_ids == (SOURCE_ID,)
    assert kwargs["top_k"] == 3
    assert kwargs["candidate_budget"] == 100
    assert kwargs["timeout_seconds"] == 2.0
    evidence = types.SimpleNamespace(
        passage_id=PASSAGE_ID,
        source_id=SOURCE_ID,
        # Revision and source-provided raw locator were not retained in the real capture.
        revision=None,
        # Human-readable normalization from the saved printed-page metadata, not a raw CLI locator.
        locator="pp. 309, 317",
        body=EXPECTED_BODY,
        bibliography="",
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
    assert first["evidence"][0]["locator"] == "pp. 309, 317"
    assert first["evidence"][0]["title"] == "Die Haupt- und Residenz-Stadt Königsberg in Preußen"
    assert first["evidence"][0]["body"] == "Siebenter Abſchnitt. Handel und Gewerbe in Königsberg. Der Wollhandel in Königsberg hat in ſeinem Junitermin in den vier Jahren 1837 bis 1840 durchſchnittlich ſchon über 9000 Zentner jährlich zu Markte geſtellt und mindeſtens im jährlichen Durchſchnitt 540,000 Thaler in Umlauf geſetzt. Die Induſtrie der Zuckerraffinerien hat in gleicher Zeit einen grö-ßeren Abſatz an dieſer Colonialwaare für Königsbergs Land-handel erworben und demnach die Einfuhr von Rohzucker beträchtlich verſtärkt. –"
    assert first["evidence"][0]["revision"] is None
    assert first["evidence"][0]["bibliography"] == ""

    assert malformed["status"] == "unavailable"
    assert malformed["invocation_id"] == malformed_id
    assert malformed["reason"] == "query_out_of_bounds"

    assert second["status"] == "evidence_returned"
    assert second["invocation_id"] == second_id
    assert second["evidence"][0]["source_id"] == SOURCE_ID
    assert second["evidence"][0]["passage_id"] == PASSAGE_ID
    assert second["evidence"][0]["body"] == "Siebenter Abſchnitt. Handel und Gewerbe in Königsberg. Der Wollhandel in Königsberg hat in ſeinem Junitermin in den vier Jahren 1837 bis 1840 durchſchnittlich ſchon über 9000 Zentner jährlich zu Markte geſtellt und mindeſtens im jährlichen Durchſchnitt 540,000 Thaler in Umlauf geſetzt. Die Induſtrie der Zuckerraffinerien hat in gleicher Zeit einen grö-ßeren Abſatz an dieſer Colonialwaare für Königsbergs Land-handel erworben und demnach die Einfuhr von Rohzucker beträchtlich verſtärkt. –"
