"""Stage A: actual PG retrieval candidates against a versioned semantic gold manifest.

The SQL test proves exact retrieval provenance and read-only behaviour only.
It deliberately does not pretend that fused_search performs semantic triage.
"""
import json
import math
import os
from pathlib import Path

import pytest

from regional_knowledge.kaggle_protocol import QueryFilters
from regional_knowledge.kaggle_search import fused_search
from psycopg.pq import TransactionStatus
from test_kaggle_pg_driver import catalog_database, connect, database

ROOT = Path(__file__).resolve().parents[1]
GOLD_MANIFEST = ROOT / "tests/fixtures/rkb-pg-opencode-gold-v1.json"
pytestmark = pytest.mark.skipif(
    not (os.environ.get("RKB_KAGGLE_TEST_DSN")
         or os.environ.get("RKB_PG_DRIVER_FIXTURE_SOCKET")),
    reason="explicit guarded disposable PG17/pgvector fixture opt-in required",
)


def _query_vector(axes):
    values = [0.0] * 1024
    scale = 1.0 / math.sqrt(len(axes))
    for axis in axes:
        values[axis] = scale
    return values


def test_gold_manifest_is_versioned_and_semantically_separate():
    manifest = json.loads(GOLD_MANIFEST.read_text())
    assert manifest["manifest_version"] == "rkb-pg-opencode-gold-v1"
    assert manifest["data_class"] == "synthetic_test_fixture"
    assert len(manifest["sources"]) == 2
    assert len(manifest["passages"]) == 6
    assert {row["relation"] for row in manifest["passages"]} == {
        "direct", "contextual", "incidental", "unrelated", "contradictory"
    }
    assert {case["expected_outcome"] for case in manifest["cases"]} == {
        "grounded", "contextual_only", "ambiguous", "abstain"
    }
    assert len(manifest["cases"]) == 6


@pytest.mark.asyncio
async def test_actual_pg_search_returns_exact_gold_candidates_and_provenance(catalog_database):
    manifest = json.loads(GOLD_MANIFEST.read_text())
    database = catalog_database
    sources = {row["source_id"]: row for row in manifest["sources"]}
    passages = {row["passage_id"]: row for row in manifest["passages"]}
    source_ids = tuple(sources)
    assert len(sources) == 2 and len(passages) == 6

    async with database.transaction():
        # The production read fence deliberately rejects writes until a trusted
        # controller has initialized the singleton. Seed an explicit identity
        # only in this disposable Stage A test database.
        await database.execute(
            "INSERT INTO rkb_v4.writer_generations (generation) VALUES (%s)",
            ("stage-a-gold-writer",),
        )
        await database.execute(
            """INSERT INTO rkb_v4.recovery_state
               (singleton,database_generation,writer_generation,applied_seq,
                schema_revision,function_revision,executor_revision)
               VALUES (true,%s,%s,0,%s,%s,%s)""",
            (
                "stage-a-gold-database",
                "stage-a-gold-writer",
                "stage-a-gold-schema",
                "stage-a-gold-function",
                "stage-a-gold-executor",
            ),
        )
        for source in manifest["sources"]:
            await database.execute(
                """INSERT INTO rkb_v4.sources
                   (source_id,bibliography,accepted,withdrawn)
                   VALUES (%s,%s,true,false)""",
                (source["source_id"], source["bibliography"]),
            )
            await database.execute(
                "INSERT INTO rkb_v4.revisions (source_id,revision) VALUES (%s,1)",
                (source["source_id"],),
            )
            await database.execute(
                "INSERT INTO rkb_v4.active_revision (source_id,revision) VALUES (%s,1)",
                (source["source_id"],),
            )
        for passage in manifest["passages"]:
            vector = [0.0] * 1024
            vector[passage["embedding_axis"]] = 1.0
            literal = "[" + ",".join(map(str, vector)) + "]"
            await database.execute(
                """INSERT INTO rkb_v4.passage_search
                   (passage_id,source_id,revision,ordinal,locator,body,language,config,embedding)
                   VALUES (%s,%s,%s,%s,%s,%s,'simple','pg_catalog.simple',%s::public.vector)""",
                (
                    passage["passage_id"],
                    passage["source_id"],
                    passage["revision"],
                    passage["ordinal"],
                    passage["locator"],
                    passage["body"],
                    literal,
                ),
            )

    connection = await connect()
    expected_database = (
        "rkb_graph_test" if os.environ.get("RKB_KAGGLE_TEST_DSN") else "rkb_fixture"
    )
    try:
        for case in manifest["cases"]:
            query_axes = tuple(case["query_vector_axes"])
            read_only_observations = []

            async def encode(query):
                assert query == case["query"]
                return _query_vector(query_axes)

            async def snapshot_guard(cursor, execute):
                await execute(
                    "SELECT current_setting('transaction_read_only'), current_database()"
                )
                read_only_observations.append(await cursor.fetchone())

            expected_ids = set(case["expected_passage_ids"])
            assert len(expected_ids) == len(case["expected_passage_ids"])
            assert case["expected_outcome"] in {
                "grounded", "contextual_only", "ambiguous", "abstain"
            }
            assert [
                passages[passage_id]["relation"]
                for passage_id in case["expected_passage_ids"]
            ] == case["expected_relations"]

            result = await fused_search(
                connection,
                case["query"],
                encode=encode,
                top_k=len(expected_ids),
                candidate_budget=20,
                timeout_seconds=2,
                filters=QueryFilters(kinds=("source",), source_ids=source_ids),
                snapshot_guard=snapshot_guard,
            )

            actual_ids = {row.passage_id for row in result.evidence}
            assert actual_ids == expected_ids, case["case_id"]
            assert len(result.evidence) == len(expected_ids)
            assert read_only_observations == [("on", expected_database)]
            assert connection.info.transaction_status == TransactionStatus.IDLE
            assert result.incomplete is True
            assert result.limitation == "bounded_candidate_fusion_unverified"

            for evidence in result.evidence:
                expected = passages[evidence.passage_id]
                assert evidence.source_id == expected["source_id"]
                assert evidence.revision == expected["revision"]
                assert evidence.locator == expected["locator"]
                assert evidence.body == expected["body"]
                assert evidence.bibliography == sources[expected["source_id"]]["bibliography"]

            print(json.dumps({
                "check": "stage_a_pg_gold_retrieval",
                "manifest": manifest["manifest_version"],
                "case_id": case["case_id"],
                "expected_passage_ids": sorted(expected_ids),
                "actual_passage_ids": sorted(actual_ids),
                "expected_outcome_for_later_opencode": case["expected_outcome"],
                "read_only": True,
                "transaction_idle": True,
                "result_incomplete": result.incomplete,
                "limitation": result.limitation,
            }, sort_keys=True))
    finally:
        await connection.close()
