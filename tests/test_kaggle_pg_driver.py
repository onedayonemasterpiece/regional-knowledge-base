"""Real psycopg async tests; explicit fixed disposable Unix socket or existing CI service only."""
import asyncio
import json
import os
from pathlib import Path
import subprocess

import psycopg
from psycopg.conninfo import conninfo_to_dict
from psycopg.pq import TransactionStatus
from psycopg.rows import tuple_row
import pytest
import pytest_asyncio

from regional_knowledge.kaggle_search import fused_search
from regional_knowledge.kaggle_protocol import QueryFilters
from regional_knowledge.kaggle_apply import Revisions
from pg_schema_metadata import initialize_fixture_database

ROOT = Path(__file__).resolve().parents[1]
CONTAINER = "rkb-v4-fixture-20261020"
ARTIFACT_ROOT = Path('/home/dev/artifacts/regional-knowledge-base')
SOCKET = Path(os.environ.get('RKB_PG_DRIVER_FIXTURE_SOCKET', '/nonexistent'))
pytestmark = pytest.mark.skipif(
    not os.environ.get("RKB_PG_DRIVER_FIXTURE_SOCKET")
    and not os.environ.get("RKB_KAGGLE_TEST_DSN"),
    reason="explicit exact disposable socket opt-in required")
VECTOR = [1.] + [0.] * 1023
BODY = "semantic harbour " + "x" * 5000
BIBLIOGRAPHY = "fixture book " + "b" * 5000


_SOCKET_FD = None
_CI_PARAMS = None


async def connect():
    if _CI_PARAMS is not None:
        return await psycopg.AsyncConnection.connect(
            **_CI_PARAMS, connect_timeout=2, sslmode="disable", row_factory=tuple_row,
            application_name="rkb_disposable_driver_fixture")
    assert _SOCKET_FD is not None
    assert Path(os.readlink(f"/proc/self/fd/{_SOCKET_FD}")).resolve() == SOCKET
    return await psycopg.AsyncConnection.connect(
        host=f"/proc/self/fd/{_SOCKET_FD}", port=5432, dbname="rkb_fixture", user="postgres",
        password="", connect_timeout=2, sslmode="disable", row_factory=tuple_row,
        application_name="rkb_disposable_driver_fixture")


@pytest_asyncio.fixture
async def database():
    global _SOCKET_FD, _CI_PARAMS
    ci_dsn = os.environ.get("RKB_KAGGLE_TEST_DSN")
    if ci_dsn:
        assert os.environ.get("GITHUB_ACTIONS") == "true"
        assert os.environ.get("GITHUB_REPOSITORY") == "onedayonemasterpiece/regional-knowledge-base"
        expected = {"host": "127.0.0.1", "port": "54329", "dbname": "rkb_graph_test",
                    "user": "postgres", "password": "graph_fixture_only"}
        assert conninfo_to_dict(ci_dsn) == expected
        _CI_PARAMS = expected
        expected_database = "rkb_graph_test"
    else:
        assert SOCKET.is_absolute() and SOCKET.resolve().is_relative_to(ARTIFACT_ROOT)
        assert SOCKET.name == 'socket' and SOCKET.parent.name == 'pg'
        metadata_path = SOCKET.parent.parent / '.artifact.json'
        assert metadata_path.stat().st_size < 16384
        metadata = json.loads(metadata_path.read_text())
        assert metadata['project'] == 'regional-knowledge-base'
        assert metadata['relative_path'] == str(SOCKET.parent.parent.relative_to(Path('/home/dev/artifacts')))
        inspected = subprocess.run(["docker", "inspect", CONTAINER], check=True,
                                   capture_output=True, text=True, timeout=3)
        info = json.loads(inspected.stdout)[0]
        assert info["Config"]["Labels"]["rkb.data_class"] == "test_fixture"
        assert info["HostConfig"]["NetworkMode"] == "none"
        assert info["State"]["Running"]
        assert any(m["Source"] == str(SOCKET) for m in info["Mounts"])
        _SOCKET_FD = os.open(SOCKET, os.O_RDONLY | os.O_DIRECTORY)
        expected_database = "rkb_fixture"
    try:
        admin = await connect()
    except BaseException:
        if _SOCKET_FD is not None:
            os.close(_SOCKET_FD)
            _SOCKET_FD = None
        _CI_PARAMS = None
        raise
    created = False
    try:
        async with admin.transaction():
            row = await (await admin.execute("SELECT current_database(), current_user")).fetchone()
            assert row == (expected_database, "postgres")
            assert (await (await admin.execute("SHOW server_version_num")).fetchone())[0].startswith("17")
            await admin.execute("SET LOCAL statement_timeout = '3s'")
            await admin.execute("SET LOCAL maintenance_work_mem = '8MB'")
            await admin.execute("CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public")
            version = await (await admin.execute(
                "SELECT extversion FROM pg_extension WHERE extname='vector'")).fetchone()
            assert version == ("0.8.2",)
            assert (await (await admin.execute(
                "SELECT to_regnamespace('rkb_v4')")).fetchone()) == (None,)
            await admin.execute((ROOT / "sql/kaggle/001_search.sql").read_text(), prepare=False)
            await admin.execute("INSERT INTO rkb_v4.sources VALUES (%s,%s,true,false)",
                                ("00000000-0000-0000-0000-000000000001", BIBLIOGRAPHY))
            await admin.execute("INSERT INTO rkb_v4.revisions VALUES (%s,1)",
                                ("00000000-0000-0000-0000-000000000001",))
            await admin.execute("INSERT INTO rkb_v4.active_revision VALUES (%s,1)",
                                ("00000000-0000-0000-0000-000000000001",))
            await admin.execute("""INSERT INTO rkb_v4.passage_search
                (passage_id,source_id,revision,ordinal,locator,body,language,config,embedding)
                VALUES (%s,%s,1,0,'page 1',%s,'simple','pg_catalog.simple',%s::vector)""",
                                ("10000000-0000-0000-0000-000000000001",
                                 "00000000-0000-0000-0000-000000000001", BODY,
                                 "[" + ",".join(map(str, VECTOR)) + "]"))
        created = True
        yield admin
    finally:
        await admin.rollback()
        if created:
            async with admin.transaction():
                await admin.execute("SET LOCAL lock_timeout='1s'")
                await admin.execute("DROP SCHEMA rkb_v4 CASCADE")
        await admin.close()
        if _SOCKET_FD is not None:
            os.close(_SOCKET_FD)
            _SOCKET_FD = None
        _CI_PARAMS = None


@pytest_asyncio.fixture
async def catalog_database(database):
    # Source search hydrates the canonical catalog introduced by SQL009.
    # Keep the SQL001 base fixture for historical migration/replay tests.
    async with database.transaction():
        for path in sorted((ROOT / "sql/kaggle").glob("00[2-9]_*.sql")):
            await database.execute(path.read_text(), prepare=False)
        # Old SQL009-only fixture: the live catalog-correction table arrives in SQL034.
        await database.execute('CREATE TABLE rkb_v4.source_catalog_corrections '
                               '(source_id uuid, accepted_sequence bigint, metadata jsonb)')
    return database


async def settings(connection):
    assert connection.info.transaction_status == TransactionStatus.IDLE
    async with connection.transaction():
        # Load pgvector in this backend before reading its custom GUC defaults.
        await connection.execute("SELECT vector_dims(array_fill(1.,ARRAY[1024])::vector)")
        result = await (await connection.execute("""SELECT current_setting('statement_timeout'),
            current_setting('hnsw.iterative_scan'), current_setting('hnsw.max_scan_tuples'),
            current_setting('hnsw.ef_search')""")).fetchone()
    assert connection.info.transaction_status == TransactionStatus.IDLE
    return result


async def encode_stub(query):
    return VECTOR


@pytest.mark.asyncio
async def test_actual_fused_search_full_fields_and_pool_settings(catalog_database):
    connection = await connect()
    try:
        baseline = await settings(connection)
        result = await fused_search(connection, "no lexical matches", encode=encode_stub)
        assert len(result.evidence) == 1
        assert result.evidence[0].body == BODY
        assert result.evidence[0].bibliography == BIBLIOGRAPHY
        assert result.incomplete
        assert await settings(connection) == baseline
        # A lexical matching request uses the same real connection after commit.
        result = await fused_search(connection, "harbour", encode=encode_stub)
        assert result.evidence[0].locator == "page 1"
        assert await settings(connection) == baseline
        print(json.dumps({"check": "actual_fused_driver", "psycopg": psycopg.__version__,
                          "body_chars": len(result.evidence[0].body),
                          "bibliography_chars": len(result.evidence[0].bibliography),
                          "transaction_idle": True, "settings_restored": True}))
    finally:
        await connection.close()


async def wait_for_lock_wait(observer, pid):
    for _ in range(100):
        async with observer.transaction():
            row = await (await observer.execute(
                "SELECT wait_event_type FROM pg_stat_activity WHERE pid=%s", (pid,))).fetchone()
        if row == ("Lock",):
            return
        await asyncio.sleep(.005)
    raise AssertionError("search never reached the actual PostgreSQL lock wait")


@pytest.mark.asyncio
@pytest.mark.parametrize("caller_cancel", [False, True])
async def test_actual_locked_query_cancel_cleanup_and_connection_reuse(catalog_database, caller_cancel):
    database = catalog_database
    connection = await connect()
    blocker = await connect()
    task = None
    try:
        baseline = await settings(connection)
        await blocker.execute("LOCK TABLE rkb_v4.passage_search IN ACCESS EXCLUSIVE MODE")
        task = asyncio.create_task(fused_search(
            connection, "harbour", encode=encode_stub,
            timeout_seconds=1 if caller_cancel else .25))
        await wait_for_lock_wait(database, connection.info.backend_pid)
        if caller_cancel:
            task.cancel()
        with pytest.raises(asyncio.CancelledError if caller_cancel else TimeoutError):
            await task
        # Rollback has completed on return while the independent blocker remains.
        assert connection.info.transaction_status == TransactionStatus.IDLE
        assert await settings(connection) == baseline
        async with connection.transaction():
            assert (await (await connection.execute("SELECT 42")).fetchone()) == (42,)
        await blocker.rollback()
        result = await fused_search(connection, "harbour", encode=encode_stub)
        assert result.evidence[0].body == BODY
        assert await settings(connection) == baseline
        print(json.dumps({"check": "actual_pg_lock_cancellation",
                          "mode": "caller_cancel" if caller_cancel else "deadline",
                          "lock_wait_observed": True, "transaction_idle": True,
                          "settings_restored": True, "subsequent_search_succeeded": True}))
    finally:
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await blocker.rollback()
        await blocker.close()
        await connection.close()


@pytest_asyncio.fixture
async def pg_opencode_gold_database(database):
    """Reuse the guarded PG fixture; seed before read-fence migrations, then initialize."""
    manifest = json.loads(
        (ROOT / "tests" / "rkb_pg_opencode_gold_v1.json").read_text(encoding="utf-8")
    )

    # database has only immutable SQL001 plus its one base fixture row at this point.
    # Seed synthetic rows before installing the read-fence writer guard.
    async with database.transaction():
        async with database.cursor() as cursor:
            await cursor.executemany(
                "INSERT INTO rkb_v4.sources VALUES (%s,%s,true,false)",
                [(row["source_id"], row["bibliography"]) for row in manifest["sources"]],
            )
            await cursor.executemany(
                "INSERT INTO rkb_v4.revisions VALUES (%s,1)",
                [(row["source_id"],) for row in manifest["sources"]],
            )
            await cursor.executemany(
                "INSERT INTO rkb_v4.active_revision VALUES (%s,1)",
                [(row["source_id"],) for row in manifest["sources"]],
            )
            seeded = []
            for row in manifest["passages"]:
                vector = [0.0] * 1024
                vector[row["embedding_axis"]] = 1.0
                seeded.append((
                    row["passage_id"], row["source_id"], row["ordinal"],
                    row["locator"], row["body"],
                    "[" + ",".join(map(str, vector)) + "]",
                ))
            await cursor.executemany(
                """INSERT INTO rkb_v4.passage_search
                   (passage_id,source_id,revision,ordinal,locator,body,language,config,embedding)
                   VALUES (%s,%s,1,%s,%s,%s,'simple','pg_catalog.simple',%s::vector)""",
                seeded,
            )

    async with database.transaction():
        await database.execute((ROOT / "sql/kaggle/002_recovery.sql").read_text(), prepare=False)
    await initialize_fixture_database(
        database,
        database_generation="query-fixture",
        writer_generation="writer-1",
        revisions=Revisions("s1", "f1", "e1"),
        applied_seq=5,
    )
    async with database.transaction():
        for path in sorted((ROOT / "sql/kaggle").glob("00[3-9]_*.sql")):
            await database.execute(path.read_text(), prepare=False)
        await database.execute(
            "CREATE TABLE rkb_v4.source_catalog_corrections "
            "(source_id uuid, accepted_sequence bigint, metadata jsonb)"
        )
    async with database.transaction():
        epoch = (await (await database.execute(
            "SELECT visibility_epoch FROM rkb_v4.read_frontier"
        )).fetchone())[0]
        await database.execute(
            "SELECT rkb_v4.publish_read_frontier('query-fixture','writer-1',%s,5,true,true)",
            (epoch,),
        )
    yield database


@pytest.mark.asyncio
async def test_actual_fused_search_matches_rkb_pg_opencode_gold_fixture(pg_opencode_gold_database):
    """Run the versioned synthetic evidence-relation gold set through real PG17 SQL.

    The manifest is a future OpenCode adjudication oracle, not a claim that the
    SQL retrieval layer itself classifies relevance or that bounded ANN proves
    corpus-wide absence. This test uses one-hot synthetic vectors, not BGE.
    """
    manifest = json.loads(
        (ROOT / "tests" / "rkb_pg_opencode_gold_v1.json").read_text(encoding="utf-8")
    )
    assert manifest["schema_version"] == 1
    assert manifest["data_class"] == "synthetic_only"
    assert manifest["embedding"]["dimensions"] == 1024
    passages = {row["passage_id"]: row for row in manifest["passages"]}
    sources = {row["source_id"]: row for row in manifest["sources"]}
    assert len(passages) == len(manifest["passages"]) == 6
    assert len(sources) == len(manifest["sources"]) == 6

    observed_relations = {
        relation
        for case in manifest["queries"]
        for relation in case["relations"].values()
    }
    assert {
        "direct",
        "contextual_only",
        "incidental_overlap",
        "unrelated",
        "ambiguous_conflict_a",
        "ambiguous_conflict_b",
    } <= observed_relations
    assert {
        "direct_supported",
        "contextual_only_abstain",
        "ambiguous_conflict",
        "no_support_abstain",
    } <= {case["expected_disposition"] for case in manifest["queries"]}

    connection = await connect()
    try:
        for case in manifest["queries"]:
            expected_ids = set(case["expected_passage_ids"])
            assert expected_ids == set(case["relations"])
            assert expected_ids <= set(passages)
            assert set(case["source_ids"]) == {
                passages[passage_id]["source_id"] for passage_id in expected_ids
            }
            assert case["top_k"] == len(expected_ids)

            async def encode(query):
                assert query == case["query"]
                vector = [0.0] * 1024
                vector[case["embedding_axis"]] = 1.0
                return vector

            result = await fused_search(
                connection,
                case["query"],
                encode=encode,
                top_k=case["top_k"],
                candidate_budget=20,
                timeout_seconds=2.0,
                filters=QueryFilters(
                    kinds=("source",),
                    source_ids=tuple(case["source_ids"]),
                ),
            )
            actual = {
                row.passage_id: (row.source_id, row.locator, row.body)
                for row in result.evidence
            }
            expected = {
                passage_id: (
                    passages[passage_id]["source_id"],
                    passages[passage_id]["locator"],
                    passages[passage_id]["body"],
                )
                for passage_id in expected_ids
            }
            assert actual == expected, case["case_id"]
            assert result.incomplete is True
            assert result.limitation == "bounded_candidate_fusion_unverified"
            assert connection.info.transaction_status == TransactionStatus.IDLE

        async with pg_opencode_gold_database.transaction():
            source_count = await (await pg_opencode_gold_database.execute(
                "SELECT count(*) FROM rkb_v4.sources"
            )).fetchone()
            passage_count = await (await pg_opencode_gold_database.execute(
                "SELECT count(*) FROM rkb_v4.passage_search"
            )).fetchone()
        # One original SQL001 fixture row plus the six versioned synthetic gold rows.
        assert source_count == (7,)
        assert passage_count == (7,)
    finally:
        await connection.close()
