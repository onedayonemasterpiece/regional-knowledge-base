"""The actual packet path overlaps compute, keeps SQL serial and reuses PG vectors."""
import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from regional_knowledge import kaggle_source_batch as batch
from regional_knowledge.kaggle_source_vector_channel import REMOTE_ENCODERS
from regional_knowledge.kaggle_source_materializer import materializer_fingerprint
from regional_knowledge.source_stage import canonical


@pytest.mark.asyncio
@pytest.mark.parametrize('previous', [False, '72a3dbabc54882ab171c73ee7ff884b6f23d66546885bf2534b62f3e763d6b84', '58348699a2843c1d1a5083e4979841f17705c732bf783d0b23527ea7e5676b08'])
async def test_packet_uses_two_encoders_outside_pg_and_installs_each_input_once(monkeypatch, previous):
    from regional_knowledge import kaggle_source_batch_legacy as legacy
    fingerprint = previous if previous else materializer_fingerprint()
    assert fingerprint
    monkeypatch.setattr(legacy, 'validate_command', lambda _: dict(batch_index=1, component='text', materializer_sha256=fingerprint))
    knowledge = {'passages': [{'passage_id': k, 'body': 'Fictional ' + k}
        for k in ('a', 'b', 'cached')], 'semantic': {'stories': []}}
    vector = [1., *([0.] * 1023)]
    monkeypatch.setattr(batch, 'validate_command', lambda _: dict(batch_index=1, component='text',
        materializer_sha256=fingerprint))
    open_connections = 0
    installed = []
    class Connection:
        @asynccontextmanager
        async def transaction(self):yield
        async def execute(self, sql, args=None):
            value = None
            if 'SELECT knowledge' in sql:value = (knowledge,)
            if 'SELECT embedding' in sql and args[1] == 'cached':value = (vector,)
            if 'install_source_batch_vector_v1' in sql:
                installed.append(args[3]); value = (args[4],)
            async def fetchone():return value
            return SimpleNamespace(fetchone=fetchone)
    @asynccontextmanager
    async def acquire():
        nonlocal open_connections
        open_connections += 1
        assert open_connections == 1
        try:yield Connection()
        finally:open_connections -= 1
    reached = set(); both = asyncio.Event(); computed = []
    async def encode(slot, text):
        assert open_connections == 0
        reached.add(slot);computed.append(text)
        if len(reached) == 2:both.set()
        if not previous:await asyncio.wait_for(both.wait(), .5)
        return vector
    token = REMOTE_ENCODERS.set((lambda text: encode('helper', text),))
    try:
        if previous:
            from regional_knowledge.kaggle_source_materializer import SourceMaterializationRejected
            with pytest.raises(SourceMaterializationRejected,match='accepted_native_materializer_unavailable'):
                await batch.materialize_packet(
                    SimpleNamespace(_current=lambda: None, encode=lambda text: encode('master', text)),
                    SimpleNamespace(ids={'source_id': 'fictional'}, operation_key='op', sequence=1,
                        encode=lambda: b'command'), acquire=acquire,
                    database=SimpleNamespace(database_generation='db', writer_generation='w'))
            assert computed == []
            assert installed == []
            assert reached == set()
            return
        await batch.materialize_packet(
            SimpleNamespace(_current=lambda: None, encode=lambda text: encode('master', text)),
            SimpleNamespace(ids={'source_id': 'fictional'}, operation_key='op', sequence=1,
                encode=lambda: b'command'), acquire=acquire,
            database=SimpleNamespace(database_generation='db', writer_generation='w'))
    finally:REMOTE_ENCODERS.reset(token)
    assert sorted(computed) == ['Fictional a', 'Fictional b']
    assert installed == ['a', 'b', 'cached']
    assert reached == {'master', 'helper'}


def test_previous_packet_contract_is_not_an_alias_for_changed_lowering(monkeypatch):
    from pathlib import Path
    from regional_knowledge.kaggle_source_batch_legacy import previous_packet_fingerprints
    assert materializer_fingerprint() not in previous_packet_fingerprints()
    original = Path.read_bytes
    def changed(path):
        return b'different semantic lowering' if path.name == 'source_stage.py' else original(path)
    monkeypatch.setattr(Path, 'read_bytes', changed)
    assert not previous_packet_fingerprints()


def test_legacy_evidence_binding_retains_old_chunk_key_semantics():
    from uuid import UUID,uuid5
    from regional_knowledge.kaggle_source_batch_legacy import LegacyChunkKeyCompiler
    from regional_knowledge.kaggle_source_materializer import NativeSourceCompiler
    source='00000000-0000-0000-0000-000000000001'
    old=SimpleNamespace(chunk_key='key',chunk_id=uuid5(UUID(source),'unrelated'))
    persisted=SimpleNamespace(chunk_key='changed',chunk_id=uuid5(UUID(source),'chunk:1:key'))
    chunks=[old,persisted]
    assert LegacyChunkKeyCompiler.match_chunk_key(chunks,'key',source)==[old]
    assert NativeSourceCompiler.match_chunk_key(chunks,'key',source)==chunks


@pytest.mark.parametrize('changed_name', [
    'source_graph_native_legacy.py', 'source_batch.py', 'kaggle_source_batch.py', 'story_contracts.py', 'contracts.py',
])
def test_historical_graph_packet_pin_requires_exact_pinned_dependencies(monkeypatch, changed_name):
    from pathlib import Path
    from regional_knowledge.kaggle_source_batch_legacy import (
        HISTORICAL_GRAPH_PACKET_PIN, historical_graph_packet_fingerprints,
    )
    assert historical_graph_packet_fingerprints() == frozenset({HISTORICAL_GRAPH_PACKET_PIN})
    original = Path.read_bytes
    def changed(path):
        if path.name == changed_name:
            return b'unreviewed replacement'
        return original(path)
    monkeypatch.setattr(Path, 'read_bytes', changed)
    assert not historical_graph_packet_fingerprints()


@pytest.mark.asyncio
async def test_historical_graph_packet_keeps_main_parallel_path_and_uses_v1_resolver(monkeypatch):
    from regional_knowledge import kaggle_source_batch_legacy as legacy
    from regional_knowledge import kaggle_source_materializer as materializer
    from regional_knowledge.kaggle_source_batch_legacy import HISTORICAL_GRAPH_PACKET_PIN
    from regional_knowledge.source_stage import digest

    pin = HISTORICAL_GRAPH_PACKET_PIN
    stage_raw = b"exact accepted stage packet"
    knowledge = {
        "passages": [{"passage_id": "cached", "body": "Fictional cached passage"}],
        "semantic": {"stories": []},
    }
    media = {"illustrations": []}
    vector = [1.0, *([0.0] * 1023)]
    installed = []
    compiled = []
    parallel_calls = []
    open_connections = 0

    monkeypatch.setattr(batch, "validate_command", lambda _: {
        "materializer_sha256": pin,
        "batch_index": 1,
        "component": "semantic",
        "ingestion_id": "synthetic-ingestion",
        "batch_count": 2,
        "last_batch_sha256": digest(stage_raw),
    })
    monkeypatch.setattr(legacy, "previous_packet_fingerprints", lambda: frozenset())
    monkeypatch.setattr(legacy, "historical_graph_packet_fingerprints", lambda: frozenset({pin}))
    monkeypatch.setattr(materializer, "materializer_fingerprint", lambda: "f" * 64)

    async def load_stage(*args, **kwargs):
        return stage_raw

    async def load_context(*args, **kwargs):
        return {"source": "synthetic"}

    monkeypatch.setattr(batch, "load_stage_batch", load_stage)
    monkeypatch.setattr(batch, "load_current", load_context)

    class HistoricalCompiler:
        def __init__(self, *, count, current):
            compiled.append({"count": count, "current": current})

        async def compile_current(self, raw, view, *, source_id, person_id, text_only):
            assert raw == stage_raw
            assert view == {"source": "synthetic"}
            assert source_id == "synthetic-source"
            assert person_id == "synthetic-person"
            assert text_only is False
            return knowledge, media

    monkeypatch.setattr(legacy, "HistoricalGraphCompiler", HistoricalCompiler)

    async def unexpected_legacy_fallback(*args, **kwargs):
        raise AssertionError("a7 historical packet must retain the original main parallel batch path")

    monkeypatch.setattr(legacy, "materialize_packet", unexpected_legacy_fallback)

    worker = SimpleNamespace(
        _current=lambda: None,
        count=lambda text: asyncio.sleep(0, result=3),
        current=lambda: True,
        encode=lambda text: asyncio.sleep(0, result=vector),
    )
    command = SimpleNamespace(
        ids={"source_id": "synthetic-source"},
        operation_key="synthetic-operation",
        sequence=75808,
        person_id="synthetic-person",
        encode=lambda: b"exact accepted command",
    )
    database = SimpleNamespace(database_generation="db-generation", writer_generation="writer-generation")

    class Connection:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def execute(self, sql, args=None):
            value = None
            if "prepare_source_batch_v1" in sql:
                value = (digest(args[1]),)
            elif "SELECT embedding" in sql:
                value = (vector,)
            elif "install_source_batch_vector_v1" in sql:
                installed.append(args[3])
                value = (args[4],)

            async def fetchone():
                return value

            return SimpleNamespace(fetchone=fetchone)

    @asynccontextmanager
    async def acquire():
        nonlocal open_connections
        open_connections += 1
        assert open_connections == 1
        try:
            yield Connection()
        finally:
            open_connections -= 1

    async def encode_missing(missing, encoders):
        parallel_calls.append((list(missing), encoders[0]))
        return {}

    monkeypatch.setattr(batch, "encode_missing", encode_missing)
    monkeypatch.setattr(batch, "knowledge_bytes", lambda _: b"native-knowledge-bytes")
    await batch.materialize_packet(worker, command, acquire=acquire, database=database)

    assert len(compiled) == 1
    assert parallel_calls == [([], worker.encode)]
    assert installed == ["cached"]


@pytest.mark.asyncio
async def test_historical_graph_compiler_reproduces_the_pinned_graph_projection():
    from test_source_batch_compiler import passage_link_packet, PERSON, SOURCE
    from regional_knowledge.kaggle_source_batch_legacy import HistoricalGraphCompiler
    document = passage_link_packet()
    raw = canonical(document)
    async def count(text):
        return len(text.split()) + 2
    legacy = HistoricalGraphCompiler(count=count, current=lambda: True)
    current = __import__(
        'regional_knowledge.kaggle_source_materializer',
        fromlist=['NativeSourceCompiler'],
    ).NativeSourceCompiler(count=count, current=lambda: True)
    historical_value, _ = await legacy.compile_batch(
        [raw], batch_index=0, source_id=SOURCE, person_id=PERSON,
        last_batch_sha256=__import__('hashlib').sha256(raw).hexdigest(),
    )
    current_value, _ = await current.compile_batch(
        [raw], batch_index=0, source_id=SOURCE, person_id=PERSON,
        last_batch_sha256=__import__('hashlib').sha256(raw).hexdigest(),
    )
    old_metadata = historical_value['source_graph']['entities'][0]['metadata']
    new_metadata = current_value['source_graph']['entities'][0]['metadata']
    assert historical_value['source_graph']['codec'] == current_value['source_graph']['codec']
    assert 'source_spelling_variants' not in old_metadata
    assert 'source_spelling_variants' in new_metadata
    assert historical_value['source_graph'] != current_value['source_graph']
