"""The actual packet path overlaps compute, keeps SQL serial and reuses PG vectors."""
import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from regional_knowledge import kaggle_source_batch as batch
from regional_knowledge.kaggle_source_vector_channel import REMOTE_ENCODERS
from regional_knowledge.kaggle_source_materializer import materializer_fingerprint


@pytest.mark.asyncio
@pytest.mark.parametrize('previous', [False, True])
async def test_packet_uses_two_encoders_outside_pg_and_installs_each_input_once(monkeypatch, previous):
    from regional_knowledge import kaggle_source_batch_legacy as legacy
    fingerprint = legacy.previous_packet_fingerprint() if previous else materializer_fingerprint()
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
        await batch.materialize_packet(
            SimpleNamespace(_current=lambda: None, encode=lambda text: encode('master', text)),
            SimpleNamespace(ids={'source_id': 'fictional'}, operation_key='op', sequence=1,
                encode=lambda: b'command'), acquire=acquire,
            database=SimpleNamespace(database_generation='db', writer_generation='w'))
    finally:REMOTE_ENCODERS.reset(token)
    assert sorted(computed) == ['Fictional a', 'Fictional b']
    assert installed == ['a', 'b', 'cached']
    assert reached == ({'master'} if previous else {'master', 'helper'})


def test_previous_packet_contract_is_not_an_alias_for_changed_lowering(monkeypatch):
    from pathlib import Path
    from regional_knowledge.kaggle_source_batch_legacy import previous_packet_fingerprint
    assert previous_packet_fingerprint() != materializer_fingerprint()
    original = Path.read_bytes
    def changed(path):
        return b'different semantic lowering' if path.name == 'source_stage.py' else original(path)
    monkeypatch.setattr(Path, 'read_bytes', changed)
    assert previous_packet_fingerprint() is None
