"""Read-only diagnostic output must identify a failed check without source bytes."""
import asyncio
import base64
from contextlib import asynccontextmanager
import json

from test_bge_wss_worker import module


def test_probe_reports_failed_predicate_without_exporting_private_projection(monkeypatch):
    probe = module('diagnose_source_semantic')
    statements = []
    command = dict(sequence=7, ids=dict(source_id='00000000-0000-0000-0000-000000000001'),
        person_id='00000000-0000-0000-0000-000000000002', logical_time='2026-01-01T00:00:00Z',
        payload_b64=base64.b64encode(json.dumps(dict(ingestion_id='intake', batch_index=1,
            batch_count=2)).encode()).decode())

    class Connection:
        closed = False
        @asynccontextmanager
        async def transaction(self):
            yield
        async def execute(self, sql, parameters=None):
            statements.append(sql)
            self.row = ((json.dumps(command).encode(),) if 'SELECT command_bytes' in sql else
                (True, True, False, True, True, True))
            return self
        async def fetchone(self):
            return self.row

    @asynccontextmanager
    async def acquire():
        yield Connection()

    async def stage(*args, **kwargs):
        return b'{"research":{"private":"PRIVATE SQL token=SECRET"}}'
    async def context(*args, **kwargs):
        return {}
    class Compiler:
        def __init__(self, **kwargs):
            pass
        async def compile_current(self, *args, **kwargs):
            return dict(research=dict(private='PRIVATE SQL token=SECRET')), {}
    monkeypatch.setattr(probe, 'load_stage_batch', stage)
    monkeypatch.setattr(probe, 'load_current', context)
    monkeypatch.setattr(probe, 'NativeSourceCompiler', Compiler)
    result = asyncio.run(probe.diagnose(acquire, type('Tokenizer', (), {'count': None})()))
    assert result['success'] and result['checks']['graph'] is False
    assert result['sequence'] == 7
    assert statements[0].endswith('REPEATABLE READ READ ONLY')
    assert all(sql.split(None, 1)[0] in ('SET', 'SELECT') for sql in statements)
    assert not any(value in json.dumps(result) for value in ('PRIVATE', 'SECRET', 'payload_b64'))


def test_probe_does_not_export_exception_payload():
    probe = module('diagnose_source_semantic')
    @asynccontextmanager
    async def acquire():
        raise RuntimeError('PRIVATE SQL token=SECRET')
        yield
    result = asyncio.run(probe.diagnose(acquire, None))
    assert result == dict(event='rkb_semantic_validator_probe', success=False, error_type='RuntimeError')
