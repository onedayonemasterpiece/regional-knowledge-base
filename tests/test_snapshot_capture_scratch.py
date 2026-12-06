"""Exercise actual capture with tiny synthetic bytes and a fake native process."""
from contextlib import asynccontextmanager
from types import SimpleNamespace as NS
from dataclasses import dataclass
import pytest
import regional_knowledge.kaggle_pg_snapshot_native as native

@dataclass
class Tool:
    path: str = 'synthetic'

@pytest.mark.asyncio
@pytest.mark.parametrize('upload_ok', [True, False])
async def test_capture_releases_only_receipted_scratch(tmp_path, monkeypatch, upload_ok):
    live = tmp_path / 'live'; live.mkdir(); (live / 'relation').write_bytes(b'live database')
    class Connection:
        @asynccontextmanager
        async def transaction(self): yield
        async def execute(self, query):
            self.query = query
            return self
        async def fetchone(self):
            if 'system_identifier' in self.query: return ('system',)
            if 'server_version_num' in self.query: return (170006, 'writer')
            if 'extversion' in self.query: return ('0.8.2',)
            if 'data_directory' in self.query: return (str(live),)
            raise AssertionError(self.query)
        async def fetchall(self): return [('postgres',), ('rkb',)]
    @asynccontextmanager
    async def acquire(): yield Connection()
    async def probe(**kw): return None, dict(schema_version=49, database_generation='db', applied_seq=1)
    async def prefix(*args): return 'a' * 64
    monkeypatch.setattr(native, 'applied_prefix', prefix)
    factory = object.__new__(native.NativeSnapshotFactory)
    factory._current = lambda binding: None
    factory._versions = lambda versions: None
    factory.acquire = acquire; factory.probe = probe
    factory.limits = native.SnapshotLimits()
    factory.database = NS(database_generation='db', writer_generation='writer', dbname='rkb', socket='socket', port=1)
    async def verify(run): pass
    factory.tools = NS(verify=verify, pg_basebackup=Tool('backup'), pg_verifybackup=Tool('verify'), postgres=Tool('postgres'))
    def workspace(path, required): path.mkdir(); return path
    factory._workspace = workspace
    async def run(tool, *args, **kw):
        if tool == 'backup':
            root = __import__('pathlib').Path(args[args.index('--pgdata') + 1]); root.mkdir()
            (root / 'global').mkdir()
            (root / 'PG_VERSION').write_bytes(b'17\n')
            (root / 'global/pg_control').write_bytes(b'synthetic')
            (root / 'backup_manifest').write_bytes(b'{}')
    factory._run = run
    async def upload(path, *, size, sha256):
        assert path.exists() and path.stat().st_size == size
        if not upload_ok: raise ConnectionError('synthetic lost upload result')
        return native.BlobRef('blob', size, sha256, 'version')
    factory.upload_ticket = upload
    for index in range(2):
        scratch = tmp_path / f'capture-{index}'
        call = factory.capture(None, workspace=scratch, versions=dict(schema_version=49, pgvector_version='0.8.2'), expected_sequence=1)
        if upload_ok:
            result = await call
            assert result['applied_sequence'] == 1
            assert not scratch.exists(), 'successful captures must not accumulate complete PG copies'
        else:
            with pytest.raises(ConnectionError): await call
            assert (scratch / 'base.tar').exists(), 'unknown upload must retain its bytes'
        assert (live / 'relation').read_bytes() == b'live database'
