import asyncio
import importlib.util
import json
from contextlib import asynccontextmanager
from pathlib import Path
import pytest


@pytest.mark.parametrize('denied', [False, True])
def test_pool_probe_keeps_metadata_and_read_only_boundary(denied):
    path = Path(__file__).parents[1] / 'scripts/production/diagnose_pool_pressure.py'
    spec = importlib.util.spec_from_file_location('pool_probe', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    statements = []
    class Denied(Exception):
        sqlstate = '42501'
    class Pool:
        def get_stats(self):
            return {'requests_waiting': 8, 'pool_available': 0, 'private': 'SECRET'}
        @asynccontextmanager
        async def connection(self):
            yield self
        @asynccontextmanager
        async def transaction(self):
            yield self
        async def execute(self, sql):
            statements.append(sql)
            if denied and 'SELECT' in sql:
                raise Denied('PRIVATE SQL token=SECRET')
            return self
        async def fetchone(self):
            return (16, 9, 0, 3, 0, 4)
    result = asyncio.run(module.diagnose(Pool().connection))
    assert result['reader_pool'] == {'requests_waiting': 8, 'pool_available': 0}
    if denied:
        assert result['success'] is False and result['sqlstate'] == '42501'
    else:
        assert result['success'] is True
        assert result['pg'] == dict(max_connections=16, connections=9, visible_active_writers=0,
            visible_active_readers=3, visible_lock_waiters=0, hidden_states=4)
    assert statements[:2] == ['SET TRANSACTION READ ONLY', "SET LOCAL statement_timeout='2s'"]
    assert len(statements) == 3  # No writer fallback or retry after denied SELECT.
    assert not any(secret in json.dumps(result) for secret in ('SECRET', 'PRIVATE', 'token='))
