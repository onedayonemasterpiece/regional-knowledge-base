from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from psycopg_pool import PoolTimeout, TooManyRequests

from regional_knowledge.kaggle_target_runtime import TargetRuntime


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', [None, PoolTimeout, TooManyRequests])
async def test_writer_lease_preserves_outcome_and_logs_only_numeric_pressure(failure, caplog):
    error = failure('PRIVATE connection string') if failure else None
    connection = object()
    released = []

    class Pool:
        @asynccontextmanager
        async def connection(self):
            if error:
                raise error
            try:
                yield connection
            finally:
                released.append(True)

        def get_stats(self):
            return dict(pool_size=1, pool_available=0, requests_waiting=2,
                        connection='PRIVATE connection string')

    runtime = SimpleNamespace(writer_pool=Pool())
    acquire = getattr(TargetRuntime, '_acquire_writer', lambda owner: owner.writer_pool.connection())
    if error:
        with pytest.raises(failure) as caught:
            async with acquire(runtime):
                pytest.fail('A rejected lease must not yield a connection')
        assert caught.value is error
        assert 'native_writer_pool_rejected' in caplog.text
        assert '"requests_waiting": 2' in caplog.text
        assert '"pool_available": 0' in caplog.text
        assert 'PRIVATE' not in caplog.text
    else:
        async with acquire(runtime) as actual:
            assert actual is connection
        assert released == [True]
        assert not caplog.records
