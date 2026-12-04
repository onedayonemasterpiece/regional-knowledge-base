"""Stage-only metadata probe. Return the existing handler; never activate."""
import asyncio
import json
from regional_knowledge.kaggle_worker_query import KaggleWorkerQuery as ExistingQuery


async def diagnose(acquire):
    result = dict(event='rkb_pool_pressure_probe', success=False)
    try:
        pool = getattr(acquire, '__self__', None)
        if callable(getattr(pool, 'get_stats', None)):
            result['reader_pool'] = {key: value for key, value in pool.get_stats().items()
                if type(key) is str and key.isidentifier() and type(value) is int}
        async with asyncio.timeout(8), acquire() as connection:
            async with connection.transaction():
                await connection.execute('SET TRANSACTION READ ONLY')
                await connection.execute("SET LOCAL statement_timeout='2s'")
                row = await (await connection.execute("""SELECT
                    current_setting('max_connections')::int, count(*)::int,
                    count(*) FILTER (WHERE usename='rkb_writer' AND state='active')::int,
                    count(*) FILTER (WHERE usename='rkb_reader' AND state='active')::int,
                    count(*) FILTER (WHERE wait_event_type='Lock')::int,
                    count(*) FILTER (WHERE state IS NULL)::int
                    FROM pg_stat_activity WHERE datname=current_database()""")).fetchone()
                result.update(success=True, pg=dict(zip(
                    ('max_connections', 'connections', 'visible_active_writers', 'visible_active_readers', 'visible_lock_waiters', 'hidden_states'), row, strict=True)))
    except Exception as error:
        name = type(error).__name__
        result['error_type'] = name if len(name) <= 80 and name.isascii() and name.isidentifier() else 'Exception'
        code = getattr(error, 'sqlstate', None)
        if type(code) is str and len(code) == 5 and code.isascii() and code.isalnum():
            result['sqlstate'] = code
    return result


def KaggleWorkerQuery(**resources):
    candidate = ExistingQuery(**resources)
    async def probe():
        print(json.dumps(await diagnose(candidate.acquire), allow_nan=False), flush=True)
    asyncio.create_task(probe(), name='rkb-pool-pressure-probe')
    return candidate
