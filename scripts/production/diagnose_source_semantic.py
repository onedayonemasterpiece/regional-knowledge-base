"""Stage-only, read-only probe of the latest rejected semantic packet.

Return the existing query adapter unchanged. Never activate this diagnostic
module. It does not execute/replay an accepted command or publish anything.
"""
import asyncio
import base64
import json
import re

from psycopg.types.json import Jsonb
from regional_knowledge.kaggle_worker_query import KaggleWorkerQuery as ExistingQuery
from regional_knowledge.kaggle_source_materializer import NativeSourceCompiler
from regional_knowledge.source_batch_context import load_current
from regional_knowledge.source_stage import load_stage_batch


async def diagnose(acquire, tokenizer):
    result = dict(event='rkb_semantic_validator_probe', success=False)
    try:
        async with asyncio.timeout(30), acquire() as connection:
            async with connection.transaction():
                await connection.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                await connection.execute("SET LOCAL statement_timeout='5s'")
                row = await (await connection.execute("""SELECT command_bytes FROM rkb_v4.applied_ops
                    WHERE operation_key LIKE 'source-packet:%:semantic' AND status='rejected_precondition'
                    ORDER BY sequence DESC LIMIT 1""")).fetchone()
                if row is None:
                    return dict(result, success=True, rejected_packet=False)
                command = json.loads(bytes(row[0]))
                packet = json.loads(base64.b64decode(command['payload_b64'], validate=True))
                source = command['ids']['source_id']
                result['sequence'] = command['sequence']
                raw = await load_stage_batch(connection, source_id=source,
                    ingestion_id=packet['ingestion_id'], batch_index=packet['batch_index'])
                view = await load_current(connection, raw, source, text_only=False)
                # This is a read-only projection preview, not a mutation executor.
                compiler = NativeSourceCompiler(count=tokenizer.count, current=lambda: not connection.closed)
                knowledge, media = await compiler.compile_current(raw, view,
                    source_id=source, person_id=command['person_id'])
                semantic = {k: v for k, v in knowledge.items()
                    if k not in ('image_manifest', 'source_graph', 'public_rights')}
                semantic['codec'] = 'rkb.source-activation-semantic.v1'
                checks = await (await connection.execute("""SELECT
                    rkb_v4.check_source_batch_semantic_v1(%s,%s::jsonb,%s::jsonb,%s),
                    rkb_v4.check_source_batch_manifest_v1(%s::jsonb,%s::uuid),
                    rkb_v4.check_source_batch_graph_v1(%s::jsonb,%s::uuid,%s),
                    rkb_v4.check_source_batch_media_v1(%s::jsonb,%s::jsonb,%s::uuid),
                    NOT rkb_v4.source_batch_conflicts_v1(%s::uuid,%s::jsonb),
                    %s::jsonb IS NOT DISTINCT FROM %s::jsonb""", (
                        json.dumps(semantic).encode(), Jsonb(dict(source_id=source)),
                        Jsonb(dict(absent_source='true')), command['logical_time'],
                        Jsonb(knowledge), source, Jsonb(knowledge), source, packet['batch_count'],
                        Jsonb(knowledge), Jsonb(media), source, source, Jsonb(knowledge),
                        Jsonb(knowledge.get('research')), Jsonb(json.loads(raw).get('research'))))).fetchone()
                result.update(success=True, checks=dict(zip(
                    ('semantic', 'manifest', 'graph', 'media', 'no_conflicts', 'same_research'), checks, strict=True)))
    except Exception as error:
        name = type(error).__name__
        result['error_type'] = name if len(name) <= 80 and name.isascii() and name.isidentifier() else 'Exception'
        code = getattr(error, 'sqlstate', None)
        if type(code) is str and re.fullmatch('[A-Z0-9]{5}', code):
            result['sqlstate'] = code
    return result


def KaggleWorkerQuery(**resources):
    candidate = ExistingQuery(**resources)
    async def probe():
        result = await diagnose(candidate.acquire, candidate.tokenizer)
        print(json.dumps(result, allow_nan=False), flush=True)
    asyncio.create_task(probe(), name='rkb-read-only-semantic-validator-probe')
    return candidate
