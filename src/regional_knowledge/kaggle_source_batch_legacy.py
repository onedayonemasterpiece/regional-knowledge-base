"""Packet-local preparation and BGE installation in the resident Kaggle worker."""
import json
import logging
import re
import time

from .source_batch import validate_command
from .source_stage import canonical, digest, load_stage_batch
from .source_batch_context import load_current
from .source_activation import knowledge_bytes
from .bge_contract import validate_vector
from .query_telemetry import SOURCE_WORK

LOG = logging.getLogger(__name__)


def inputs(knowledge):
    for p in knowledge['passages']:
        yield p['passage_id'], p['body']
    for s in knowledge['semantic']['stories']:
        v = s['default_variant']
        for f in v.get('fragments') or [dict(fragment_id=v['variant_id'],start=0,end=len(v['body']))]:
            yield f['fragment_id'], v['body'][f['start']:f['end']]


async def materialize_packet(worker, command, *, acquire, database):
    from .kaggle_source_materializer import NativeSourceCompiler, failure
    d = validate_command(command); source = command.ids['source_id']; idx = d['batch_index']
    part=d['component']
    worker._current(); started = time.monotonic()
    async with acquire() as connection:
        async with connection.transaction():
            await connection.execute("SET LOCAL statement_timeout='5s'")
            if await (await connection.execute('SELECT 1 FROM rkb_v4.applied_ops WHERE operation_key=%s',
                    (command.operation_key,))).fetchone():
                return
            prepared = await (await connection.execute('''SELECT knowledge FROM rkb_v4.source_batch_prepared
                WHERE source_id=%s AND batch_index=%s AND component=%s AND command_sha256=%s''',
                (source,idx,part,digest(command.encode())))).fetchone()
            if prepared is None:
                raw = await load_stage_batch(connection,source_id=source,ingestion_id=d['ingestion_id'],batch_index=idx)
                if raw is None or digest(raw)!=d['last_batch_sha256']:
                    raise failure('native_source_accepted_batch_missing')
                try:
                    view=await load_current(connection,raw,source,text_only=part=='text')
                except (ValueError,TypeError,KeyError) as error:
                    # load_current raises fixed native_source_context_* labels; the model needs the exact one.
                    exact=type(error) is ValueError and re.fullmatch(r'native_source_context_[a-z_]{1,40}',str(error))
                    raise failure(str(error) if exact else 'native_source_packet_context_invalid') from None
    # An already applied historical command is an idempotent no-op. Do not
    # recompute it under the new compiler; only new/unapplied commands require
    # the exact current immutable materializer fingerprint.
    historical_graph = d['materializer_sha256'] in historical_graph_packet_fingerprints()
    if (d['materializer_sha256'] not in previous_packet_fingerprints()
            and not historical_graph):
        raise failure('accepted_native_materializer_unavailable')
    worker._current()
    if prepared is None:
        if historical_graph:
            compiler_type = HistoricalGraphCompiler
        else:
            compiler_type = LegacyChunkKeyCompiler if d['materializer_sha256'] == OLD_CHUNK_KEY_PIN else NativeSourceCompiler
        compiler = compiler_type(count=worker.count,current=worker.current)
        knowledge, media = await compiler.compile_current(raw,view,source_id=source,
            person_id=command.person_id,text_only=part=='text')
        raw = knowledge_bytes(knowledge)
        try:
            async with acquire() as connection:
                async with connection.transaction():
                    await connection.execute("SET LOCAL statement_timeout='5s'")
                    row = await (await connection.execute('''SELECT rkb_v4.prepare_source_batch_v1(
                        %s,%s,%s::jsonb,%s,%s)''',(command.encode(),raw,canonical(media).decode(),
                        database.database_generation,database.writer_generation))).fetchone()
                    if row != (digest(raw),): raise failure('native_source_packet_binding')
        except Exception as error:
            LOG.warning('native_source_packet state=validation_failed sequence=%s batch_index=%s component=%s error_type=%s sqlstate=%s',
                command.sequence,idx,part,type(error).__name__,getattr(error,'sqlstate',None))
            if getattr(error,'sqlstate',None) == '22023':
                raise failure('native_source_packet_requires_review') from None
            raise
    else:
        knowledge = prepared[0]
    encoded = 0; reused = 0; encode_seconds = 0.
    for ident, text in inputs(knowledge):
        worker._current(); h = digest(text.encode())
        async with acquire() as connection:
            async with connection.transaction():
                await connection.execute("SET LOCAL statement_timeout='5s'")
                row = await (await connection.execute('''SELECT embedding::real[] FROM rkb_v4.source_batch_vectors
                    WHERE source_id=%s AND input_id=%s AND input_sha256=%s ORDER BY batch_index DESC LIMIT 1''',
                    (source,ident,h))).fetchone()
        if row is None:
            before = time.monotonic()
            vector = validate_vector(await worker.encode(text)); encoded += 1
            encode_seconds += time.monotonic()-before
        else:
            vector = validate_vector(row[0]); reused += 1
        worker._current()
        async with acquire() as connection:
            async with connection.transaction():
                await connection.execute("SET LOCAL statement_timeout='5s'")
                row = await (await connection.execute('''SELECT rkb_v4.install_source_batch_vector_v1(
                    %s,%s,%s,%s,%s,%s::public.vector,%s,%s)''',
                    (source,idx,part,ident,h,json.dumps(vector,allow_nan=False),database.database_generation,
                        database.writer_generation))).fetchone()
                if row != (h,): raise failure('native_source_packet_vector_binding')
    observations = SOURCE_WORK.get()
    if observations is not None:
        observations.update(encode_seconds=encode_seconds, encoded_count=encoded, reused_count=reused,
            materialize_seconds=time.monotonic()-started)
    LOG.info('native_source_packet state=prepared sequence=%s batch_index=%s component=%s encoded=%s reused=%s elapsed_seconds=%.3f',
        command.sequence,idx,part,encoded,reused,time.monotonic()-started)


# Both deployed packet versions are explicit codecs, not arbitrary hash aliases.
# Their valid stage output is identical; only malformed-input error presentation
# differs. The old chunk-key evidence rule is retained in its own compiler below.
PREVIOUS_PACKET_PINS = frozenset(['58348699a2843c1d1a5083e4979841f17705c732bf783d0b23527ea7e5676b08', '72a3dbabc54882ab171c73ee7ff884b6f23d66546885bf2534b62f3e763d6b84'])
OLD_CHUNK_KEY_PIN = '72a3dbabc54882ab171c73ee7ff884b6f23d66546885bf2534b62f3e763d6b84'

from .kaggle_source_materializer import NativeSourceCompiler
from .source_graph_native_legacy import resolve_native_source_graph as resolve_legacy_source_graph


class HistoricalGraphCompiler(NativeSourceCompiler):
    """Replay the exact graph-v1 lowering used by the 2026-12-28 packet pin."""
    def __init__(self, *, count, current):
        super().__init__(count=count, current=current, graph_resolver=resolve_legacy_source_graph)


class LegacyChunkKeyCompiler(NativeSourceCompiler):
    @staticmethod
    def match_chunk_key(chunks, key, source_id):
        return [chunk for chunk in chunks if chunk.chunk_key == key]

LOWERING_HASHES = {'bge_contract.py': 'b9994a74bb5590eaba510a8bc7ccd6a6eda390306efca2909bf5f68770ae4a91',
 'entity_graph.py': 'b024f830460cf3cb324b3f979cb91fc2f7f4911a8add4b61fc78743fb475af09',
 'kaggle_source_materializer.py': 'b1d975734b8efa5a6b4cd9133e6643e392421312b3e04b664bc808270dbdb534',
 'source_activation.py': 'eea45b478c6543039e6b4e8561e9fcccc61c9361ee54764a9c8daede87e4de3a',
 'source_batch_context.py': 'f665fc61cfa32111a5f3cdf0b1458e6c557ab83384ae1201f03c5296bb0d490d',
 'source_batch_selection.py': '7b74e01f16ddb474e5936776322268a5dad9c051ffe4fb2866890b3a0524ad96',
 'source_graph_native.py': '5a55dafbaa8180fbd81ca8c53d3cde8f336ff5b0f110e82ddb923fab5923c01b',
 'source_manifest.py': '566f75c7d0d6ae7354f0969536a9dc9387b05269a6068de0a8e8b7efa400d2d9',
 'source_packet_tails.py': '58744381c1e0339a2b9e6d37eaf70d6643d4314a8185167a0efaa8e6cbe94ebe',
 'source_stage.py': '8fb523b81a90e6d02c91982f37ceb5864f358798ffd73ff6eaa3f3fe42a08320',
 'source_units.py': 'b5eb2a61e8331e8651a389582e9774d04bea1fb601f48c7b3e786cb12e90e9f5',
 'stage_graph.py': '30780635e28c93824e899d58288be9a5041bcd078e445df1fc6dc7a90db2b2d4'}

def previous_packet_fingerprints():
    import hashlib
    from pathlib import Path
    root = Path(__file__).parent
    if all(hashlib.sha256((root/name).read_bytes()).hexdigest() == expected
            for name, expected in LOWERING_HASHES.items()):
        return PREVIOUS_PACKET_PINS
    return frozenset()


# Exact, separately admitted 2026-12-28 native packet. Its accepted graph used
# graph-v1 and predates the 2026-12-29 graph-v2 resolver. This compatibility
# path is enabled only when the old resolver, its stable lowering dependencies,
# and the narrowly extended current materializer all match reviewed SHA-256s.
HISTORICAL_GRAPH_PACKET_PIN = 'a7e16d59ec4503047669ab68a0c9d68cc08803ef73fa0b00a60214febe9e2792'
HISTORICAL_GRAPH_RESOLVER_SHA256 = 'be7866eddabf0d6f1eb9c089b30e7a2bdfac449d300ae8c2784fddd8a2574d0e'
HISTORICAL_MATERIALIZER_COMPAT_SHA256 = '5e2b56314f5438166d8629c26521378279c5b31551afcf7c08efa4df95a0b4ea'
HISTORICAL_SUPPORT_HASHES = {
    'contracts.py': 'ec96465ef61feb962587b850041b20c5e01afc439a2be2750497fe589d165727',
    'kaggle_import_contracts.py': 'd4aab8f6de8688e4a4fd7ff7898d040fd3299bea765a7f196e046457508da6ec',
    'original_intake.py': '780cb0480249962107ea879a29f6cfc6891ea666121427739dc26a394186de0d',
    'story_contracts.py': '60f045e0a87d2dfff52fb504bd699091f9c6eb53991ff1bf317f44f225c5e8a7',
    'geo_migration.py': '4f55d26ee7416f7286210547635f1581c9b46099e9fecae23178b6c8b27e8f34',
    'source_import.py': '42b17a36985298448e166a2b71b7e753acc4942d54ea3170aa24c361c57f700c',
    'source_batch.py': 'f7a387d616401775faabc396a9df08ef93190c2132f339808964f220204b173f',
    'kaggle_source_batch.py': 'dd5be74834c7624f9d49704b8bd1e9da8a9c9ec2d7f27650adcb23869b0d50f1',
}


def historical_graph_packet_fingerprints():
    import hashlib
    from pathlib import Path
    root = Path(__file__).parent
    stable = {name: expected for name, expected in LOWERING_HASHES.items()
              if name not in ('kaggle_source_materializer.py', 'source_graph_native.py')}
    stable.update(HISTORICAL_SUPPORT_HASHES)
    if not all(hashlib.sha256((root/name).read_bytes()).hexdigest() == expected
               for name, expected in stable.items()):
        return frozenset()
    if hashlib.sha256((root/'source_graph_native_legacy.py').read_bytes()).hexdigest() != HISTORICAL_GRAPH_RESOLVER_SHA256:
        return frozenset()
    if hashlib.sha256((root/'kaggle_source_materializer.py').read_bytes()).hexdigest() != HISTORICAL_MATERIALIZER_COMPAT_SHA256:
        return frozenset()
    return frozenset({HISTORICAL_GRAPH_PACKET_PIN})
