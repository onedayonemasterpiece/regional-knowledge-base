"""Pure compute children of an authenticated, accepted native source command."""
import asyncio
import base64
import json
import logging
import time

from .bge_contract import SPACE, validate_vector
from .bge_queue import JOB_SECONDS
from .source_stage import canonical, digest


LOG = logging.getLogger(__name__)


class SourceVectorCompute:
    def __init__(self, source):
        self.source = source

    async def compute(self, frame, *, run_id, token, generation):
        started = time.monotonic()
        source = self.source
        with source.queue.connect(write=False) as db:
            job = db.execute('select * from jobs where id=?', (frame['job_id'],)).fetchone()
        parent = None
        if job is not None and job['kind'] == 'recovery_phase':
            recovery = source.queue._recovery_phases
            if recovery is None:
                # An API-only MCP restart reattaches the existing Kaggle worker
                # before SourceRestoreCoordinator's periodic maintenance tick
                # has rebuilt this process-local owner. Keep the authenticated
                # request alive for the same bounded interval as the channel's
                # retained-result owner wait; do not reject the live run merely
                # because owner composition is still completing.
                wait_started = time.monotonic()
                deadline = wait_started + 10.0
                while recovery is None and time.monotonic() < deadline:
                    await asyncio.sleep(min(0.25, deadline - time.monotonic()))
                    recovery = source.queue._recovery_phases
                waited_ms = (time.monotonic() - wait_started) * 1000
                if recovery is None:
                    LOG.warning('source_vector_recovery_owner_unavailable run_id=%s parent_job_id=%s wait_ms=%.3f',
                        run_id, frame['job_id'], waited_ms)
                    raise PermissionError('recovery owner unavailable')
                LOG.info('source_vector_recovery_owner_restored run_id=%s parent_job_id=%s wait_ms=%.3f',
                    run_id, frame['job_id'], waited_ms)
            parent = await recovery.dispatch_payload(frame['job_id'], run_id=run_id,
                token=token, generation=generation)
            run = dict(id=run_id, launch_nonce=parent['launch_nonce'],
                runtime_incarnation=parent['runtime_incarnation'])
        else:
            run, job = await asyncio.to_thread(source.queue._source_claim,
                source, run_id, token, generation, frame['job_id'])
            entry, identity = await source._entry(job)
            source._current(run, identity, generation)
        if (frame['claim'] != job['claim'] or frame['run_id'] != run_id
                or frame['launch_nonce'] != run['launch_nonce']
                or frame['runtime_incarnation'] != run['runtime_incarnation']):
            raise PermissionError('source vector parent assignment differs')
        if parent is not None:
            if parent['phase'] != 'apply':
                LOG.warning('source_vector_fallback run_id=%s request_id=%s parent_job_id=%s '
                    'parent_phase=%s reason=parent_not_apply',
                    run_id, frame.get('request_id'), frame['job_id'], parent['phase'])
                return None
            from .kaggle_source_commands import decode_command
            data = base64.b64decode(parent['arguments']['command_b64'], validate=True)
            command = decode_command(data)
            entry = await source.spool.get(command.operation_key)
            if entry.command_bytes != data or entry.accepted is None:
                raise PermissionError('replay differs from accepted source')
            if await source.spool.journal.verify_accepted(entry.accepted, entry.command) != entry.command_sha256:
                raise PermissionError('replay journal acceptance differs')
        text = frame['text']
        if not isinstance(text, str) or not text.strip() or len(text) > 40000:
            raise ValueError('source vector input contract')
        input_hash = digest(text.encode())
        binding = dict(command_sha256=entry.command_sha256, sequence=entry.command.sequence,
            input_sha256=input_hash, space=SPACE)
        journal = source.spool.journal
        key = journal.prefix + '/source-vectors/' + f'{entry.command.sequence:020d}/' + digest(canonical(binding))
        cached = await journal.store.read(key, max_bytes=65536)
        if cached is not None:
            LOG.info('source_vector_result run_id=%s parent_job_id=%s sequence=%s outcome=cache',
                run_id, frame['job_id'], entry.command.sequence)
            return validate_vector(json.loads(cached.data)['vector'])
        if not await asyncio.to_thread(source.queue.ready_compute_slots):return None
        child = await asyncio.to_thread(source.queue.enqueue, entry.command.person_id, key, [text],
            kind='document', identity={'source_vector': binding})
        result = await source.queue.wait_result(entry.command.person_id, child, JOB_SECONDS)
        if result is None:
            raise TimeoutError('source vector compute lease elapsed')
        vector = validate_vector(result['result']['vectors'][0])
        # The existing Dataset journal exports these bytes with ordinary Saved.
        # Pending SQLite storage is not a remote persistence receipt.
        await journal.store.put_if_absent(key, canonical({**binding, 'vector': vector}))
        LOG.info('source_vector_result run_id=%s parent_job_id=%s sequence=%s child_job_id=%s outcome=computed total_ms=%.3f',
            run_id, frame['job_id'], entry.command.sequence, child, (time.monotonic()-started)*1000)
        return vector
