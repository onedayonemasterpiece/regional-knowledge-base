"""Retained pure-compute requests on the master's existing authenticated WSS."""
import asyncio
import logging
from contextlib import contextmanager
from contextvars import ContextVar
import secrets

from .bge_contract import validate_vector
from .kaggle_compute_contract import JOB_SECONDS

REMOTE_ENCODERS = ContextVar('rkb_source_remote_encoders', default=())


class SourceVectorChannel:
    def __init__(self, changed):
        self.changed = changed
        self.pending = {}

    @contextmanager
    def assignment(self, job, local):
        async def encode(text):
            request_id = secrets.token_urlsafe(24)
            frame = dict(type='SOURCE_VECTOR_REQUEST', request_id=request_id,
                job_id=job['id'], text=text, **{k: job[k] for k in
                    ('claim', 'run_id', 'launch_nonce', 'runtime_incarnation')})
            future = asyncio.get_running_loop().create_future()
            self.pending[request_id] = (frame, future)
            self.changed.set()
            try:
                try:
                    vector = await asyncio.wait_for(asyncio.shield(future), JOB_SECONDS)
                except TimeoutError:
                    vector = None
                # A pure computation can finish locally when an optional helper
                # disappears. No second domain mutation or retry loop is created.
                if vector is None:
                    logging.getLogger(__name__).info('source_vector_local run_id=%s job_id=%s', job['run_id'], job['id'])
                    return await local(text)
                return validate_vector(vector)
            finally:
                self.pending.pop(request_id, None)
                if not future.done():future.cancel()
                self.changed.set()
        token = REMOTE_ENCODERS.set((encode,) * job.get('compute_slots', 0))
        try:yield
        finally:REMOTE_ENCODERS.reset(token)

    def receive(self, frame):
        item = self.pending.get(frame['request_id'])
        if item is not None and not item[1].done():item[1].set_result(frame['vector'])
