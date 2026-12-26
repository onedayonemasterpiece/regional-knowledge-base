"""Owned backup/transfer tasks behind short existing recovery jobs, never BGE work."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import logging
import time

from .kaggle_pg_snapshot_native import BlobRef, SnapshotError, sha
from .native_snapshot_transfer import SnapshotTicket, SnapshotTransferError

_LOG=logging.getLogger(__name__)
LOG=_LOG

# Only exact literals from the snapshot and transfer error types are classified.
# Never log exception text, arguments or substrings of a message.
_SNAPSHOT_FAILURE_CODES={
    'snapshot_receipt_metadata_bound':'prefix',
    'snapshot_stage0_private_output_exclusion_required':'workspace',
    'native_restore_binding_changed':'binding',
    'snapshot_transfer_upload_unknown':'upload_unknown',
    'native_backup_scoped_transport_unavailable':'transport',
    'native_backup_version_or_writer':'versions',
    'native_backup_pgvector_version':'versions',
    'native_backup_cluster_not_dedicated':'cluster',
    'native_backup_source_changed':'source_changed',
    'native_backup_upload_receipt':'upload_receipt',
    'snapshot_private_workspace_required':'workspace',
    'snapshot_member_path_budget':'archive',
    'snapshot_nonregular_member':'archive',
    'snapshot_file_budget':'archive',
    'snapshot_live_or_replica_state_refused':'archive',
    'snapshot_transfer_download_identity':'download_identity',
    'snapshot_transfer_download_bytes':'download_bytes',
    'snapshot_transfer_download_unavailable':'download_unavailable',
    'snapshot_transfer_scope_or_expiry':'transfer_scope',
    'snapshot_exact_runtime_versions_required':'versions',
    'snapshot_native_version_mismatch':'versions',
    'snapshot_resident_model_tokenizer_changed':'versions',
    'native_snapshot_binary_version':'versions',
    'native_backup_current_prefix':'prefix',
    'snapshot_applied_prefix_gap':'prefix',
    'snapshot_applied_cursor_differs':'prefix',
    'snapshot_disk_budget':'disk',
    'snapshot_archive_byte_budget':'archive',
    'snapshot_required_native_members_missing':'archive',
    'snapshot_native_inventory_differs':'archive',
    'snapshot_tar_header_budget':'archive',
    'snapshot_tar_metadata_budget':'archive',
    'snapshot_unsafe_archive_member':'archive',
    'snapshot_native_command_failed':'subprocess',
    'snapshot_native_output_bound':'subprocess',
}


@dataclass
class _Operation:
    binding: tuple
    phase: str = 'snapshot'
    attached: asyncio.Event = field(default_factory=asyncio.Event)
    task: object = None
    upload: object = None
    upload_result: object = None
    upload_task: object = None
    upload_started: float = None
    failure_logged: bool = False


class SnapshotIo:
    def __init__(self,*,factory,tickets,transfer):
        self.factory,self.tickets,self.transfer=factory,tickets,transfer
        self.operations={};self.closed=False

    def rebind(self,binding):
        self.factory._current(binding)
        for operation in self.operations.values():
            if operation.binding[:2]!=binding[:2]:raise SnapshotError('snapshot_io_identity_changed')
            operation.binding=binding;operation.attached.set()

    async def _current(self,operation):
        while not self.closed:
            operation.attached.clear()
            try:self.factory._current(operation.binding);return
            except SnapshotError:await operation.attached.wait()
        raise SnapshotError('snapshot_io_closed')

    def start(self,key,binding,action,*,phase='snapshot'):
        self.factory._current(binding)
        handle=sha(key.encode())
        if handle not in self.operations:
            # Page rendering already uses the original owner's lock. Its
            # waiting tasks must not consume backup/verification I/O slots.
            if len(self.operations)>=4096 or (phase!='original_pages'
                    and sum(op.phase!='original_pages' and not op.task.done() for op in self.operations.values())>=2):
                raise SnapshotError('snapshot_io_capacity')
            operation=_Operation(binding,phase=phase)
            async def run():
                async with asyncio.timeout(self.factory.limits.timeout_seconds):
                    await self._current(operation)
                    result=await action(operation)
                    await self._current(operation)
                    return result
            operation.task=asyncio.create_task(run())
            self.operations[handle]=operation
        return dict(status='pending',handle=handle)

    def capture(self,key,binding,*,workspace,versions,expected_sequence):
        async def run(operation):
            async def upload(path,*,size,sha256):
                operation.upload_result=asyncio.get_running_loop().create_future()
                operation.upload=(path,size,sha256)
                return await operation.upload_result
            return await self.factory.capture(binding,workspace=workspace,versions=versions,
                expected_sequence=expected_sequence,upload_callback=upload,
                before_effect=lambda:self._current(operation))
        return self.start(key,binding,run)

    def _operation(self,handle,binding):
        self.factory._current(binding)
        operation=self.operations.get(handle)
        if operation is None or operation.binding[:2]!=binding[:2]:
            raise SnapshotError('snapshot_io_operation_unknown')
        operation.binding=binding;operation.attached.set()
        return operation

    def status(self,handle,binding):
        operation=self._operation(handle,binding)
        if operation.task.done():
            try:return dict(status='complete',value=operation.task.result())
            except Exception as error:
                literal=(error.args[0] if type(error) in (SnapshotError,SnapshotTransferError) and len(error.args)==1
                         and type(error.args[0]) is str else None)
                code=_SNAPSHOT_FAILURE_CODES.get(literal,'unclassified')
                if not operation.failure_logged:
                    operation.failure_logged=True
                    LOG.warning('snapshot_io failed code=%s error_type=%s',literal if literal in _SNAPSHOT_FAILURE_CODES else code,type(error).__name__)
                return dict(status='rejected',reason='snapshot_io_rejected',failure_code=code)
        return dict(status='upload_required' if operation.upload and operation.upload_task is None else 'pending',
                    handle=handle)

    async def upload(self,handle,binding,operation_key):
        operation=self._operation(handle,binding)
        if operation.upload_task is not None:return dict(status='started')
        if operation.upload is None:raise SnapshotError('snapshot_io_upload_not_prepared')
        path,size,digest=operation.upload
        ticket_started=time.monotonic()
        ticket=SnapshotTicket.from_wire(await self.tickets.upload_ticket(size=size,sha256=digest))
        if (ticket.size,ticket.sha256)!=(size,digest):raise SnapshotError('snapshot_io_upload_bytes_changed')
        run_id=getattr(binding,'run_id','unknown')
        generation=getattr(binding,'connection_generation','unknown')
        _LOG.info('snapshot_io_upload_ticket_issued run_id=%s generation=%s handle=%s bytes=%s ticket_elapsed_ms=%.3f',
            run_id,generation,handle[:16],size,(time.monotonic()-ticket_started)*1000)
        async def transfer():
            started=time.monotonic()
            try:
                await self._current(operation)
                etag=await self.transfer.upload(ticket,path,operation_key=operation_key)
                await self._current(operation)
                operation.upload_result.set_result(BlobRef(ticket.key,size,digest,etag))
                _LOG.info('snapshot_io_upload_complete run_id=%s generation=%s handle=%s bytes=%s '
                    'elapsed_ms=%.3f upload_receipt_verified=true',
                    run_id,generation,handle[:16],size,(time.monotonic()-started)*1000)
            except BaseException as error:
                if not operation.upload_result.done():operation.upload_result.set_exception(error)
                literal=(error.args[0] if type(error) in (SnapshotError,SnapshotTransferError)
                    and len(error.args)==1 and type(error.args[0]) is str else None)
                code=_SNAPSHOT_FAILURE_CODES.get(literal,'unclassified')
                _LOG.warning('snapshot_io_upload_failed run_id=%s generation=%s handle=%s bytes=%s '
                    'failure_code=%s error_type=%s elapsed_ms=%.3f',
                    run_id,generation,handle[:16],size,code,type(error).__name__,
                    (time.monotonic()-started)*1000)
        operation.upload_started=time.monotonic()
        operation.upload_task=asyncio.create_task(transfer())
        _LOG.info('snapshot_io_upload_started run_id=%s generation=%s handle=%s bytes=%s ticket_remaining_seconds=%.3f',
            run_id,generation,handle[:16],size,max(0,ticket.expires_at-time.time()))
        return dict(status='started')

    async def aclose(self):
        self.closed=True
        tasks=[task for op in self.operations.values() for task in (op.task,op.upload_task) if task is not None]
        for task in tasks:
            if not task.done():task.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
