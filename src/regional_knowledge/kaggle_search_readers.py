"""Private search replicas on the existing queue, WSS recovery phases and Saved.

Replica work never acquires QueueWriterAuthority or writes journal outcomes.
Native apply receipts must match the canonical writer before RESULT_ACK.
"""
from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager

from .kaggle_pg_snapshot_native import SnapshotError, SnapshotLimits, encode, sha
from .kaggle_restore_startup import PreReadyRecoveryBinding
from .recovery_journal import ObjectRef, VerifiedHead

_LOG=logging.getLogger(__name__)


class SearchReplica:
    def __init__(self,startup,run_id,target):
        if (target.runtime_role!='reader' or target.dataset_checkpoint is None
                or target.database.writer_generation!=run_id):
            raise ValueError('run-bound private search replica target required')
        self.startup,self.queue,self.target=startup,startup.config.queue,target
        self.run_id,self.database=run_id,target.database
        self.journal=startup.config.spool.journal
        self.operation='reader-restore:'+run_id
        self.binding=None;self.dispatch=None;self.native=None;self.physical=None
        self.handle=None;self.reference=None;self.head=None;self.sequence=None

    def observe(self):
        with self.queue.connect(write=False) as db:
            run=db.execute('SELECT * FROM runs WHERE id=?',(self.run_id,)).fetchone()
            runtime=self.queue._runtime_row(db,self.run_id)
            if (self.startup.closed or run is None or run['role']!='reader'
                    or run['status'] not in ('starting','ready','draining') or not run['channel_active']
                    or run['attachment_conflict'] or not run['runtime_incarnation']
                    or run['provider_version'] is None or self.queue._run_expired(run,self.queue.clock())
                    or runtime is None):
                raise SnapshotError('reader_attachment_unavailable')
            expected=self.queue._runtime_expected(runtime)
            if (expected.database_generation!=self.database.database_generation
                    or expected.schema_version!=self.database.schema_version):
                raise SnapshotError('reader_database_contract_changed')
        return PreReadyRecoveryBinding(self.run_id,run['runtime_incarnation'],run['connection_generation'],
            self.database.database_generation,self.database.writer_generation),run['launch_nonce'],run['status']

    def current(self,binding):
        try:return type(binding) is PreReadyRecoveryBinding and self.observe()[0]==binding
        except SnapshotError:return False

    def resume(self):
        binding,nonce,_=self.observe()
        if (binding.run_id,nonce,binding.runtime_incarnation)!=self.dispatch.identity:
            raise SnapshotError('reader_incarnation_changed')
        self.binding=binding;self.dispatch.bind_attachment(binding)
        return True

    @asynccontextmanager
    async def scope(self,binding):
        if not self.current(binding):raise SnapshotError('reader_attachment_changed')
        yield
        if not self.current(binding):raise SnapshotError('reader_attachment_changed')

    @asynccontextmanager
    async def download_scope(self,generation):
        if generation!=self.database.writer_generation:raise SnapshotError('reader_download_scope_changed')
        async with self.scope(self.binding):yield

    def compose(self):
        from .dataset_recovery_store import DatasetSnapshotTransport
        from .kaggle_dataset_tickets import DatasetSnapshotTicketIssuer
        from .kaggle_recovery_dispatch import RecoveryPhaseDispatch,WssSnapshotPhases
        from .pg_snapshot_recovery import PhysicalSnapshotRecovery
        binding,nonce,_=self.observe();self.binding=binding
        checkpoint=self.target.dataset_checkpoint
        tickets=DatasetSnapshotTicketIssuer(self.queue,self.journal.store.publisher,
            current=self.current,writer_guard=self.download_scope)
        tickets.download_checkpoint=checkpoint
        self.dispatch=RecoveryPhaseDispatch(self.queue,database=self.database,
            identity=(self.run_id,nonce,binding.runtime_incarnation),binding_current=self.current,
            rebind_current=self.resume,snapshot_tickets=tickets,dataset_checkpoint=checkpoint)
        self.dispatch.bind_attachment(binding)
        self.native=WssSnapshotPhases(self.dispatch,operation_key=self.operation)
        self.physical=PhysicalSnapshotRecovery(self.journal,
            DatasetSnapshotTransport(self.journal.store,checkpoint=checkpoint),self.native,
            registry=self.startup.config.spool.registry,history_verifier=self.startup.history,
            maintenance_guard=self.scope,current=self.current,
            private_storage_current=lambda:not self.startup.closed,
            limits=SnapshotLimits(max_archive_bytes=self.target.recovery.max_archive_bytes,
                timeout_seconds=self.target.recovery.seconds))

    def retained(self,phase):
        with self.queue.connect(write=False) as db:
            run=db.execute('SELECT * FROM runs WHERE id=?',(self.run_id,)).fetchone()
            row=db.execute("SELECT * FROM jobs WHERE actor=? AND kind='recovery_phase' AND state='done' "
                "AND json_extract(identity,'$.phase')=? ORDER BY rowid DESC LIMIT 1",
                ('maintenance:'+self.run_id,phase)).fetchone()
        if row is None or not self.dispatch.eligible(row,run,self.binding.connection_generation):return None
        value=json.loads(row['result'])['value']
        if value.get('status')=='pending':
            completed=self.dispatch._completed_status(self.binding,value['handle'])
            if completed is None:return None
            value=completed['value']
        return json.loads(row['identity'])['arguments'],value

    async def bootstrap(self):
        prepared,finished=self.retained('prepare'),self.retained('finish')
        if prepared is not None and finished is not None:
            import base64
            self.handle=prepared[1]['handle']
            if finished[0]['handle']!=self.handle:raise SnapshotError('reader_retained_restore_changed')
            control=json.loads(base64.b64decode(finished[0]['control_b64'],validate=True))
            self.reference=finished[1]['reference']
            observed=await self.native.verify_initialized(self.binding,self.reference)
            if (observed['database']!=self.database.wire() or tuple(observed['identity'])!=self.dispatch.identity
                    or observed['applied_sequence']!=control['sequence']):
                raise SnapshotError('reader_retained_proof_changed')
            ref=self.journal._parse_ref(control['journal_head']) if control['journal_head'] else None
            self.head=VerifiedHead(ref,'replica-read-only') if ref else None
            self.sequence=control['sequence']
        else:
            pin=self.target.dataset_checkpoint
            manifest=ObjectRef(self.journal.prefix+'/snapshots/manifests/'+pin.manifest.sha256,
                pin.manifest.sha256,pin.manifest.size,pin.base_sequence)
            proof=await self.physical.recover_replica(manifest,self.binding,database=self.database,
                expected_versions=dict(self.startup.config.source_restore.versions),
                identity=self.dispatch.identity,operation_key=self.operation)
            self.head,self.sequence=proof.journal_head,proof.applied_sequence
            self.reference=proof.native_reference
            self.handle=self.retained('prepare')[1]['handle']
        _LOG.info('bge_reader_restored run_id=%s cursor=%s generation=%s',
            self.run_id,self.sequence,self.binding.connection_generation)

    async def catch_up(self):
        from .kaggle_source_commands import receipt_wire
        base=self.head.reference if self.head else None
        head=await self.physical.replica_head(await self.journal.head(),base,self.sequence)
        async for command,seal in self.physical._tail(head,base,self.sequence):
            original=await self.startup.config.spool.get(command.operation_key)
            retained=({'retained_rejection':receipt_wire(original.apply_receipt)}
                if original.apply_state=='REJECTED_PRECONDITION' else {})
            handler=self.startup.config.spool.registry.resolve(command)
            await self.native.apply(self.binding,self.handle,command_bytes=command.encode(),
                accepted={'manifest':seal.manifest.wire(),'command_hashes':list(seal.command_hashes)},
                handler_sha256=handler.fingerprint,original_pg_writer=self.database.writer_generation,**retained)
        self.head=head
        self.sequence=head.reference.last_sequence if head else self.sequence

    async def run(self):
        try:
            self.compose()
            await self.bootstrap()
            while True:
                self.resume()
                if self.observe()[2]!='draining':
                    await self.catch_up()
                    from .kaggle_public_backend import verified_read_bindings,TargetUnavailable
                    try:
                        if any(b.run_id==self.run_id for b in verified_read_bindings(self.queue)):
                            self.queue.finish_startup(self.run_id)
                    except TargetUnavailable:pass
                    with self.queue.connect(write=False) as db:
                        runtime=self.queue._runtime_row(db,self.run_id)
                    if runtime['accepted_generation']==self.binding.connection_generation and runtime['observed_json'] is not None:
                        if json.loads(runtime['observed_json'])['applied_seq']<self.sequence:
                            await self.native.verify_initialized(self.binding,self.reference)
                await self.queue.shared_reads.wait_channel_work(seconds=1)
        finally:
            if self.dispatch is not None:await self.dispatch.aclose()


class SearchReaders:
    def __init__(self,startup):self.startup=startup;self.tasks={}

    async def maintain(self):
        from .kaggle_launch_config import load_target_launch
        q=self.startup.config.queue
        while self.startup.running:
            with q.connect(write=False) as db:
                runs=db.execute("SELECT id FROM runs WHERE role='reader' AND channel_active=1 "
                    "AND status IN ('starting','ready','draining')").fetchall()
            for row in runs:
                run_id=row['id'];task=self.tasks.get(run_id)
                if task is not None and not task.done():continue
                if task is not None:
                    try:task.result()
                    except asyncio.CancelledError:pass
                    except Exception as error:
                        _LOG.warning('bge_reader_maintenance_failed run_id=%s error_type=%s',run_id,type(error).__name__)
                try:
                    target=load_target_launch(q.path.parent/'bge-launches'/run_id/'target.json')
                    replica=SearchReplica(self.startup,run_id,target)
                    self.tasks[run_id]=asyncio.create_task(replica.run(),name='rkb-search-replica-'+run_id)
                except (OSError,ValueError,SnapshotError) as error:
                    _LOG.warning('bge_reader_configuration_failed run_id=%s error_type=%s',run_id,type(error).__name__)
            for run_id,task in tuple(self.tasks.items()):
                if run_id not in {r['id'] for r in runs}:
                    task.cancel();await asyncio.gather(task,return_exceptions=True);del self.tasks[run_id]
            await asyncio.sleep(self.startup.config.refresh_seconds)

    async def aclose(self):
        for task in self.tasks.values():task.cancel()
        await asyncio.gather(*self.tasks.values(),return_exceptions=True)
        self.tasks.clear()
