"""Work-cycle checkpoints through the existing native capture and Dataset owner."""
from __future__ import annotations

import asyncio
import json
import logging
import re
import secrets
import time
from contextlib import asynccontextmanager

from .dataset_recovery_store import DatasetRecoveryStore
from .kaggle_dataset_base import DatasetCheckpoint, DatasetFile
from .kaggle_dataset_seed import SourceDatasetSeed, DatasetSeedConfig
from .kaggle_pg_snapshot_native import BlobRef, SnapshotError, encode, sha
from .recovery_journal import ObjectRef

_LOG=logging.getLogger(__name__)


def _checkpoint_error_context(exc):
    """Return bounded, non-secret traceback details for an owner retry log."""
    target = exc
    # CheckpointPending deliberately wraps capture/preflight failures. Inspect
    # the deepest explicit cause so a wrapped AttributeError remains actionable.
    for _ in range(4):
        cause = target.__cause__
        if cause is None:
            break
        target = cause
    attribute = None
    owner_type = None
    if isinstance(target, AttributeError):
        candidate = getattr(target, 'name', None)
        if isinstance(candidate, str) and re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,80}', candidate):
            attribute = candidate
        owner_type = type(getattr(target, 'obj', None)).__name__
    frames = []
    tb = target.__traceback__
    while tb is not None:
        code = tb.tb_frame.f_code
        filename = code.co_filename.rsplit('/', 1)[-1]
        frames.append(f'{filename}:{tb.tb_lineno}:{code.co_name}')
        tb = tb.tb_next
    return attribute or '-', owner_type or '-', ';'.join(frames[-6:]) or '-'


def _checkpoint_failure_details(exc):
    """Return bounded, non-secret exception and stable failure-code details."""
    target = exc
    chain = []
    for _ in range(4):
        chain.append(type(target).__name__)
        cause = target.__cause__
        if cause is None:
            break
        target = cause
    raw = target.args[0] if len(target.args) == 1 and type(target.args[0]) is str else ''
    code = raw if re.fullmatch(r'[a-z0-9_]{1,100}', raw) else 'unavailable'
    return type(target).__name__, code, '>'.join(chain[-4:])


def _checkpoint_log_id(value):
    """Allow only bounded identifier-shaped runtime provenance in logs."""
    if type(value) not in (str, int):
        return 'unknown'
    rendered = str(value)
    return rendered if re.fullmatch(r'[A-Za-z0-9_.:-]{1,100}', rendered) else 'unknown'


class CheckpointPending(Exception):
    """Capture/verify/promotion stopped before the pointer moved.

    Nothing in the spool or the verified read prefix changed, so the current
    read coverage stays valid; the checkpoint retries on a later refresh.
    """


class _WorkCycleCapture(SourceDatasetSeed):
    concurrent_capture=True

    def binding_current(self,binding):
        return self.startup.checkpoint_binding_current(binding)

    @asynccontextmanager
    async def prefix_guard(self,binding):
        async with self.startup.config.spool._lock:
            if not self.startup.checkpoint_binding_current(binding):
                raise SnapshotError('dataset_checkpoint_writer_changed')
            yield

    @asynccontextmanager
    async def capture_guard(self,binding):
        """Do not hold source-intake admission across a large Dataset upload.

        Native PG backup has its own consistent WAL image. The existing exact
        applied-prefix, history-head, owner and Dataset readback checks still
        reject a moving/incomplete checkpoint; they must never be bypassed to
        turn an in-flight APPLIED packet into an invented Saved receipt.
        """
        if not self.startup.checkpoint_binding_current(binding):
            raise SnapshotError('dataset_checkpoint_writer_changed')
        yield
        if not self.startup.checkpoint_binding_current(binding):
            raise SnapshotError('dataset_checkpoint_writer_changed')

    async def _prepare_prefix(self,proof):
        if proof is None:return
        spool=self.startup.config.spool
        limit=self.startup.restorer.physical.limits.max_receipts
        with self.queue.connect(write=False) as db:
            unknown=[r[0] for r in db.execute("SELECT operation_key FROM rkb_control_operations WHERE sequence<=? "
                "AND seal_state='ACCEPTED' AND apply_state IN ('APPLIED','REJECTED_PRECONDITION') "
                "AND outcome_state='SENT_UNKNOWN' ORDER BY sequence LIMIT ?",
                (proof.applied_sequence,limit))]
        from .recovery_journal import JournalUnknown
        # A lost outcome-publication ACK is not a new domain operation. Reconcile
        # its exact retained apply receipt through the existing publisher before
        # the prefix gate rejects SENT_UNKNOWN. DatasetRecoveryStore reports an
        # un-covered local object as pending; publish_outcome converts that exact
        # state to NOT_SENT so the ordinary materialization below can include it.
        for key in unknown:
            try:
                await spool.publish_outcome(key,writer_generation=self.startup.config.writer_generation)
            except JournalUnknown as exc:
                if exc.args!=('outcome_pending_dataset_checkpoint',):raise
        with self.queue.connect(write=False) as db:
            keys=[r[0] for r in db.execute("SELECT operation_key FROM rkb_control_operations WHERE sequence<=? "
                "AND seal_state='ACCEPTED' AND apply_state IN ('APPLIED','REJECTED_PRECONDITION') "
                "AND outcome_state='NOT_SENT' ORDER BY sequence LIMIT ?",
                (proof.applied_sequence,limit))]
            staged={r[0] for r in db.execute('SELECT key FROM rkb_dataset_recovery_objects WHERE storage=? '
                'AND key>=? AND key<?',(spool.journal.store.storage_identity,
                spool.journal.prefix+'/outcomes/',spool.journal.prefix+'/outcomes0'))}
        for key in keys:
            if spool.journal.prefix+'/outcomes/'+sha(key.encode()) in staged:continue
            entry=await spool.get(key)
            if entry.accepted is None or entry.apply_receipt is None:
                raise SnapshotError('dataset_checkpoint_exact_native_outcome_required')
            try:
                await spool.journal.record_outcome(entry.accepted,command=entry.command,
                    database_generation=entry.database_generation,outcome=entry.apply_receipt.outcome,
                    writer_generation=self.startup.config.writer_generation)
            except JournalUnknown as exc:
                if exc.args!=('outcome_pending_dataset_checkpoint',):raise

    def _prefix_ready(self,proof):
        if (proof is None or not proof.current() or proof.accepted_sequence!=proof.applied_sequence
                or proof.accepted_sequence!=self.startup.config.spool._source_covered_sequence):return False
        with self.queue.connect(write=False) as db:
            # Every accepted operation must have its exact native receipt. A
            # locally committed outcome remains pending until publication.
            unknown=db.execute("SELECT 1 FROM rkb_control_operations WHERE sequence<=? AND "
                "(seal_state<>'ACCEPTED' OR apply_state NOT IN ('APPLIED','REJECTED_PRECONDITION') "
                "OR outcome_state='SENT_UNKNOWN') LIMIT 1",(proof.applied_sequence,)).fetchone()
            if unknown is not None:return False
            rows=db.execute("SELECT operation_key,sequence,outcome_sha256 FROM rkb_control_operations "
                "WHERE sequence<=? AND outcome_state='NOT_SENT'",(proof.applied_sequence,)).fetchall()
            store=self.startup.config.spool.journal.store
            for row in rows:
                key=self.startup.config.spool.journal.prefix+'/outcomes/'+sha(row['operation_key'].encode())
                obj=db.execute('SELECT data FROM rkb_dataset_recovery_objects WHERE storage=? AND key=?',
                    (store.storage_identity,key)).fetchone()
                if obj is None:return False
                value=json.loads(obj['data'])
                if (value.get('operation_key'),value.get('sequence'),value.get('outcome_sha256'))!=(
                        row['operation_key'],row['sequence'],row['outcome_sha256']):return False
        return True

    def _control(self,physical,proof):
        with self.queue.connect(write=False) as db:
            rows=db.execute('SELECT source_id,sequence,command_sha256,restriction,pending,unknown '
                'FROM rkb_control_source_heads ORDER BY source_id LIMIT ?',
                (physical.limits.max_receipts+1,)).fetchall()
        # _prefix_ready checks immutable operation states under prefix_guard;
        # a cached source head can still carry UNKNOWN after its apply settled.
        if len(rows)>physical.limits.max_receipts:
            raise SnapshotError('dataset_checkpoint_source_control_unsettled')
        history=self.startup.history
        # Only this immutable future checkpoint describes the captured prefix
        # as settled. Live control state is promoted after native readback.
        data=encode(dict(codec='rkb.source-base-control.v1',stream=physical.journal.stream,
            database_generation=proof.database_generation,sequence=proof.applied_sequence,
            journal_head=proof.head.reference.wire() if proof.head else None,
            schema_version=history.schema_version,
            registry_sha256=history.registry_hash,routes=sorted(history.routes),
            heads=[list(row[:4])+[0,0] for row in rows]))
        if len(data)>physical.limits.max_control_bytes:raise SnapshotError('dataset_checkpoint_control_budget')
        return data

    async def _capture(self,physical,bridge,binding,sequence):
        from .kaggle_recovery_dispatch import WssSnapshotPhases
        native=WssSnapshotPhases(bridge,
            operation_key=sha(encode([self.config.operation_key,bridge.identity])))
        return await native.capture(binding,versions=dict(self.config.versions),expected_sequence=sequence)

    def _journal_base_version(self):
        store=self.startup.config.spool.journal.store
        return getattr(self,'_journal_next_base_version',store.latest_checkpoint.journal_baseline_version)

    def _journal_publications(self, prepared):
        from .kaggle_dataset_publisher import DatasetUpload
        from .kaggle_dataset_seed import PreparedControlFile
        store=self.startup.config.spool.journal.store
        latest=store.latest_checkpoint
        base_version=latest.journal_baseline_version
        self._journal_next_base_version=base_version
        with self.queue.connect(write=False) as db:
            row=db.execute("SELECT package_json FROM rkb_dataset_seed WHERE provider_ref=? "
                "AND version=? AND state IN ('verified','published') ORDER BY rowid DESC LIMIT 1",
                (store.publisher.ref,base_version)).fetchone()
        if row is None:
            # A fresh DevCoveer host has the Dataset bytes but not the old
            # upload grant. Rebase once from the restored local SQLite journal;
            # ordinary same-host checkpoints continue to reuse the baseline.
            if isinstance(prepared,PreparedControlFile):
                prepared.close()
            self._journal_next_base_version=None
            return [('journal-control.json',store.prepare_control())]
        if not row['package_json']:
            raise SnapshotError('dataset_checkpoint_journal_baseline_package_missing')
        package=json.loads(row['package_json'])
        entries=[item for item in package.get('files',[]) if item.get('name')=='journal-control.json']
        if len(entries)!=1:
            raise SnapshotError('dataset_checkpoint_journal_baseline_pin_missing')
        baseline=DatasetUpload(**entries[0])
        if (baseline.name,baseline.size,baseline.sha256)!=(
                latest.journal.name,latest.journal.size,latest.journal.sha256):
            raise SnapshotError('dataset_checkpoint_journal_baseline_pin_changed')
        return [('journal-control.json',baseline),('journal-delta.json',prepared)]

    async def _journal_control(self):
        store=self.startup.config.spool.journal.store
        return await asyncio.to_thread(store.prepare_control,
            base_version=store.latest_checkpoint.journal_baseline_version)


class _SchemaCycleCapture(_WorkCycleCapture):
    @asynccontextmanager
    async def capture_guard(self,binding):
        # The durable schema barrier already excludes intake AND dispatch;
        # retain the small spool lock only to validate that exclusion. Holding
        # it during basebackup/provider upload would prevent history renewal
        # and expire read coverage while an otherwise healthy search serves.
        async with self.startup.config.spool._lock:
            self._current_barrier(binding)
        yield
        self._current_barrier(binding)

    def _current_barrier(self,binding):
        owner=self.startup.schema_migrations
        if (owner.pending() is None or owner.writes_allowed()
                or not self.startup.binding_current(binding)):
            raise SnapshotError('migration_checkpoint_write_barrier_changed')

    def _prefix_ready(self,proof):
        # Read maintenance can renew the capability for the SAME immutable
        # prefix during capture. Native capture still proves exact versions,
        # generation, cursor and writer before any publication is promoted.
        current=self.startup.coverage
        if (proof is None or current is None
                or (current.database_generation,current.applied_sequence,current.accepted_sequence)
                !=(proof.database_generation,proof.applied_sequence,proof.accepted_sequence)):
            return False
        return super()._prefix_ready(current)


class SourceDatasetCheckpoints:
    MAX_OLD_VERSIONS = 3
    def __init__(self,startup,*,interval_seconds=1800,quiet_seconds=900,timer_tick_seconds=60,
                 clock=time.monotonic,wall_clock=time.time):
        self.startup=startup;self.queue=startup.config.queue;self.store=startup.config.spool.journal.store
        if (type(self.store) is not DatasetRecoveryStore or not 1<=interval_seconds<=3600
                or type(quiet_seconds) is not int or not 1<=quiet_seconds<=3600
                or type(timer_tick_seconds) is not int or not 1<=timer_tick_seconds<=300):
            raise TypeError('existing Dataset journal and bounded checkpoint interval required')
        self.interval,self.quiet,self.clock=interval_seconds,quiet_seconds,clock
        self.timer_tick_seconds=timer_tick_seconds
        self.wall_clock=wall_clock
        self.dirty_since=None;self.last_sequence=None;self.last_change=self.clock()
        self.last_control=None;self._refresh_lock=asyncio.Lock()
        self._task=None;self._task_binding=None;self._force_after=False
        self._timer_task=None;self._timer_stopping=False
        with startup.config.queue.connect() as db:
            db.execute('''CREATE TABLE IF NOT EXISTS rkb_dataset_seed(
                operation_key TEXT PRIMARY KEY,provider_ref TEXT NOT NULL,
                state TEXT NOT NULL,package_json TEXT,version INTEGER)''')

    def start_timer(self,binding=None):
        """Arm the timer once the target runtime has a current writer binding."""
        if self._timer_stopping:
            return False
        if self._timer_task is not None and not self._timer_task.done():
            return False
        binding=binding if binding is not None else getattr(self.startup,'binding',None)
        if binding is None or not self.startup.checkpoint_binding_current(binding):
            return False
        self._timer_task=asyncio.create_task(self._timer_loop(),name='rkb-dataset-checkpoint-timer')
        _LOG.info('dataset_checkpoint_timer state=armed tick_seconds=%s interval_seconds=%s '
            'quiet_seconds=%s run_id=%s',self.timer_tick_seconds,self.interval,self.quiet,
            _checkpoint_log_id(getattr(binding,'run_id',None)))
        return True

    async def _timer_loop(self):
        """Poll the current target binding; no external controller tick is needed."""
        try:
            while True:
                await asyncio.sleep(self.timer_tick_seconds)
                if (self._timer_stopping or getattr(self.startup,'closed',False)
                        or not getattr(self.startup,'running',True)):
                    return
                binding=getattr(self.startup,'binding',None)
                if binding is None:
                    continue
                try:
                    current=self.startup.checkpoint_binding_current(binding)
                except Exception:
                    current=False
                if not current:
                    continue
                # kick() is the existing single-flight executor. A busy/UNKNOWN
                # capture is left in place and retried on a later timer tick.
                if self.kick(binding):
                    _LOG.info('dataset_checkpoint_timer state=tick run_id=%s',
                        _checkpoint_log_id(getattr(binding,'run_id',None)))
        except asyncio.CancelledError:
            raise

    async def stop_timer(self):
        """Disarm cadence before STOP; an in-flight save is handled separately."""
        self._timer_stopping=True
        task=self._timer_task
        self._timer_task=None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    def _versions(self):
        result={key:value for key,value in self.startup.config.source_restore.versions.items()
            if key in ('server_version_num','pgvector_version','postgis_version','model_sha256','tokenizer_sha256','protocol_version')}
        database=self.startup.config.history_adapter.database
        result.update(schema_version=self.startup.history.schema_version)
        return result

    async def _capture_verify(self,binding,operation,latest,*,schema=False):
        startup=self.startup;spool=startup.config.spool;queue=startup.config.queue
        capture=_SchemaCycleCapture if schema else _WorkCycleCapture
        batch=capture(startup,DatasetSeedConfig(self.store.publisher.ref,operation,self._versions()),
            self.store.publisher)
        try:
            version=await batch.capture_once(binding)
        except Exception as exc:
            root_type, failure_code, exception_chain = _checkpoint_failure_details(exc)
            _LOG.warning(
                'dataset_checkpoint_capture state=pending phase=capture_once error_type=%s '
                'root_type=%s failure_code=%s exception_chain=%s operation_hash=%s '
                'run_id=%s runtime_incarnation=%s connection_generation=%s '
                'database_generation=%s provider_version=%s',
                type(exc).__name__, root_type, failure_code, exception_chain,
                sha(operation.encode('utf-8')),
                _checkpoint_log_id(getattr(binding, 'run_id', None)),
                _checkpoint_log_id(getattr(binding, 'runtime_incarnation', None)),
                _checkpoint_log_id(getattr(binding, 'connection_generation', None)),
                _checkpoint_log_id(getattr(binding, 'database_generation', None)),
                _checkpoint_log_id(getattr(binding, 'provider_version', None)),
            )
            raise
        with queue.connect(write=False) as db:
            row=db.execute('SELECT package_json FROM rkb_dataset_seed WHERE operation_key=?',(operation,)).fetchone()
        package=json.loads(row['package_json']);files={f['name']:DatasetFile(f['name'],f['size'],f['sha256'])
            for f in package['files']}
        archives=[f for f in files.values() if f.name.startswith('pg-') and f.name.endswith('.blob')]
        if operation.startswith('dataset-prune:'):
            archives=[f for f in archives if f.name==latest.archive.name]
        if len(archives)!=1:raise SnapshotError('dataset_checkpoint_archive_ambiguous')
        checkpoint=DatasetCheckpoint(latest.owner_slug,latest.dataset_slug,version,package['database_generation'],
            package['base_sequence'],files['base-manifest.json'],archives[0],files['source-control.json'],
            files['journal-control.json'],files.get('journal-delta.json'),package.get('journal_base_version'))
        batch.tickets.download_checkpoint=checkpoint
        bridge=startup.restorer.dispatch;bridge.snapshot_tickets=batch.tickets
        archive=checkpoint.archive;operation_ref=archive.name.removeprefix('pg-').removesuffix('.blob')
        blob=BlobRef('dataset-blobs/'+operation_ref+'/'+archive.name,archive.size,archive.sha256,
            'kaggle-dataset:'+str(version))
        observed=await bridge.request(binding,'dataset_verify',dict(checkpoint=checkpoint.wire(),blob=blob.__dict__),
            operation_key=sha(encode([operation,'readback',secrets.token_hex(24)])))
        manifest_ref=ObjectRef(spool.journal.prefix+'/snapshots/manifests/'+checkpoint.manifest.sha256,
            checkpoint.manifest.sha256,checkpoint.manifest.size,checkpoint.base_sequence)
        return checkpoint,observed,manifest_ref,version

    async def refresh(self,binding,*,planned_stop=False):
        """Checkpoint pending work; True retains the did-publish contract."""
        # The existing refresh owner may be called by shutdown and maintenance
        # concurrently. A second caller never starts another capture.
        if self._refresh_lock.locked():return False
        async with self._refresh_lock:
            result=await self._refresh(binding,planned_stop=planned_stop)
            # Retirement follows the already verified Saved pointer, including quiet ticks.
            from .control_spool import ControlSpool
            if isinstance(self.startup.config.spool,ControlSpool):
                try:await self.startup.config.spool.retire_raw()
                except Exception as exc:
                    _LOG.warning('control_raw_retirement_deferred base_sequence=%s error_type=%s',
                        self.store.latest_checkpoint.base_sequence,type(exc).__name__)
            return result

    @property
    def saved_seq(self):
        """Only the native-readback-verified Dataset pointer, never PG APPLIED."""
        return self.store.latest_checkpoint.base_sequence

    def kick(self,binding,*,planned_stop=False):
        """Use the existing maintenance cycle; one nonblocking capture at a time."""
        if self._task is not None and not self._task.done():
            self._force_after = self._force_after or planned_stop
            return False
        self._force_after=False
        self._task_binding=binding
        self._task=asyncio.create_task(self._background(binding,planned_stop=planned_stop),
            name='rkb-dataset-work-cycle-checkpoint')
        return True

    async def _background(self,binding,*,planned_stop):
        try:
            try:
                await self.refresh(binding,planned_stop=planned_stop)
            except asyncio.CancelledError:raise
            except Exception as exc:
                attribute, owner_type, trace = _checkpoint_error_context(exc)
                _LOG.warning('target_dataset_checkpoint state=pending reason=%s cause_type=%s '
                    'missing_attribute=%s attribute_owner=%s trace=%s',
                    type(exc).__name__,type(exc.__cause__).__name__,attribute,owner_type,trace)
            if self._force_after and not planned_stop:
                try:
                    await self.refresh(binding,planned_stop=True)
                except asyncio.CancelledError:raise
                except Exception as exc:
                    attribute, owner_type, trace = _checkpoint_error_context(exc)
                    _LOG.warning('target_dataset_checkpoint state=pending reason=%s cause_type=%s '
                        'missing_attribute=%s attribute_owner=%s trace=%s',
                        type(exc).__name__,type(exc.__cause__).__name__,attribute,owner_type,trace)
        finally:
            self._force_after=False

    async def before_stop(self,binding):
        """Wait for the one existing in-flight checkpoint, then force if current.

        The caller applies the remaining nine-hour run budget. A retired owner
        never starts a new publication; it may only await its retained task.
        """
        await self.stop_timer()
        task=self._task
        if task is not None and not task.done():
            self._force_after=True
            await task
        if not self.startup.checkpoint_binding_current(binding):
            raise CheckpointPending('dataset_checkpoint_writer_changed')
        async with self._refresh_lock:
            return await self._refresh(binding,planned_stop=True)

    async def aclose(self):
        await self.stop_timer()
        task=self._task
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def checkpoint_schema(self,binding,*,schema_version,operation_key,expected_sequence):
        """Immediate forced checkpoint, including unchanged journal sequences.

        The schema owner keeps its durable write barrier across this entire
        call and only releases it after the existing native archive readback
        and Dataset pointer promotion. Ordinary timed checkpoints cannot
        interleave. The operation key survives lost publication responses.
        """
        async with self._refresh_lock:
            await self._prune_verified(binding,self.store.latest_checkpoint,pending_only=True)
            if self._versions().get('schema_version')!=schema_version:
                # Deliberately unavailable until PR-2's version-based native
                # capture is installed. Never label a legacy hash-pinned base
                # as a checkpoint for an unobserved integer schema version.
                raise SnapshotError('migration_checkpoint_schema_version_unavailable')
            proof=self.startup.coverage
            if (proof is None or not proof.current() or proof.applied_sequence!=expected_sequence
                    or proof.accepted_sequence!=expected_sequence
                    or not self.startup.binding_current(binding)):
                raise SnapshotError('migration_checkpoint_prefix_changed')
            checkpoint,observed,manifest_ref,version=await self._capture_verify(
                binding,operation_key,self.store.latest_checkpoint,schema=True)
            if checkpoint.base_sequence!=expected_sequence:
                raise SnapshotError('migration_checkpoint_sequence_changed')
            await asyncio.to_thread(self.store.promote,checkpoint,observed,manifest_ref=manifest_ref,
                current=lambda:self.startup.binding_current(binding))
            with self.startup.config.queue.connect() as db:
                db.execute("UPDATE rkb_dataset_seed SET state='verified' WHERE operation_key=? AND version=?",
                    (operation_key,version))
            _LOG.info('schema_checkpoint_verified schema_version=%s dataset_version=%s base_sequence=%s',
                schema_version,version,expected_sequence)
            await self._prune_verified(binding,checkpoint)
            return self.store.latest_checkpoint

    def _retain_queued_archives(self,db,package):
        from .kaggle_launch_config import queued_checkpoints
        for run_id,checkpoint in queued_checkpoints(self.startup.config.queue,db):
            if any(f['name']==checkpoint.archive.name for f in package['files']):continue
            source=db.execute("SELECT package_json FROM rkb_dataset_seed WHERE provider_ref=? "
                "AND version=? AND state='verified'",(self.store.publisher.ref,checkpoint.dataset_version)).fetchone()
            if source is None:raise CheckpointPending('dataset_queued_input_unverified')
            archive=next(f for f in json.loads(source[0])['files'] if f['name']==checkpoint.archive.name)
            if (archive['size'],archive['sha256'])!=(checkpoint.archive.size,checkpoint.archive.sha256):
                raise CheckpointPending('dataset_queued_input_changed')
            package['files'].append(archive)
            _LOG.info('dataset_queued_archive_retained run_id=%s input_version=%s',run_id,checkpoint.dataset_version)

    async def _prune_verified(self,binding,latest,*,pending_only=False):
        """Reuse a verified package; an unknown destructive request owns this publisher."""
        with self.startup.config.queue.connect() as db:
            row=db.execute("SELECT * FROM rkb_dataset_seed WHERE provider_ref=? AND operation_key LIKE 'dataset-prune:%' "
                "AND state IN ('pending','publishing','published') ORDER BY rowid LIMIT 1",(self.store.publisher.ref,)).fetchone()
            if row is None:
                if pending_only:return False
                source=db.execute("SELECT * FROM rkb_dataset_seed WHERE provider_ref=? AND version=? AND state='verified'",
                    (self.store.publisher.ref,latest.dataset_version)).fetchone()
                if source is None or source['operation_key'].startswith('dataset-prune:'):return False
                package=json.loads(source['package_json'])
                recent=db.execute("SELECT operation_key,package_json FROM rkb_dataset_seed WHERE state='verified' "
                    "AND provider_ref=? AND version<=? ORDER BY version DESC LIMIT ?",
                    (self.store.publisher.ref,latest.dataset_version,self.MAX_OLD_VERSIONS+1)).fetchall()
                unpruned=0
                for entry in recent:
                    item=json.loads(entry['package_json'])
                    older=db.execute("SELECT package_json FROM rkb_dataset_seed WHERE provider_ref=? AND version=? AND state='verified'",
                        (self.store.publisher.ref,item.get('previous_version'))).fetchone()
                    if entry['operation_key'].startswith('dataset-prune:') or (older and
                            json.loads(older[0]).get('files')==item.get('files')):break
                    unpruned+=1
                # Leave one old-version slot for in-flight provider visibility.
                if unpruned<self.MAX_OLD_VERSIONS-1:return False
                files={f['name']:f for f in package['files']}
                pins=[latest.manifest,latest.control,latest.journal,latest.archive]
                if latest.journal_delta is not None:pins.append(latest.journal_delta)
                for pin in pins:
                    if (files[pin.name]['sha256'],files[pin.name]['size'])!=(pin.sha256,pin.size):
                        raise CheckpointPending('dataset_prune_verified_package_changed')
                operation='dataset-prune:'+sha(encode([self.store.publisher.ref,latest.dataset_version]))
                package['previous_version']=latest.dataset_version
                self._retain_queued_archives(db,package)
                db.execute("INSERT INTO rkb_dataset_seed VALUES(?,?,'pending',?,NULL)",
                    (operation,self.store.publisher.ref,json.dumps(package,separators=(',',':'))))
                row=db.execute('SELECT * FROM rkb_dataset_seed WHERE operation_key=?',(operation,)).fetchone()
            operation=row['operation_key'];package=json.loads(row['package_json'])
        if (package['base_sequence'],package['manifest_sha256'])!=(latest.base_sequence,latest.manifest.sha256):
            raise CheckpointPending('dataset_prune_saved_prefix_changed')
        try:
            if row['state']=='pending':
                from .kaggle_dataset_publisher import DatasetUpload,DatasetPublicationError
                async with self.startup.config.writer_owner(self.startup.config.writer_generation):
                    if not self.startup.checkpoint_binding_current(binding):raise CheckpointPending('dataset_prune_writer_changed')
                    package['previous_version']=await asyncio.to_thread(self.store.publisher.observe)
                    with self.startup.config.queue.connect() as db:
                        db.execute("UPDATE rkb_dataset_seed SET state='publishing',package_json=? WHERE operation_key=?",
                            (json.dumps(package,separators=(',',':')),operation))
                    _LOG.info('dataset_verified_files_prune_requested previous_version=%s archive_uploads=0',package['previous_version'])
                    try:
                        version=await asyncio.to_thread(self.store.publisher.finalize,
                            files=tuple(DatasetUpload(**f) for f in package['files']),operation=operation,
                            previous_version=package['previous_version'],delete_old_versions=True)
                    except DatasetPublicationError as exc:
                        if exc.args==('dataset_publication_predecessor_changed',):
                            # finalize rejected before create: only this known-not-sent
                            # intent may rebind. Unknown submitted requests stay immutable.
                            with self.startup.config.queue.connect() as db:
                                db.execute("UPDATE rkb_dataset_seed SET state='pending' WHERE operation_key=?",(operation,))
                        raise
                    with self.startup.config.queue.connect() as db:
                        db.execute("UPDATE rkb_dataset_seed SET state='published',version=? WHERE operation_key=?",(version,operation))
            checkpoint,observed,manifest_ref,version=await self._capture_verify(binding,operation,latest)
            await asyncio.to_thread(self.store.promote,checkpoint,observed,manifest_ref=manifest_ref,
                current=lambda:self.startup.checkpoint_binding_current(binding))
            with self.startup.config.queue.connect() as db:
                db.execute("UPDATE rkb_dataset_seed SET state='verified' WHERE operation_key=?",(operation,))
            _LOG.info('dataset_verified_files_pruned version=%s base_sequence=%s archive_uploads=0',version,checkpoint.base_sequence)
            return True
        except CheckpointPending:raise
        except Exception as exc:
            raise CheckpointPending(type(exc).__name__) from exc

    async def _resume_older_capture(self,binding,proof):
        """Drain one older native capture by its exact durable WSS operation.

        A capture returns a pending handle while its Kaggle SnapshotIo task
        continues independently. Starting a newer sequence on the next quiet
        tick must not allocate another 9-GB backup while that handle is live.
        Resume the exact accepted recovery job; never mint a replacement key.
        """
        if proof is None or not callable(getattr(proof,'current',None)) or not proof.current():return False
        # A restore facade may not yet be composed during an API-only
        # maintenance restart. Without its dispatch there is no resumable WSS
        # capture to inspect; let the ordinary current-prefix path decide.
        restorer=getattr(self.startup,'restorer',None)
        if restorer is None:return False
        dispatch=getattr(restorer,'dispatch',None)
        if dispatch is None:return False
        identity=getattr(dispatch,'identity',None)
        if not isinstance(identity,tuple) or len(identity)!=3:return False
        actor='maintenance:'+identity[0]
        with self.queue.connect(write=False) as db:
            jobs=db.execute("""SELECT id,state,identity,result,created FROM jobs
                WHERE actor=? AND kind='recovery_phase' AND state IN ('pending','claimed','done')
                AND json_valid(identity) AND json_extract(identity,'$.phase')='capture'
                ORDER BY created,id LIMIT 64""",(actor,)).fetchall()
            seeds=db.execute("""SELECT operation_key FROM rkb_dataset_seed
                WHERE provider_ref=? AND operation_key LIKE 'dataset-checkpoint:%'
                AND state='pending' AND package_json IS NULL ORDER BY rowid LIMIT 128""",
                (self.store.publisher.ref,)).fetchall()
        seed_keys={row['operation_key'] for row in seeds}
        candidates=[]
        for row in jobs:
            try:
                job=json.loads(row['identity'])
                args=job['arguments']
                sequence=args['expected_sequence']
                if (job['phase']!='capture' or type(sequence) is not int or sequence<0
                        or sequence>=proof.applied_sequence
                        or set(args)!={'expected_sequence','versions'}
                        or args['versions']!=self._versions()
                        or (job.get('run_id'),job.get('launch_nonce'),job.get('runtime_incarnation'))!=identity
                        or job.get('request_sha256')!=sha(encode({'phase':'capture','arguments':args}))):
                    continue
                matching_seed=None
                for seed_key in seed_keys:
                    native_operation=sha(encode([seed_key,identity]))
                    expected=sha(encode({'operation':native_operation,'phase':'capture','arguments':args}))
                    if expected==job.get('operation_key'):
                        matching_seed=seed_key;break
                if matching_seed is None:continue
                if row['state']=='done':
                    result=json.loads(row['result']) if row['result'] else {}
                    value=result.get('value') if isinstance(result,dict) else None
                    if (not isinstance(value,dict) or value.get('status')!='pending'
                            or not isinstance(value.get('handle'),str)
                            or len(value['handle'])!=64):
                        continue
                candidates.append((row['created'],matching_seed,job['operation_key'],args,sequence))
            except (KeyError,TypeError,ValueError):
                continue
        if not candidates:return False
        _created,seed_key,operation_key,args,sequence=min(candidates,key=lambda item:item[0])
        try:
            async with asyncio.timeout(20):
                descriptor=await dispatch.request(binding,'capture',args,operation_key=operation_key)
        except asyncio.TimeoutError as exc:
            _LOG.warning('dataset_checkpoint_prior_capture state=pending sequence=%s action=resume_same_operation',sequence)
            raise CheckpointPending('dataset_checkpoint_prior_capture_pending') from exc
        blob=descriptor.get('blob') if isinstance(descriptor,dict) else None
        if (not isinstance(descriptor,dict) or descriptor.get('applied_sequence')!=sequence
                or descriptor.get('database_generation')!=proof.database_generation
                or descriptor.get('writer_generation')!=self.startup.config.writer_generation
                or descriptor.get('versions')!=args['versions']
                or not isinstance(blob,dict) or type(blob.get('size')) is not int or blob['size']<1
                or not isinstance(blob.get('sha256'),str) or len(blob['sha256'])!=64):
            raise CheckpointPending('dataset_checkpoint_prior_capture_receipt_invalid')
        with self.queue.connect() as db:
            changed=db.execute("""UPDATE rkb_dataset_seed SET state='superseded'
                WHERE operation_key=? AND provider_ref=? AND state='pending' AND package_json IS NULL""",
                (seed_key,self.store.publisher.ref)).rowcount
        if changed!=1:raise CheckpointPending('dataset_checkpoint_prior_capture_seed_changed')
        _LOG.info('dataset_checkpoint_prior_capture state=superseded sequence=%s operation_hash=%s',
            sequence,sha(operation_key.encode()))
        return True

    async def _refresh(self,binding,*,planned_stop=False):
        startup=self.startup;spool=startup.config.spool;queue=startup.config.queue
        latest=self.store.latest_checkpoint;proof=startup.coverage
        if await self._prune_verified(binding,latest,pending_only=True):return True
        if await self._resume_older_capture(binding,proof):return False
        with queue.connect(write=False) as db:
            # Resume this prefix without resubmission. An older unknown intent
            # stays intact while a newer accepted prefix gets its own checkpoint.
            retained=db.execute("SELECT operation_key FROM rkb_dataset_seed WHERE provider_ref=? "
                "AND operation_key LIKE 'dataset-checkpoint:%' AND package_json IS NOT NULL "
                "AND state IN ('publishing','published') "
                "AND json_extract(package_json,'$.base_sequence')>=? "
                "AND (state='published' OR json_extract(package_json,'$.base_sequence')>=?) ORDER BY rowid LIMIT 1",
                (self.store.publisher.ref,latest.base_sequence,
                 proof.applied_sequence if proof is not None else latest.base_sequence)).fetchone()
            uncertain=db.execute("SELECT operation_key FROM rkb_dataset_seed WHERE provider_ref=? "
                "AND operation_key LIKE 'dataset-checkpoint:%' AND state='publishing' "
                "AND package_json IS NOT NULL AND json_extract(package_json,'$.base_sequence')>=? "
                "ORDER BY rowid DESC",(self.store.publisher.ref,latest.base_sequence)).fetchall() if retained is None else ()
            meta=db.execute('SELECT sequence FROM rkb_control_spool_meta WHERE id=1').fetchone()
            run_id=getattr(binding,'run_id',None)
            if run_id is not None:
                from .bge_queue import runtime_started
                run=db.execute('SELECT started,ready_at,diagnostics,status FROM runs WHERE id=?',(run_id,)).fetchone()
                # Request BEFORE successor promotion retires this binding.
                # Existing nine-hour planned rotation leaves a finite window
                # for an asynchronous upload, without extending notebook life.
                planned_stop=planned_stop or (run is not None and (
                    run['status']=='draining'
                    or queue.clock()-runtime_started(run)>=9*3600-900))
        for candidate in uncertain:
            if await asyncio.to_thread(self.store.publisher.published_version,
                    operation=candidate['operation_key']) is not None:
                retained=candidate;break
        if retained is None:
            late_outcomes=self.store.pending_outcomes()
            try:control=self.store.pending_control()
            except Exception as exc:raise CheckpointPending(type(exc).__name__) from exc
            if planned_stop and proof is None:
                raise CheckpointPending('dataset_checkpoint_coverage_pending')
            if (proof is None or proof.applied_sequence<latest.base_sequence
                    or proof.applied_sequence==latest.base_sequence and not (late_outcomes or control)):
                self.dirty_since=None;self.last_control=None;return False
            if self.dirty_since is None:
                # API restarts must not grant another full interval. The
                # verified Dataset pointer supplies the version; provider
                # history supplies its existing timestamp, with no new ledger.
                if planned_stop:
                    age=self.interval
                else:
                    try:
                        saved_at=await asyncio.to_thread(self.store.publisher.version_created_at,
                            latest.dataset_version)
                    except Exception as exc:
                        age=self.interval
                        _LOG.warning('dataset_checkpoint_clock_unavailable version=%s action=capture_now error_type=%s',
                            latest.dataset_version,type(exc).__name__)
                    else:
                        age=max(0,self.wall_clock()-saved_at)
                self.dirty_since=self.clock()-age;self.last_change=self.clock()
            if self.last_sequence!=proof.applied_sequence or self.last_control!=control:
                self.last_sequence=proof.applied_sequence;self.last_control=control;self.last_change=self.clock()
            batch_complete=(meta is not None and meta['sequence']==proof.applied_sequence
                and proof.accepted_sequence==proof.applied_sequence)
            # Save at a drained work-cycle boundary, periodically, or before a
            # planned stop. Individual SQL/page operations do not request Saves.
            if not (batch_complete and self.clock()-self.last_change>=self.quiet
                    or planned_stop or self.clock()-self.dirty_since>=self.interval):return False
            operation='dataset-checkpoint:'+sha(encode([self.store.publisher.ref,latest.dataset_version,
                latest.database_generation,proof.applied_sequence]))
        else:operation=retained['operation_key']
        try:
            if not startup.checkpoint_binding_current(binding):raise SnapshotError('dataset_checkpoint_writer_changed')
            checkpoint,observed,manifest_ref,version=await self._capture_verify(binding,operation,latest)
            await asyncio.to_thread(self.store.promote,checkpoint,observed,manifest_ref=manifest_ref,
                current=lambda:startup.checkpoint_binding_current(binding))
        except asyncio.CancelledError:raise
        except Exception as exc:
            with queue.connect(write=False) as db:
                if db.execute("SELECT 1 FROM rkb_dataset_seed WHERE operation_key=? "
                        "AND state='publishing' AND package_json IS NOT NULL",(operation,)).fetchone():
                    self.dirty_since=self.clock()
                elif type(exc) is SnapshotError and exc.args in (('snapshot_io_pending_reconciliation',),('snapshot_capture_rejected',)):
                    self.dirty_since=self.last_change=self.clock()
            raise CheckpointPending(type(exc).__name__,
                exc.args[0] if len(exc.args)==1 and type(exc.args[0]) is str else '') from exc
        with queue.connect(write=False) as db:
            keys=[r[0] for r in db.execute("SELECT operation_key FROM rkb_control_operations WHERE sequence<=? "
                "AND seal_state='ACCEPTED' AND apply_state IN ('APPLIED','REJECTED_PRECONDITION') "
                "AND outcome_state<>'DURABLE' ORDER BY sequence",(checkpoint.base_sequence,))]
        unsettled=0
        for key in keys:
            from .recovery_journal import JournalUnknown
            try:
                await spool.publish_outcome(key,writer_generation=startup.config.writer_generation)
            except JournalUnknown as exc:
                if exc.args!=('outcome_pending_dataset_checkpoint',):raise
                # A legacy checkpoint may predate outcome materialization. Its
                # publication is real, but these bytes need the NEXT version.
                unsettled+=1;continue
        with queue.connect() as db:
            db.execute("UPDATE rkb_dataset_seed SET state='verified' WHERE operation_key=? AND version=?",
                (operation,version))
        self.dirty_since=None
        _LOG.info('dataset_checkpoint_verified provider_ref=%s version=%s base_sequence=%s settled=%s pending_next_checkpoint=%s',
            self.store.publisher.ref,version,checkpoint.base_sequence,len(keys)-unsettled,unsettled)
        await self._prune_verified(binding,checkpoint)
        return True
