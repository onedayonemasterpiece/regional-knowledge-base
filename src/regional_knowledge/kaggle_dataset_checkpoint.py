"""Work-cycle checkpoints through the existing native capture and Dataset owner."""
from __future__ import annotations

import asyncio
import json
import logging
import secrets
import time
from contextlib import asynccontextmanager

from .dataset_recovery_store import DatasetRecoveryStore
from .kaggle_dataset_base import DatasetCheckpoint, DatasetFile
from .kaggle_dataset_seed import SourceDatasetSeed, DatasetSeedConfig
from .kaggle_pg_snapshot_native import BlobRef, SnapshotError, encode, sha
from .recovery_journal import ObjectRef

_LOG=logging.getLogger(__name__)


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
        with self.queue.connect(write=False) as db:
            keys=[r[0] for r in db.execute("SELECT operation_key FROM rkb_control_operations WHERE sequence<=? "
                "AND seal_state='ACCEPTED' AND apply_state IN ('APPLIED','REJECTED_PRECONDITION') "
                "AND outcome_state='NOT_SENT' ORDER BY sequence LIMIT ?",
                (proof.applied_sequence,self.startup.restorer.physical.limits.max_receipts))]
            staged={r[0] for r in db.execute('SELECT key FROM rkb_dataset_recovery_objects WHERE storage=? '
                'AND key>=? AND key<?',(spool.journal.store.storage_identity,
                spool.journal.prefix+'/outcomes/',spool.journal.prefix+'/outcomes0'))}
        for key in keys:
            if spool.journal.prefix+'/outcomes/'+sha(key.encode()) in staged:continue
            entry=await spool.get(key)
            if entry.accepted is None or entry.apply_receipt is None:
                raise SnapshotError('dataset_checkpoint_exact_native_outcome_required')
            from .recovery_journal import JournalUnknown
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

    async def _journal_control(self):
        return await asyncio.to_thread(self.startup.config.spool.journal.store.export_control)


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
    def __init__(self,startup,*,interval_seconds=1800,quiet_seconds=900,clock=time.monotonic,wall_clock=time.time):
        self.startup=startup;self.store=startup.config.spool.journal.store
        if (type(self.store) is not DatasetRecoveryStore or not 1<=interval_seconds<=3600
                or type(quiet_seconds) is not int or not 1<=quiet_seconds<=3600):
            raise TypeError('existing Dataset journal and bounded checkpoint interval required')
        self.interval,self.quiet,self.clock=interval_seconds,quiet_seconds,clock
        self.wall_clock=wall_clock
        self.dirty_since=None;self.last_sequence=None;self.last_change=self.clock()
        self.last_control=None;self._refresh_lock=asyncio.Lock()
        self._task=None;self._task_binding=None;self._force_after=False
        with startup.config.queue.connect() as db:
            db.execute('''CREATE TABLE IF NOT EXISTS rkb_dataset_seed(
                operation_key TEXT PRIMARY KEY,provider_ref TEXT NOT NULL,
                state TEXT NOT NULL,package_json TEXT,version INTEGER)''')

    def _versions(self):
        result={key:value for key,value in self.startup.config.source_restore.versions.items()
            if key in ('server_version_num','pgvector_version','postgis_version','model_sha256','tokenizer_sha256','protocol_version')}
        database=self.startup.config.history_adapter.database
        result.update(schema_version=self.startup.history.schema_version)
        return result

    async def _capture_verify(self,binding,operation,latest,*,schema=False):
        started=time.monotonic()
        operation_hash=sha(operation.encode())[:16]
        startup=self.startup;spool=startup.config.spool;queue=startup.config.queue
        _LOG.info('dataset_checkpoint_capture_verify_start provider_ref=%s operation_hash=%s run_id=%s '
            'saved_version=%s saved_sequence=%s schema=%s',
            self.store.publisher.ref,operation_hash,getattr(binding,'run_id',None),
            latest.dataset_version,latest.base_sequence,schema)
        capture=_SchemaCycleCapture if schema else _WorkCycleCapture
        batch=capture(startup,DatasetSeedConfig(self.store.publisher.ref,operation,self._versions()),
            self.store.publisher)
        publication_started=time.monotonic()
        try:
            version=await batch.capture_once(binding)
        except Exception as exc:
            _LOG.warning('dataset_checkpoint_publication_failed provider_ref=%s operation_hash=%s '
                'stage=seed_capture error_type=%s elapsed_ms=%.3f',
                self.store.publisher.ref,operation_hash,type(exc).__name__,
                (time.monotonic()-publication_started)*1000)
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
            files['journal-control.json'])
        _LOG.info('dataset_checkpoint_dataset_published provider_ref=%s operation_hash=%s version=%s '
            'base_sequence=%s archive_bytes=%s archive_sha256_prefix=%s file_count=%s total_bytes=%s '
            'publication_elapsed_ms=%.3f saved_pointer_unchanged=true',
            self.store.publisher.ref,operation_hash,version,checkpoint.base_sequence,
            checkpoint.archive.size,checkpoint.archive.sha256[:16],len(files),
            sum(item.size for item in files.values()),(time.monotonic()-publication_started)*1000)
        batch.tickets.download_checkpoint=checkpoint
        bridge=startup.restorer.dispatch;bridge.snapshot_tickets=batch.tickets
        archive=checkpoint.archive;operation_ref=archive.name.removeprefix('pg-').removesuffix('.blob')
        blob=BlobRef('dataset-blobs/'+operation_ref+'/'+archive.name,archive.size,archive.sha256,
            'kaggle-dataset:'+str(version))
        readback_started=time.monotonic()
        _LOG.info('dataset_checkpoint_archive_readback_start provider_ref=%s operation_hash=%s version=%s '
            'base_sequence=%s archive_bytes=%s archive_sha256_prefix=%s',
            self.store.publisher.ref,operation_hash,version,checkpoint.base_sequence,
            archive.size,archive.sha256[:16])
        try:
            observed=await bridge.request(binding,'dataset_verify',dict(checkpoint=checkpoint.wire(),blob=blob.__dict__),
                operation_key=sha(encode([operation,'readback',secrets.token_hex(24)])))
        except Exception as exc:
            _LOG.warning('dataset_checkpoint_archive_readback_failed provider_ref=%s operation_hash=%s '
                'version=%s error_type=%s elapsed_ms=%.3f',
                self.store.publisher.ref,operation_hash,version,type(exc).__name__,
                (time.monotonic()-readback_started)*1000)
            raise
        expected=dict(dataset_ref=checkpoint.owner_slug+'/'+checkpoint.dataset_slug,
            dataset_version=checkpoint.dataset_version,base_sequence=checkpoint.base_sequence,
            archive_sha256=checkpoint.archive.sha256,archive_size=checkpoint.archive.size)
        readback_matches=observed==expected
        receipt_keys=','.join(sorted(observed)) if isinstance(observed,dict) else 'non_object'
        _LOG.info('dataset_checkpoint_archive_readback_complete provider_ref=%s operation_hash=%s version=%s '
            'base_sequence=%s receipt_keys=%s exact_receipt_match=%s elapsed_ms=%.3f',
            self.store.publisher.ref,operation_hash,version,checkpoint.base_sequence,
            receipt_keys,readback_matches,(time.monotonic()-readback_started)*1000)
        manifest_ref=ObjectRef(spool.journal.prefix+'/snapshots/manifests/'+checkpoint.manifest.sha256,
            checkpoint.manifest.sha256,checkpoint.manifest.size,checkpoint.base_sequence)
        _LOG.info('dataset_checkpoint_capture_verify_complete provider_ref=%s operation_hash=%s version=%s '
            'base_sequence=%s total_elapsed_ms=%.3f',
            self.store.publisher.ref,operation_hash,version,checkpoint.base_sequence,
            (time.monotonic()-started)*1000)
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
                latest=self.store.latest_checkpoint
                reason=(exc.args[1] if type(exc) is CheckpointPending and len(exc.args)>1
                    and type(exc.args[1]) is str else '')
                _LOG.warning('target_dataset_checkpoint state=pending reason=%s failure_type=%s cause_type=%s '
                    'provider_ref=%s run_id=%s saved_version=%s saved_sequence=%s',
                    reason or type(exc).__name__,type(exc).__name__,type(exc.__cause__).__name__,
                    self.store.publisher.ref,getattr(binding,'run_id',None),
                    latest.dataset_version,latest.base_sequence)
            if self._force_after and not planned_stop:
                try:
                    await self.refresh(binding,planned_stop=True)
                except asyncio.CancelledError:raise
                except Exception as exc:
                    latest=self.store.latest_checkpoint
                    reason=(exc.args[1] if type(exc) is CheckpointPending and len(exc.args)>1
                        and type(exc.args[1]) is str else '')
                    _LOG.warning('target_dataset_checkpoint state=pending reason=%s failure_type=%s cause_type=%s '
                        'provider_ref=%s run_id=%s saved_version=%s saved_sequence=%s',
                        reason or type(exc).__name__,type(exc).__name__,type(exc.__cause__).__name__,
                        self.store.publisher.ref,getattr(binding,'run_id',None),
                        latest.dataset_version,latest.base_sequence)
        finally:
            self._force_after=False

    async def before_stop(self,binding):
        """Wait for the one existing in-flight checkpoint, then force if current.

        The caller applies the remaining nine-hour run budget. A retired owner
        never starts a new publication; it may only await its retained task.
        """
        task=self._task
        if task is not None and not task.done():
            self._force_after=True
            await task
        if not self.startup.checkpoint_binding_current(binding):
            raise CheckpointPending('dataset_checkpoint_writer_changed')
        async with self._refresh_lock:
            return await self._refresh(binding,planned_stop=True)

    async def aclose(self):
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
                for pin in (latest.manifest,latest.control,latest.journal,latest.archive):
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

    async def _refresh(self,binding,*,planned_stop=False):
        startup=self.startup;spool=startup.config.spool;queue=startup.config.queue
        latest=self.store.latest_checkpoint;proof=startup.coverage
        if await self._prune_verified(binding,latest,pending_only=True):return True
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
            promote_started=time.monotonic()
            operation_hash=sha(operation.encode())[:16]
            _LOG.info('dataset_checkpoint_promote_start provider_ref=%s operation_hash=%s version=%s '
                'base_sequence=%s archive_sha256_prefix=%s',
                self.store.publisher.ref,operation_hash,version,checkpoint.base_sequence,
                checkpoint.archive.sha256[:16])
            try:
                await asyncio.to_thread(self.store.promote,checkpoint,observed,manifest_ref=manifest_ref,
                    current=lambda:startup.checkpoint_binding_current(binding))
            except Exception as exc:
                _LOG.warning('dataset_checkpoint_promote_failed provider_ref=%s operation_hash=%s '
                    'version=%s base_sequence=%s error_type=%s elapsed_ms=%.3f',
                    self.store.publisher.ref,operation_hash,version,checkpoint.base_sequence,
                    type(exc).__name__,(time.monotonic()-promote_started)*1000)
                raise
            _LOG.info('dataset_checkpoint_promote_complete provider_ref=%s operation_hash=%s version=%s '
                'base_sequence=%s elapsed_ms=%.3f pointer_verified=true',
                self.store.publisher.ref,operation_hash,version,checkpoint.base_sequence,
                (time.monotonic()-promote_started)*1000)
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
