"""Explicit controller launch contract and resident target lifecycle.

No provider calls, environment credentials, installation or model fallback.
Independent Stage0 pins remain required; generating source cannot establish them.
"""
from __future__ import annotations

from dataclasses import dataclass
import asyncio
import hashlib
import json
from pathlib import Path
import re

from .kaggle_owned_pg import OwnedDatabase, OwnedPostgres, canonical
from .kaggle_bootstrap import BootstrapUnavailable, PreparedRuntime, prepare_resident_runtime
from .kaggle_database_probe import native_probe_for_schema


def sha(data):
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class TargetLaunchSpec:
    database: OwnedDatabase
    artifact_root: str
    artifacts: tuple[dict, ...]
    dependency_packages: tuple[str, ...]
    dependency_sha256: str
    schema_sha256: str | None = None  # accepted only for old config decoding; never a gate
    stage0_receipt: str = ''
    initialized_receipt: dict | None = None
    min_data_seq: int = 0
    registry_sha256: str | None = None
    stage0: object = None
    native_bundle: object = None
    bootstrap_only: bool = False
    bootstrap_seconds: int = 900
    original_intake: object = None
    recovery: object = None
    dataset_checkpoint: object = None
    telegram_runtime: bool = False
    runtime_role: str = 'writer'

    def __post_init__(self):
        if self.runtime_role not in ('writer','reader'):
            raise ValueError('configured writer or reader role required')
        if self.runtime_role=='reader' and (self.database.mode!='VERIFIED_INITIALIZED' or self.telegram_runtime or self.original_intake is not None):
            raise ValueError('reader requires a restored private copy without Telegram or original ownership')
        object.__setattr__(self,'schema_sha256',None)
        if type(self.database) is not OwnedDatabase:
            raise TypeError('typed owned database required')
        if self.dataset_checkpoint is not None:
            from .kaggle_dataset_base import DatasetCheckpoint
            if (type(self.dataset_checkpoint) is not DatasetCheckpoint
                    or self.database.mode!='VERIFIED_INITIALIZED'
                    or self.dataset_checkpoint.database_generation!=self.database.database_generation):
                raise ValueError('exact Dataset checkpoint for this restored generation required')
        root = Path(self.artifact_root)
        if (not root.is_absolute() or '..' in root.parts or root not in (Path('/kaggle/working'), Path('/kaggle/temp/rkb-artifacts'))
                or not 1 <= len(self.artifacts) <= 96):
            raise ValueError('bounded prepared Kaggle inventory required')
        from .kaggle_bootstrap import PreparedArtifact, REQUIRED_DEPENDENCIES
        from .kaggle_readiness import ArtifactRequirement
        entries = tuple(dict(e) for e in self.artifacts)
        for e in entries:
            PreparedArtifact(ArtifactRequirement(e['name'],e['size'],e['sha256']),e['role'])
        if len({e['name'] for e in entries}) != len(entries):
            raise ValueError('unique prepared inventory required')
        if (not REQUIRED_DEPENDENCIES <= set(self.dependency_packages)
                or len(set(self.dependency_packages)) != len(self.dependency_packages)
                or len(self.dependency_packages)>64
                or not isinstance(self.stage0_receipt,str) or not 1<=len(self.stage0_receipt.encode())<=256
                or type(self.bootstrap_only) is not bool or type(self.bootstrap_seconds) is not int
                or not 30<=self.bootstrap_seconds<=1800
                or (self.bootstrap_only and (self.database.mode!='NEW_EMPTY_GENERATION'
                    or self.dependency_sha256 is not None))
                or (not self.bootstrap_only and any(type(v) is not str or not re.fullmatch('[0-9a-f]{64}',v)
                    for v in (self.dependency_sha256,)))
                or type(self.min_data_seq) is not int or not 0<=self.min_data_seq<2**63):
            raise ValueError('independent Stage0 dependency/schema pins required')
        if self.database.mode == 'VERIFIED_INITIALIZED':
            receipt = self.initialized_receipt
            if receipt is None:
                # A NEW Kaggle process cannot already hold a native receipt
                # for its not-yet-restored PG cluster. Explicit recovery mode
                # registers the scoped WSS owner first and waits for the
                # non-forgeable VerifiedInitializedDatabase capability before
                # creating a reader pool/returning READY. A locally constructed
                # placeholder initialized_receipt must never be invented.
                from .kaggle_recovery_composition import SnapshotRecoveryConfig
                if (type(self.recovery) is not SnapshotRecoveryConfig
                        or self.recovery.drill_empty or self.bootstrap_only):
                    raise ValueError('initialized target without receipt requires exact native restore owner')
            elif (not isinstance(receipt,dict) or receipt.get('database') != self.database.wire()
                    or receipt.get('stage0_receipt') != self.stage0_receipt):
                raise ValueError('exact independently verified initialized binding required')
        elif self.initialized_receipt is not None or self.min_data_seq != 0:
            raise ValueError('fresh generation has no initialized receipt or accepted cursor')
        # Freeze a detached canonical inventory; callers cannot mutate expected pins.
        object.__setattr__(self,'artifacts',tuple(json.loads(canonical(entries))))
        if self.registry_sha256 is not None:
            from .kaggle_current_registry import registry_sha256
            if self.registry_sha256!=registry_sha256():
                raise ValueError('current code registry hash required')
        if self.recovery is not None:
            from .kaggle_recovery_composition import SnapshotRecoveryConfig
            if (type(self.recovery) is not SnapshotRecoveryConfig or self.database.mode not in ('VERIFIED_INITIALIZED','NEW_EMPTY_GENERATION')
                    or self.native_bundle is None or self.stage0 is None or not self.registry_sha256):
                raise ValueError('initialized recovery requires exact native/package/command deployment')
            if self.recovery.drill_empty and self.database.mode!='NEW_EMPTY_GENERATION':
                raise ValueError('empty snapshot drill requires fresh owned database')
            if self.database.mode=='NEW_EMPTY_GENERATION' and (self.recovery.native_uid,self.recovery.native_gid)!=(self.database.uid,self.database.gid):
                raise ValueError('snapshot native identity must match owned fresh database')
        if self.original_intake is not None:
            from .kaggle_original_native import OriginalIntakeConfig
            if type(self.original_intake) is not OriginalIntakeConfig:
                raise TypeError('typed pinned original intake deployment required')
            if not set(dict(self.original_intake.parser_packages))<=set(self.dependency_packages):
                raise ValueError('original parser must be in dependency attestation')
            if self.stage0 is None or any(self.stage0.packages.get(k)!=v for k,v in self.original_intake.parser_packages):
                raise ValueError('original parser requires exact Stage0 wheel closure')
        if type(self.telegram_runtime) is not bool:
            raise TypeError('explicit Telegram runtime opt-in required')
        if self.telegram_runtime:
            if (self.original_intake is None or self.stage0 is None
                    or 'Telethon' not in self.dependency_packages
                    or not self.stage0.packages.get('Telethon')):
                raise ValueError('Telegram requires pinned Stage0 dependency and original intake')
        if self.native_bundle is not None:
            from .kaggle_native_bundle import NativeBundleSpec
            if type(self.native_bundle) is not NativeBundleSpec:
                raise TypeError('typed pinned native bundle required')
            manifest=next((e for e in entries if e['name']==self.native_bundle.manifest_name),None)
            if manifest is None or manifest['role']!='code' or manifest['sha256']!=self.native_bundle.manifest_sha256:
                raise ValueError('native manifest must match exact top-level code inventory')
            if any(e['name'].startswith('rkb-native-') for e in entries):
                raise ValueError('native extraction prefix cannot be a Stage0 download')
            if self.database.mode=='NEW_EMPTY_GENERATION' and any(
                    not Path(path).is_relative_to(self.native_bundle.prefix(root)) for path in self.database.native_paths.values()):
                raise ValueError('native PostgreSQL paths must match content-addressed bundle prefix')
        if self.stage0 is not None:
            from .kaggle_stage0 import Stage0Spec
            if type(self.stage0) is not Stage0Spec:
                raise TypeError('typed pinned Stage0 preparation required')
            declared={e['name']:e for e in entries}
            if any(name.startswith('rkb-target-') for name in declared):
                raise ValueError('generated target source cannot be a Stage0 download')
            downloads={item.name:item for item in self.stage0.downloads}
            if set(downloads)!=set(declared):
                raise ValueError('Stage0 must pin every external prepared artifact exactly')
            if any((item.size,item.sha256)!=(declared[name]['size'],declared[name]['sha256'])
                   for name,item in downloads.items()):
                raise ValueError('Stage0 download differs from prepared artifact pin')
            if set(self.stage0.packages)!=set(self.dependency_packages):
                raise ValueError('Stage0 packages must match exact dependency hash inventory')
            protected={'torch':'2.11.0+cpu','transformers':'5.16.1','tokenizers':'0.23.1','huggingface-hub':'1.29.0'}
            if any(self.stage0.packages.get(name)!=version for name,version in protected.items()):
                raise ValueError('protected BGE runtime versions cannot change through Stage0')
            if any(declared[name]['role']!='code' for name in self.stage0.wheels):
                raise ValueError('Stage0 wheels require separate pinned code artifacts')
            if self.database.mode=='NEW_EMPTY_GENERATION' and self.native_bundle is None:
                native={str(root/e['name']) for e in entries if e['role']=='code'}
                if not set(self.database.native_paths.values())<=native:
                    raise ValueError('Stage0 exact native PostgreSQL path inventory required')
                for name in ('initdb','postgres','pg_config'):
                    relative=str(Path(self.database.native_paths[name]).relative_to(root))
                    if not downloads[relative].executable:
                        raise ValueError('Stage0 native PostgreSQL binaries must be executable')

    def wire(self):
        return dict(database=self.database.wire(),artifact_root=self.artifact_root,
            artifacts=list(self.artifacts),dependency_packages=list(self.dependency_packages),
            dependency_sha256=self.dependency_sha256,
            stage0_receipt=self.stage0_receipt,initialized_receipt=self.initialized_receipt,
            min_data_seq=self.min_data_seq,registry_sha256=self.registry_sha256,
            stage0=self.stage0.wire() if self.stage0 is not None else None,
            native_bundle=self.native_bundle.wire() if self.native_bundle is not None else None,
            bootstrap_only=self.bootstrap_only,bootstrap_seconds=self.bootstrap_seconds,
            telegram_runtime=self.telegram_runtime,
            **(dict(runtime_role=self.runtime_role) if self.runtime_role!='writer' else {}),
            original_intake=self.original_intake.wire() if self.original_intake is not None else None,
            **(dict(recovery=self.recovery.wire()) if self.recovery is not None else {}),
            **(dict(dataset_checkpoint=self.dataset_checkpoint.wire()) if self.dataset_checkpoint is not None else {}))


class TargetRuntime:
    """One owned pool/PG/model preparation across WSS reconnects, on one loop."""
    def __init__(self, config, *, executed_source, pool_factory=None, owner_factory=OwnedPostgres,
                 probe=None, prepare=prepare_resident_runtime, restored_database=None, recovery_worker=None,
                 telegram_original_downloader=None):
        from psycopg_pool import AsyncConnectionPool
        self.config = config
        target = config['target_runtime']
        from .kaggle_current_registry import registry_sha256
        if ('command_handlers' in target or target.get('registry_sha256') is not None
                and target['registry_sha256']!=registry_sha256()):
            raise BootstrapUnavailable('current_registry_hash_differs')
        self.database = OwnedDatabase(**target['database'])
        self.target = target
        self.executed_source = executed_source
        self.pool_factory = pool_factory or AsyncConnectionPool
        self.owner = owner_factory(self.database)
        self._custom_probe = probe is not None
        from .kaggle_owned_pg import pinned_pgvector_version
        version='0.8.2'
        if self.database.mode=='NEW_EMPTY_GENERATION':
            # Inert synthetic target specs may use placeholder paths; actual
            # start_empty rejects them before an initialized/readable PG exists.
            name=Path(self.database.native_paths['vector_sql']).name
            if name.startswith('vector--'):
                version=pinned_pgvector_version(self.database.native_paths)
        self.probe = probe or native_probe_for_schema(pgvector_version=version)
        self.prepare_resident = prepare
        self.pool = None
        self.writer_pool = None
        self.prepared = None
        self.source_history_observer=None
        from .telegram_original import NativeTelegramOriginalDownloader
        if telegram_original_downloader is not None and type(telegram_original_downloader) is not NativeTelegramOriginalDownloader:
            raise TypeError('existing owner Telegram downloader required')
        self.telegram_original_downloader=telegram_original_downloader
        self.original_intake_handler=None
        self.native_bundle=None
        self.read_handler_slot=None  # Same model/pool retained across compatible patch.
        self.identity = None
        self.closed = False
        if restored_database is not None:
            from .kaggle_restored_database import VerifiedInitializedDatabase
            if type(restored_database) is not VerifiedInitializedDatabase or self.database.mode!='VERIFIED_INITIALIZED':
                raise BootstrapUnavailable('target_restore_capability_required')
        if recovery_worker is not None:
            from .kaggle_recovery_phases import WorkerRecoveryPhases
            if (type(recovery_worker) is not WorkerRecoveryPhases or restored_database is not None
                    or self.database.mode!='VERIFIED_INITIALIZED'):
                raise BootstrapUnavailable('target_restore_worker_required')
        self.recovery_worker=recovery_worker
        self._recovery_available=asyncio.Event()
        if recovery_worker is not None:self._recovery_available.set()
        self.restored_database=restored_database
        if restored_database is not None and not self._custom_probe:
            self.probe=getattr(restored_database._factory,'probe',self.probe)

    def _bind_read_handler_maintenance(self):
        """Bind the one owned PG/BGE read slot, regardless of preparation order.

        NEW_EMPTY_GENERATION prepares the useful runtime BEFORE attaching
        native recovery; VERIFIED_INITIALIZED attaches recovery BEFORE native
        PG restore/prepare. Both must register the exact same maintenance
        control only after a prepared read slot exists.
        """
        worker=self.recovery_worker
        slot=self.read_handler_slot
        if worker is None or slot is None or self.prepared is None:
            return
        from .kaggle_recovery_phases import WorkerRecoveryPhases
        if type(worker) is not WorkerRecoveryPhases:
            return
        if self.original_intake_handler is not None:
            self.original_intake_handler.snapshot_io=worker.snapshot_io
        worker.read_handler_slot=slot
        if worker.read_handler_control is not None or slot._pinned is None:
            return
        from .kaggle_warm_maintenance import WarmHandlerMaintenance
        from .kaggle_warm_read import WarmHandlerRejected
        async def candidate_self_test(candidate):
            frame=dict(type='QUERY',request_id='rkb-warm-internal-selftest',
                connection_generation=1,turn_generation=1)
            def forbidden_encoder(_):
                raise WarmHandlerRejected('read_handler_stage_encoder_used')
            observed=await candidate(frame,encode=forbidden_encoder)
            if type(observed) is not dict or observed.get('status')!='invalid_query':
                raise WarmHandlerRejected('read_handler_self_test_failed')
        async def candidate_probe(candidate):
            # The current native PG/catalog/writer stays valid without a
            # second model/PG creation; a useful authorized QUERY is a separate
            # live acceptance step rather than a stage-time fake user read.
            await self._owned_probe(acquire=candidate.acquire)
            await candidate_self_test(candidate)
        worker.read_handler_control=WarmHandlerMaintenance(
            slot=slot,workspace=worker.workspace,
            constructor=dict(slot._pinned),
            self_test=candidate_self_test,probe=candidate_probe,
            current=lambda frame:worker.factory._current((
                frame['run_id'],frame['runtime_incarnation'],frame['connection_generation'])))

    def _native_source_materializer(self,encoder):
        if self.database.schema_version<14 or not self.target.get('registry_sha256'):return None
        from .kaggle_source_materializer import resident_source_materializer
        return resident_source_materializer(encoder,current=lambda:not self.closed)

    async def configure_recovery(self,encoder,*,run_id,launch_nonce,runtime_incarnation,
                                 native_bundle,tools,native_uid,native_gid,current,
                                 workspace_private_current,workspace,upload=None,download=None,
                                 ticket_channel=None,transfer=None,limits=None):
        """Trusted notebook composition after actual Stage0 and before prepare.

        The verified native bundle belongs to the same verified artifact root;
        callback objects retain attachment/transfer/private-output authority.
        No launch receipt dictionary supplies those permissions.
        """
        if (self.closed or self.recovery_worker is not None or self.restored_database is not None
                or (self.database.mode=='VERIFIED_INITIALIZED' and self.identity is not None)
                or (self.database.mode=='NEW_EMPTY_GENERATION' and (self.prepared is None
                    or self.identity!=(run_id,launch_nonce,runtime_incarnation)))
                or self.database.mode not in ('VERIFIED_INITIALIZED','NEW_EMPTY_GENERATION')
                or (run_id,launch_nonce)!=(self.config['run_id'],self.config['launch_nonce'])
                or native_bundle.root!=encoder.artifacts.root):
            raise BootstrapUnavailable('target_recovery_configuration_changed')
        from .kaggle_recovery_phases import build_recovery_worker
        from contextlib import asynccontextmanager
        @asynccontextmanager
        async def acquire():
            import psycopg
            async with await psycopg.AsyncConnection.connect(**self.database.connection(reader=False)) as connection:
                yield connection
        from .bge_contract import REVISION,SPACE
        model_pins=dict(model_sha256=sha(canonical(dict(revision=REVISION,space=SPACE,
            artifacts=encoder.artifacts.role_hash({'weight','model_config','tokenizer'})))),
            tokenizer_sha256=encoder.artifacts.role_hash({'tokenizer'}))
        worker=await build_recovery_worker(native_bundle=native_bundle,database=self.database,
            identity=(run_id,launch_nonce,runtime_incarnation),tools=tools,native_uid=native_uid,
            native_gid=native_gid,current=current,workspace_private_current=workspace_private_current,
            upload=upload,download=download,workspace=workspace,limits=limits,
            ticket_channel=ticket_channel,transfer=transfer,acquire=acquire,model_pins=model_pins,
            runtime_role=self.target.get('runtime_role','writer'),
            **({'dataset_checkpoint':self.target['dataset_checkpoint']} if self.target.get('dataset_checkpoint') is not None else {}),
            source_materializer=self._native_source_materializer(encoder))
        if self.database.mode=='NEW_EMPTY_GENERATION' and getattr(worker,'factory',None) is not None:
            # A first-base capture and its restore drill use the same fresh pin.
            worker.factory.probe=self.probe
        self.recovery_worker=worker
        self.native_bundle=native_bundle
        if self.original_intake_handler is not None:
            self.original_intake_handler.native_bundle=native_bundle
        from .kaggle_recovery_phases import WorkerRecoveryPhases
        if type(worker) is WorkerRecoveryPhases:
            self._bind_schema_migrations(worker,encoder,acquire)
        self._bind_read_handler_maintenance()
        self._recovery_available.set()
        return worker

    def _bind_schema_migrations(self,worker,encoder,acquire):
        from .kaggle_schema_live import LiveSchemaMigrations
        sql_files={}
        sql_root=Path(self.target['sql_root'])
        for entry in encoder.artifacts.entries:
            path=encoder.artifacts.root/entry.requirement.name
            if entry.role=='code' and path.parent==sql_root and re.fullmatch(r'[0-9]{3}_[a-z0-9_]+\.sql',path.name):
                body=path.read_bytes()
                if (len(body),sha(body))!=(entry.requirement.size,entry.requirement.sha256):
                    raise BootstrapUnavailable('migration_bundle_bytes_changed')
                sql_files['sql/'+path.name]=body
        worker.schema_control=LiveSchemaMigrations(files=sql_files,acquire=acquire,database=self.database,
            download=worker.download,on_version=self._promote_schema_version,current=lambda frame:worker.factory._current((
                frame['run_id'],frame['runtime_incarnation'],frame['connection_generation'])))
        worker.factory.schema_files=worker.schema_control.files

    async def _promote_schema_version(self,version):
        """Refresh only schema/readiness metadata; keep PG, pools and encoder."""
        from dataclasses import replace
        from .kaggle_bootstrap import CandidateReadiness
        _,fields=await self.probe(acquire=self.pool.connection)
        if fields.get('schema_version')!=version:raise BootstrapUnavailable('migration_readback_version_changed')
        database=replace(self.database,schema_version=version)
        self.database=database
        worker=self.recovery_worker
        worker.factory.database=database;worker.schema_control.database=database
        worker.factory.schema_files=worker.schema_control.files
        for cap in worker.factory._capabilities:
            control=json.loads(cap.control);control['schema_version']=version
            object.__setattr__(cap,'database',database);object.__setattr__(cap,'control',canonical(control))
        if self.source_history_observer is not None:self.source_history_observer.database=database
        if self.prepared.source_handler is not None:self.prepared.source_handler.database=database
        if self.read_handler_slot is not None:
            self.read_handler_slot._compatibility=replace(self.read_handler_slot._compatibility,schema_version=version)
        hashes=dict(self.prepared.readiness.hashes);hashes['schema']=sha(canonical(version))
        self.prepared.readiness=CandidateReadiness(hashes=hashes,**fields)
        return self.prepared.readiness.to_wire()

    async def _refresh_reader_readiness(self):
        from .kaggle_bootstrap import CandidateReadiness
        if self.closed or self.target.get('runtime_role')!='reader' or self.prepared is None:
            raise BootstrapUnavailable('reader_runtime_unavailable')
        _,fields=await self._probe_database(acquire=self.pool.connection)
        refreshed=CandidateReadiness(hashes=dict(self.prepared.readiness.hashes),**fields)
        if not refreshed.text_search_ready or not refreshed.dense_search_ready:
            raise BootstrapUnavailable('reader_frontier_pending')
        self.prepared.readiness=refreshed
        return self.prepared.readiness.to_wire()

    async def recovery(self,frame):
        """Register this handler before _load/prepare; same channel stays live."""
        if self.closed:raise BootstrapUnavailable('target_runtime_closed')
        async with asyncio.timeout(900):await self._recovery_available.wait()
        if self.closed:raise BootstrapUnavailable('target_runtime_closed')
        return await self.recovery_worker(frame)

    async def _owned_probe(self, *, acquire):
        from .kaggle_environment import bootstrap_stage
        with bootstrap_stage(self.config['run_id'],'native_pg_probe'):
            return await self._probe_database(acquire=acquire)

    async def _probe_database(self, *, acquire):
        # The native ledger/frontier and actual current writer are observed
        # independently of the saved launch receipt.
        catalog, fields = await self.probe(acquire=acquire)
        async with asyncio.timeout(3):
            async with acquire() as connection:
                async with connection.transaction():
                    await connection.execute("SET LOCAL statement_timeout='2s'")
                    cursor = await connection.execute('''SELECT database_generation,writer_generation
                        FROM rkb_v4.recovery_state WHERE singleton LIMIT 2''')
                    row = await cursor.fetchone()
                    if (row != (self.database.database_generation,self.database.writer_generation)
                            or await cursor.fetchone() is not None):
                        raise BootstrapUnavailable('target_database_writer_binding_mismatch')
        return catalog,fields

    async def prepare(self, encoder, *, run_id, launch_nonce, runtime_incarnation):
        identity = (run_id,launch_nonce,runtime_incarnation)
        if self.closed or identity[:2] != (self.config['run_id'],self.config['launch_nonce']):
            raise BootstrapUnavailable('target_runtime_identity_mismatch')
        if self.prepared is not None:
            if identity != self.identity:
                raise BootstrapUnavailable('target_runtime_identity_mismatch')
            return self.prepared
        if self.identity is not None:
            raise BootstrapUnavailable('target_runtime_preparation_already_started')
        self.identity = identity
        # BgeWssTransport invokes prepare only after its authenticated ATTACH and
        # model load. Reconnect never re-enters this factory or replaces the pool.
        reader_kwargs=self.database.connection()
        if self.recovery_worker is not None:
            self.restored_database=await self.recovery_worker.wait_initialized(self.database,*identity)
            if not self._custom_probe:
                self.probe=getattr(getattr(self.recovery_worker,'factory',None),'probe',self.probe)
        if self.restored_database is not None:
            reader_kwargs=await self.restored_database.verify_for(self.database,run_id,launch_nonce,runtime_incarnation)
            if (not isinstance(reader_kwargs,dict) or any(reader_kwargs.get(key)!=self.database.connection()[key]
                    for key in ('host','port','dbname','user'))):
                raise BootstrapUnavailable('target_restore_connection_binding_mismatch')
        else:
            native_bundle=None
            if self.target.get('native_bundle') is not None:
                from .kaggle_native_bundle import NativeBundleSpec,prepare_native_bundle
                bundle=NativeBundleSpec.from_wire(self.target['native_bundle'])
                inventory=tuple(dict(name=e.requirement.name,size=e.requirement.size,
                    sha256=e.requirement.sha256,role=e.role) for e in encoder.artifacts.entries)
                native_bundle=await asyncio.to_thread(prepare_native_bundle,encoder.artifacts.root,
                    bundle.manifest_name,bundle.manifest_sha256,inventory=inventory)
            options=dict(intent=self.target.get('initialization_intent'),artifacts=encoder.artifacts,sql_root=self.target['sql_root'])
            if native_bundle is not None:options['native_bundle']=native_bundle
            from .kaggle_environment import bootstrap_stage
            with bootstrap_stage(run_id,'native_pg_start'):
                await self.owner.start_empty(**options)
            self.native_bundle=native_bundle
        self.pool = self.pool_factory(kwargs=reader_kwargs,min_size=1,max_size=8,
            open=False,timeout=2,max_waiting=8)
        await self.pool.open(wait=True,timeout=10)
        read_events=asyncio.Queue(maxsize=64)
        prepared = await self.prepare_resident(encoder,acquire=self.pool.connection,
            probe_database=self._owned_probe,launch_config=self.config,executed_source=self.executed_source,
            source_binding_verified=True,dependency_packages=self.target['dependency_packages'],telemetry=read_events)
        readiness = prepared.readiness
        if (readiness.database_generation != self.database.database_generation
                or readiness.schema_version!=self.database.schema_version):
            raise BootstrapUnavailable('target_database_binding_mismatch')
        # Same per-invocation context is used by telemetry's native adapter.
        handler = prepared.query_handler
        from dataclasses import is_dataclass
        if self.database.schema_version>=9 and is_dataclass(handler):
            from dataclasses import replace
            handler=replace(handler,source_provenance=True,
                original_page=(lambda request,**kw:self.original_intake_handler.read_page(request,**kw))
                    if self.target.get('original_intake') is not None else None,
                public_illustrations=self.database.schema_version>=37,
                illustration_page=(lambda figure:self.original_intake_handler.accepted_illustration_page(figure))
                    if self.target.get('original_intake') is not None else None)
        from .kaggle_warm_read import ReadHandlerCompatibility,ReadHandlerSlot
        self.read_handler_slot=ReadHandlerSlot(handler,
            loaded_sha256=readiness.hashes['code'],
            compatibility=ReadHandlerCompatibility(database_generation=readiness.database_generation, model_sha256=readiness.hashes['model'], dependency_sha256=readiness.hashes['dependency'],schema_version=readiness.schema_version))
        async def invoke(frame, *, encode, lease_current=None):
            from .query_telemetry import ReadRuntime, bind_read_runtime
            with bind_read_runtime(ReadRuntime(run_id,runtime_incarnation)):
                return await self.read_handler_slot(frame,encode=encode,lease_current=lease_current)
        source_handler=None;history_handler=None
        if self.target.get('registry_sha256') and self.target.get('runtime_role','writer')!='reader':
            from .kaggle_source_commands import WorkerSourceExecutor
            from .kaggle_current_registry import current_registry
            self.writer_pool=self.pool_factory(kwargs={**self.database.connection(),'user':'rkb_writer'},
                min_size=1,max_size=1,open=False,timeout=2,max_waiting=1)
            await self.writer_pool.open(wait=True,timeout=10)
            source_handler=WorkerSourceExecutor(acquire=self.writer_pool.connection,
                registry=current_registry(),database=self.database,
                run_id=run_id,launch_nonce=launch_nonce,runtime_incarnation=runtime_incarnation,
                materializer=self._native_source_materializer(encoder))
            from contextlib import asynccontextmanager
            from .kaggle_source_history_native import NativeSourceHistoryObserver
            @asynccontextmanager
            async def acquire_history():
                import psycopg
                async with await psycopg.AsyncConnection.connect(**self.database.connection(reader=False)) as connection:
                    yield connection
            history_handler=NativeSourceHistoryObserver(acquire=acquire_history,database=self.database,identity=identity,
                registry=current_registry(),current=lambda binding:
                    not self.closed and binding[:2]==(run_id,runtime_incarnation),probe=self.probe)
            self.source_history_observer=history_handler
        observation=None
        if self.target.get('bootstrap_only'):
            import base64
            from .kaggle_bootstrap import observe_dependencies
            dependencies=await asyncio.to_thread(observe_dependencies,self.target['dependency_packages'])
            observation=dict(runtime_readiness=readiness.to_wire(),dependencies=dependencies,
                schema_version=readiness.schema_version)
        original_handler=None
        if self.target.get('original_intake') is not None:
            import tempfile
            from .kaggle_original_native import NativeOriginalIntake,OriginalIntakeConfig
            from .kaggle_owned_pg import ensure_private_runtime_root
            workspace=tempfile.mkdtemp(prefix='rkb-original-',dir=ensure_private_runtime_root())
            try:
                original_handler=NativeOriginalIntake(config=OriginalIntakeConfig.from_wire(self.target['original_intake']),
                    database=self.database,identity=identity,workspace=workspace,
                    native_bundle=self.native_bundle,
                    telegram_downloader=self.telegram_original_downloader,current=lambda binding:
                        not self.closed and binding[:2]==(run_id,runtime_incarnation))
            except BaseException:
                import shutil
                await asyncio.to_thread(shutil.rmtree,workspace)
                raise
            self.original_intake_handler=original_handler
            if self.target.get('telegram_runtime'):
                from .telegram_runtime_channel import NativeRkb1Channel
                original_handler.telegram_channel=NativeRkb1Channel(intake=original_handler,
                    dependency_current=lambda:self.prepared is not None and not self.closed)

        self.prepared = PreparedRuntime(invoke,readiness,source_handler,observation,history_handler,original_handler)
        if self.target.get('runtime_role')=='reader':self.prepared.readiness_refresh=self._refresh_reader_readiness
        self._bind_read_handler_maintenance()
        return self.prepared

    async def aclose(self):
        if self.closed:
            return
        self.closed = True
        if self.read_handler_slot is not None:self.read_handler_slot.close()
        try:
            try:
                try:
                    # Cancel retained page rendering before removing its owned
                    # files. The PG/model owner remains until pool shutdown.
                    if self.recovery_worker is not None and self.recovery_worker.snapshot_io is not None:
                        await self.recovery_worker.snapshot_io.aclose()
                    if self.original_intake_handler is not None:await self.original_intake_handler.aclose()
                finally:
                    if self.source_history_observer is not None:await self.source_history_observer.aclose()
            finally:
                try:
                    if self.writer_pool is not None:await self.writer_pool.close(timeout=10)
                finally:
                    if self.pool is not None:await self.pool.close(timeout=10)
        finally:
            try:
                if self.restored_database is not None:
                    await self.restored_database.aclose()
            finally:
                try:
                    if self.recovery_worker is not None:await self.recovery_worker.aclose()
                finally:
                    await self.owner.aclose()
