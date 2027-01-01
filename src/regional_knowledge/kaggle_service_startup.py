"""Explicit controller startup for the Kaggle source vertical.

All owners are supplied by the existing controller. This module creates neither
credentials nor a corpus/storage authority, and never opens Kaggle's PG socket
from Dev. Native history observations belong to a fixed maintenance adapter.
"""
from __future__ import annotations

import asyncio
import hashlib
from contextlib import asynccontextmanager
from dataclasses import dataclass
import logging
import json
import math
import traceback
from typing import Callable, Mapping, Protocol, runtime_checkable

from mcp.server.mcpserver.exceptions import ToolError

from .bge_queue import BgeQueue
from .control_spool import ControlSpool, SpoolConflict
from .kaggle_public_backend import KaggleSourceBackend, TargetReadBinding, TargetUnavailable, current_binding
from .kaggle_source_commands import AcceptedSourceDispatch
from .oauth_provider import RegionalOAuthProvider
from .participants import Participants
from .read_authority import ReadAuthority
from .recovery_journal import StaleWriter
from .source_read_gate import SourceReadGate

_LOG=logging.getLogger(__name__)

_STALE_WRITER_ROUTING_CODES = {
    'current persisted writer binding required': 'writer_binding_stale',
    'current verified target runtime required': 'target_runtime_unverified',
    'writer database differs from verified runtime': 'database_generation_mismatch',
    'current shared resource baseline required': 'shared_resource_owner_mismatch',
}


_DATASET_CURSOR_ROUTING_CODES = {
    'current Dataset binding required': 'dataset_binding_not_current',
    'Dataset cursor exceeds current journal': 'dataset_cursor_ahead_of_journal',
}


def _target_routing_error_context(exc):
    """Bounded, non-secret diagnostic facts for a closed source route."""
    if isinstance(exc, StaleWriter):
        code = _STALE_WRITER_ROUTING_CODES.get(str(exc), 'stale_writer_unclassified')
    elif isinstance(exc, SpoolConflict):
        code = _DATASET_CURSOR_ROUTING_CODES.get(str(exc), 'dataset_spool_conflict_unclassified')
    else:
        raw = exc.args[0] if len(exc.args) == 1 and type(exc.args[0]) is str else ''
        code = raw if 1 <= len(raw) <= 100 and all(
            c in 'abcdefghijklmnopqrstuvwxyz0123456789_' for c in raw
        ) else 'unavailable'
    cause = exc.__cause__ or exc.__context__
    cause_type = type(cause).__name__ if isinstance(cause, BaseException) else 'none'
    attribute = getattr(exc, 'name', None)
    if not isinstance(attribute, str) or not attribute.isidentifier() or len(attribute) > 64:
        attribute = 'unknown'
    attribute_owner = getattr(exc, 'obj', None)
    attribute_owner = type(attribute_owner).__name__ if attribute_owner is not None else 'unknown'
    frames = traceback.extract_tb(exc.__traceback__)[-5:] if exc.__traceback__ else ()
    trace = ','.join(f'{frame.name}:{frame.lineno}' for frame in frames)[:256] or 'unavailable'
    return {
        'code': code,
        'cause_type': cause_type,
        'missing_attribute': attribute,
        'attribute_owner': attribute_owner,
        'trace': trace,
    }


class SourceHistoryCoverage(Protocol):
    def current(self) -> bool: ...


class SourceHistorySession(Protocol):
    spool: ControlSpool
    routes: Mapping[str, Callable]
    coverage_seconds: float

    async def restore(self, binding: TargetReadBinding) -> SourceHistoryCoverage: ...
    async def extend(self, binding: TargetReadBinding) -> SourceHistoryCoverage: ...
    async def source_tail_refs(self, binding: TargetReadBinding, source_id: str, ingestion_id: str) -> dict: ...


@runtime_checkable
class NativeHistoryProofAdapter(Protocol):
    """Trusted fixed SOURCE_HISTORY maintenance observations, never SQL RPC.

    The adapter verifies remote journal bytes on Dev and native bounded
    prefix/catalog/ACL observations beside PG. Missing/unknown observations
    cannot return a current coverage capability. Binding is startup-only and
    must retain the actual route callables and supplied existing spool.
    """
    def bind(self, *, spool: ControlSpool, routes: Mapping[str, Callable],
             binding_current: Callable, writer_generation: str) -> SourceHistorySession: ...


@dataclass(frozen=True)
class TargetServiceConfig:
    oauth_provider: RegionalOAuthProvider
    participants: Participants
    queue: BgeQueue
    spool: ControlSpool
    history_adapter: NativeHistoryProofAdapter
    writer_generation: str
    writer_current: Callable
    destination_ref: str = 'rkb-source-http-response'
    refresh_seconds: float = 5
    writer_owner: object = None
    import_originals: object = None
    import_tokenizer: object = None
    import_parser_sha256: str | None = None
    import_launch_config_sha256: str | None = None
    geo_manifest_operation_keys: tuple[str,...] = ()
    source_restore: object = None
    source_snapshot: object = None
    geo_bootstrap: object = None
    dataset_seed: object = None
    telegram_runtime_source: object = None

    def __post_init__(self):
        if (not isinstance(self.oauth_provider,RegionalOAuthProvider)
                or not isinstance(self.participants,Participants)
                or not isinstance(self.queue,BgeQueue) or not isinstance(self.spool,ControlSpool)
                or self.spool.queue is not self.queue or self.spool.participants is not self.participants):
            raise TypeError('existing canonical OAuth/participants/queue/control spool owners required')
        policy=self.oauth_provider.personal_policy
        if (policy is None or policy.participants is not self.participants
                or self.oauth_provider.owner_subject!=self.participants.owner):
            raise ValueError('configured current personal OAuth projection required')
        if not isinstance(self.history_adapter,NativeHistoryProofAdapter):
            raise TypeError('typed fixed native history proof adapter required')
        if (not callable(self.writer_current) or not isinstance(self.writer_generation,str)
                or not 1<=len(self.writer_generation.encode())<=256):
            raise ValueError('existing current writer authority required')
        if self.writer_owner is not None:
            from .queue_writer import QueueWriterAuthority
            if (type(self.writer_owner) is not QueueWriterAuthority or self.writer_owner.queue is not self.queue
                    or self.writer_owner.writer_generation!=self.writer_generation
                    or self.spool.journal.store.writer_guard is not self.writer_owner
                    or getattr(self.writer_current,'__self__',None) is not self.writer_owner):
                raise ValueError('same persisted writer owner must guard journal and current reads')
        if (not isinstance(self.destination_ref,str) or not 1<=len(self.destination_ref.encode())<=256
                or type(self.refresh_seconds) not in (int,float) or not math.isfinite(self.refresh_seconds)
                or not 0<self.refresh_seconds<=10):
            raise ValueError('bounded destination and maintenance interval required')
        if (type(self.geo_manifest_operation_keys) is not tuple or len(self.geo_manifest_operation_keys)>256
                or len(set(self.geo_manifest_operation_keys))!=len(self.geo_manifest_operation_keys)
                or any(type(key) is not str or not 1<=len(key.encode())<=256 for key in self.geo_manifest_operation_keys)
                or len(self.geo_manifest_operation_keys)==1):
            raise ValueError('bounded exact GEO manifest operation keys required')
        if (len({value is None for value in (self.import_originals,self.import_tokenizer,
                self.import_parser_sha256,self.import_launch_config_sha256)}) != 1):
            raise TypeError('native originals and exact independent tokenizer must be supplied together')
        if self.source_restore is not None:
            from .kaggle_restore_startup import SourceRestoreConfig
            if type(self.source_restore) is not SourceRestoreConfig or self.writer_owner is None:
                raise TypeError('typed restore config and same persisted writer owner required')
        if self.source_restore is not None and self.source_snapshot is not None:
            raise ValueError('restore and first empty snapshot are distinct startup modes')
        if self.source_snapshot is not None:
            from .kaggle_snapshot_startup import SourceSnapshotConfig
            if type(self.source_snapshot) is not SourceSnapshotConfig or self.writer_owner is None:
                raise TypeError('typed first snapshot config and same persisted writer required')
        if self.geo_bootstrap is not None:
            from .kaggle_geo_install import SourceGeoInstallConfig
            if (type(self.geo_bootstrap) is not SourceGeoInstallConfig or not self.geo_manifest_operation_keys
                    or self.source_snapshot is None and self.source_restore is None):
                raise TypeError('fixed GEO bootstrap requires exact keys and verified recovery owner')
        if self.import_originals is not None:
            from .original_intake_controller import OriginalIntakeController
            from .kaggle_import_tokenizer import HfImportTokenCounter
            import re
            if (type(self.import_originals) is not OriginalIntakeController
                    or type(self.import_tokenizer) is not HfImportTokenCounter
                    or self.import_originals.queue is not self.queue
                    or self.import_originals.spool is not self.spool
                    or self.import_originals.participants is not self.participants):
                raise TypeError('same existing native intake control owners required')
            if any(type(value) is not str or re.fullmatch('[0-9a-f]{64}',value) is None
                    for value in (self.import_parser_sha256,self.import_launch_config_sha256)):
                raise ValueError('independent target intake parser/config pins required')


class _SourceBackend(KaggleSourceBackend):
    def _importer(self):
        if self.startup.snapshot is not None and not self.startup.snapshot.verified:
            raise ToolError('{"status":"unavailable","reason":"first_snapshot_unverified"}')
        if self.startup.importer is None:
            raise ToolError('{"status":"unavailable","reason":"target_importer_unavailable"}')
        return self.startup.importer

    async def book_ingest(self, **kwargs):
        return await self._importer().book_ingest(**kwargs)

    async def book_pages(self, **kwargs):
        return await self._importer().book_pages(**kwargs)

    async def _ingestion_row(self, *, principal, ingestion_id):
        return await self._importer().owned_row(principal, ingestion_id)

    async def story_edit(self,story_id,principal,*,expected_revision,operations,idempotency_key,reason=None):
        from .story_contracts import UpsertVariant
        if self.startup.editorial is None:raise ToolError('{"status":"unavailable","reason":"target_editorial_unavailable"}')
        if len(operations)!=1 or type(operations[0]) is not UpsertVariant:
            raise ToolError('{"status":"unavailable","reason":"unsupported_target_story_operation"}')
        return await self.startup.editorial.mutate(principal,story_id=story_id,expected_revision=expected_revision,
            idempotency_key=idempotency_key,operation=operations[0],reason=reason)

    async def story_access(self,story_id,principal,*,expected_revision,grantee_user_id,capability,idempotency_key):
        if self.startup.editorial is None:raise ToolError('{"status":"unavailable","reason":"target_editorial_unavailable"}')
        return await self.startup.editorial.mutate(principal,story_id=story_id,expected_revision=expected_revision,
            idempotency_key=idempotency_key,grantee_user_id=grantee_user_id,capability=capability)


class TargetServiceStartup:
    """One configured queue/admission/spool; ownership lasts one server lifespan.

    Public reads start closed. The WSS control route remains available while
    bounded background maintenance establishes or recovers exact history.
    Shutdown drains local remote-outcome publications, then releases local
    owners without claiming compute termination or clearing durable work.
    """
    def __init__(self,config: TargetServiceConfig):
        if type(config) is not TargetServiceConfig:
            raise TypeError('explicit typed target service configuration required')
        self.config=config
        admission=getattr(config.queue,'_shared_reads',None)
        if admission is None:
            authority=ReadAuthority(config.participants,oauth_provider=config.oauth_provider,
                issuer=config.oauth_provider.issuer,resource=config.oauth_provider.resource)
            admission=config.queue.configure_shared_reads(authority)
        else:
            authority=admission.authority
            if authority.provider is not config.oauth_provider or authority.participants is not config.participants:
                raise ValueError('existing admission belongs to another canonical authority')
        self.authority,self.admission=authority,admission
        self.binding=self.coverage=None
        self.running=False;self.closed=False;self._maintenance=None
        self.restart_requested=False
        self.gate=SourceReadGate(authority,config.spool,binding_current=self.binding_current)
        self.backend=_SourceBackend(worker_queue=config.queue,read_authority=authority,
            source_gate=self.gate,destination_ref=config.destination_ref)
        self.backend.startup=self
        self.routes={'source.search':self.backend.search,'source.fetch':self.backend.fetch,
            'source.withdraw':config.spool.stage_source_withdraw,'source.import':config.spool.stage_source_import}
        if self.gate.catalog_supported():
            self.routes['source.catalog']=self.backend.book_find
        if self.gate.story_supported():
            self.routes.update({'story.search':self.backend.story_search,'story.get':self.backend.story_get,
                'story.history':self.backend.story_history,'story.variants':self.backend.story_variants})
        if self.gate.facts_supported():
            self.routes.update({'source.fact_read':self.backend.source_fact_read,
                'source.calendar':self.backend.story_calendar,
                'source.observations':self.backend.story_observation_search,
                'source.observation_compare':self.backend.story_observation_compare})
        self.editorial=None
        editorial_available=self.gate.editorial_supported() and config.import_tokenizer is not None
        if editorial_available:self.routes.update({'story.edit':self.backend.story_edit,'story.access':self.backend.story_access})
        if self.gate.graph_supported():
            self.routes.update({'source.entity_read':self.backend.source_graph_fetch,
                'source.entity_list':self.backend.entity_list})
        self.geo_gate=self.geo_backend=None
        if config.geo_manifest_operation_keys:
            from .geo_read_gate import GeoReadGate
            from .kaggle_geo_backend import KaggleGeoBackend
            self.geo_gate=GeoReadGate(authority,config.spool,binding_current=self.binding_current,
                operation_keys=config.geo_manifest_operation_keys)
            if not self.geo_gate.supported():
                raise ValueError('explicit fresh11 GEO handler required for GEO startup')
            self.geo_backend=KaggleGeoBackend(worker_queue=config.queue,read_authority=authority,
                geo_gate=self.geo_gate,destination_ref=config.destination_ref,current=self.reads_current)
            self.routes.update({'geo.identity_read':self.geo_backend.geo_lookup,
                'geo.members_read':self.geo_backend.graph_fetch})
        from .case_read_gate import CaseReadGate
        self.case_gate=CaseReadGate(authority,config.spool,binding_current=self.binding_current)
        self.cases_backend=None
        if self.case_gate.cases_supported():
            from .kaggle_cases_backend import KaggleCasesBackend
            self.cases_backend=KaggleCasesBackend(self,case_gate=self.case_gate)
            self.routes.update({'case.read':self.cases_backend.disagreement_get,
                'case.edit':self.cases_backend.disagreement_edit,'case.access':config.spool.stage_domain_command,
                'case.contribute':self.cases_backend.disagreement_contribute,
                'case.conclusion':self.cases_backend.disagreement_conclusion})
        self.history=config.history_adapter.bind(spool=config.spool,routes=self.routes,
            binding_current=self.binding_current,writer_generation=config.writer_generation)
        if (self.history.spool is not config.spool or set(self.history.routes)!=set(self.routes)
                or any(self.history.routes[k] is not value for k,value in self.routes.items())
                or not 3*config.refresh_seconds<self.history.coverage_seconds<=120):
            raise ValueError('actual route closure and bounded history maintenance required')
        bridge=getattr(config.queue,'_source_commands',None)
        if bridge is not None:
            if bridge.spool is not config.spool:
                raise ValueError('existing source dispatcher belongs to another control spool')
            self.source_dispatch=bridge
        else:
            self.source_dispatch=AcceptedSourceDispatch(config.spool,binding_current=self.command_binding_current)
        if config.telegram_runtime_source is not None:
            from .telegram_runtime_channel import Rkb1ChannelSource
            owner=config.telegram_runtime_source
            if type(owner) is not Rkb1ChannelSource or owner.queue is not config.queue:
                raise TypeError('same owned RKB1 source required')
            owner.bind(self)
            config.queue._telegram_runtime_source=owner
        self.importer = None
        if config.import_originals is not None:
            from .kaggle_importer import KaggleSourceImporter
            from .file_ingress import ChatFileDownloader
            self.importer = KaggleSourceImporter(self, originals=config.import_originals,
                tokenizer=config.import_tokenizer)
            # Only bounded stage JSON uses this Dev downloader. Original PDFs
            # are acquired by the configured native controller.
            self.backend.file_downloader = ChatFileDownloader()
        if editorial_available:
            from .kaggle_story_editorial_backend import KaggleStoryEditorial
            self.editorial=KaggleStoryEditorial(self,tokenizer=config.import_tokenizer)

        self.restorer=None
        if config.source_restore is not None:
            from .kaggle_restore_startup import SourceRestoreCoordinator
            self.restorer=SourceRestoreCoordinator(self,config.source_restore)

        self.snapshot=None
        if config.source_snapshot is not None:
            from .kaggle_snapshot_startup import SourceSnapshotCoordinator
            self.snapshot=SourceSnapshotCoordinator(self,config.source_snapshot)
            config.spool.configure_intake_guard(lambda:not self.closed and self.snapshot.verified)

        self.geo_installer=None
        if config.geo_bootstrap is not None:
            from .kaggle_geo_install import SourceGeoInstaller
            self.geo_installer=SourceGeoInstaller(self,config.geo_bootstrap)
        self.dataset_seed=None
        if config.dataset_seed is not None:
            from .kaggle_dataset_seed import SourceDatasetSeed, DatasetSeedConfig
            from .kaggle_dataset_publisher import KaggleDatasetPublisher, authenticated_service_api
            if type(config.dataset_seed) is not DatasetSeedConfig:
                raise TypeError('typed Dataset seed required')
            api=authenticated_service_api()
            self.dataset_seed=SourceDatasetSeed(self,config.dataset_seed,KaggleDatasetPublisher(api,
                provider_ref=config.dataset_seed.provider_ref,owner=api.get_config_value(api.CONFIG_NAME_USER)))
        self.dataset_checkpoints=None
        if getattr(config.source_restore,'dataset_checkpoint',None) is not None:
            if self.dataset_seed is not None or self.snapshot is not None:
                raise ValueError('Dataset primary must own the existing checkpoint path exclusively')
            from .kaggle_dataset_checkpoint import SourceDatasetCheckpoints
            self.dataset_checkpoints=SourceDatasetCheckpoints(self)
        from .kaggle_schema_owner import SourceSchemaMigrations
        self.schema_migrations=SourceSchemaMigrations(self)
        config.spool._schema_intake_guard=self.schema_migrations.intake_allowed

    def promote_schema_context(self,version):
        """The authenticated migration result advances metadata in this owner."""
        from dataclasses import replace
        from .kaggle_pg_snapshot_native import encode
        adapter=self.config.history_adapter
        database=replace(adapter.database,schema_version=version)
        adapter.database=database
        self.history.database=database;self.history.schema_version=version
        self.history._native_prefix=None
        self.restorer.database=database
        self.restorer.dispatch.database=database
        proof=self.restorer.proof
        if proof is not None:
            control=json.loads(proof.control);control['schema_version']=version
            object.__setattr__(proof,'database',database)
            object.__setattr__(proof,'control',encode(control))

    def checkpoint_binding_current(self,binding):
        """Retained Dataset prefix/checkpoint only; never public mutation authority."""
        if self.closed:
            _LOG.warning('target_checkpoint_binding_rejected reason=startup_closed')
            return False
        if type(binding) is not TargetReadBinding:
            _LOG.warning('target_checkpoint_binding_rejected reason=binding_type_invalid owner_type=%s',
                type(binding).__name__[:64])
            return False
        try:
            current=current_binding(self.config.queue,allow_draining=True)
        except Exception as exc:
            _LOG.warning('target_checkpoint_binding_rejected reason=current_binding_unavailable error_type=%s',
                type(exc).__name__[:64])
            return False
        fields=('run_id','runtime_incarnation','connection_generation','database_generation',
            'min_data_seq','provider_version')
        mismatch=('binding_type',) if type(current) is not TargetReadBinding else tuple(
            field for field in fields if getattr(current,field)!=getattr(binding,field))
        if mismatch:
            _LOG.warning('target_checkpoint_binding_rejected reason=current_binding_mismatch fields=%s '
                'run_id=%s runtime_incarnation=%s connection_generation=%s database_generation=%s '
                'provider_version=%s writer_generation=%s',
                ','.join(mismatch),binding.run_id[:128],binding.runtime_incarnation[:128],
                binding.connection_generation,binding.database_generation[:128],
                binding.provider_version[:128],self.config.writer_generation[:128])
            return False
        try:
            valid=self.config.writer_current(database_generation=binding.database_generation,
                writer_generation=self.config.writer_generation)
        except Exception as exc:
            _LOG.warning('target_checkpoint_binding_rejected reason=writer_authority_error error_type=%s',
                type(exc).__name__[:64])
            return False
        if not valid:
            _LOG.warning('target_checkpoint_binding_rejected reason=writer_authority_not_current '
                'run_id=%s connection_generation=%s database_generation=%s writer_generation=%s',
                binding.run_id[:128],binding.connection_generation,binding.database_generation[:128],
                self.config.writer_generation[:128])
            return False
        return True

    def binding_current(self,binding,*,allow_draining=False):
        try:
            return (not self.closed and type(binding) is TargetReadBinding
                and current_binding(self.config.queue,allow_draining=allow_draining)==binding
                and self.config.writer_current(database_generation=binding.database_generation,
                    writer_generation=self.config.writer_generation))
        except Exception:return False

    def command_binding_current(self,*,run_id,runtime_incarnation,connection_generation,
                                database_generation,writer_generation):
        try:
            binding=current_binding(self.config.queue,allow_draining=True)
            snapshot=getattr(self,'snapshot',None)
            schema=getattr(self,'schema_migrations',None)
            return ((schema is None or schema.writes_allowed()) and (snapshot is None or snapshot.verified) and writer_generation==self.config.writer_generation and self.binding_current(binding,allow_draining=True)
                and (binding.run_id,binding.runtime_incarnation,binding.connection_generation,binding.database_generation)
                ==(run_id,runtime_incarnation,connection_generation,database_generation))
        except Exception:return False

    def reads_current(self):
        try:
            return bool(self.running and not self.closed and (self.snapshot is None or self.snapshot.verified) and self.coverage is not None
                and self.coverage.current() and self.binding_current(self.binding))
        except Exception:return False

    def imports_current(self):
        # Current restored cursor/binding authorizes ordinary imports. Native
        # admission retains exact receipts, UNKNOWN and writer fencing.
        return self.reads_current()

    def request_runtime_checkpoint(self,*,request_id,run_id,runtime_incarnation,connection_generation):
        """Accept a Kaggle-originated timer tick through the current WSS binding.

        This is only an additional trigger. Local/backend kick and forced STOP
        still use the same checkpoint owner. The owner remains authoritative for
        journal prefix selection, exact Dataset operation identity, native
        byte readback and pointer promotion.
        """
        checkpoint=self.dataset_checkpoints
        binding=self.binding
        if checkpoint is None:return 'unsupported'
        if not self.running or self.closed or binding is None:return 'not_ready'
        if (binding.run_id,binding.runtime_incarnation,binding.connection_generation)!=(
                run_id,runtime_incarnation,connection_generation):
            return 'stale'
        if not self.reads_current() or not self.checkpoint_binding_current(binding):
            return 'not_ready'
        started=checkpoint.kick(binding)
        _LOG.info('dataset_checkpoint_runtime_trigger state=%s request_hash=%s run_id=%s connection_generation=%s',
            'started' if started else 'already_running',
            hashlib.sha256(request_id.encode('utf-8')).hexdigest()[:16],
            run_id,connection_generation)
        return 'started' if started else 'already_running'

    async def _dataset_coverage(self,binding):
        """READY restored Dataset + retained apply receipts is the cursor.

        The physical restore already checked the archive and replayed its
        suffix. API reconnect uses the same saved control and local receipts;
        neither path opens a lifetime source-history verification session.
        """
        from .recovery_journal import ObjectRef
        spool=self.config.spool
        checkpoint=spool.journal.store.latest_checkpoint
        restored=self.restorer.proof
        if restored is not None and restored.applied_sequence>=checkpoint.base_sequence:
            control=json.loads(restored.control)
        else:
            ref=ObjectRef(spool.journal.prefix+'/source-base-control/'+checkpoint.control.sha256,
                checkpoint.control.sha256,checkpoint.control.size,checkpoint.base_sequence)
            control=json.loads(await spool.journal._verified(ref,self.restorer.physical.limits.max_control_bytes))
        if binding!=self.binding:
            self.gate.invalidate()
            if self.geo_gate is not None:self.geo_gate.invalidate()
            self.case_gate.invalidate()
        self.binding=binding
        try:
            cursor=await spool.dataset_cursor(binding,control=control,current=self.checkpoint_binding_current)
        except SpoolConflict as exc:
            # A WSS reconnect can advance only the connection generation while
            # this already-verified Dataset control is being read. Rebind once
            # to that same runtime; every other cursor/writer identity fence
            # remains fail-closed.
            if str(exc)!='current Dataset binding required':
                raise
            try:
                refreshed=current_binding(self.config.queue,allow_draining=True)
            except Exception as refresh_error:
                raise exc from refresh_error
            same_runtime=(
                type(refreshed) is TargetReadBinding
                and (refreshed.run_id,refreshed.runtime_incarnation,refreshed.database_generation,
                    refreshed.min_data_seq,refreshed.provider_version)
                ==(binding.run_id,binding.runtime_incarnation,binding.database_generation,
                    binding.min_data_seq,binding.provider_version)
                and refreshed.connection_generation>binding.connection_generation
            )
            if not same_runtime or not self.checkpoint_binding_current(refreshed):
                raise
            self.gate.invalidate()
            if self.geo_gate is not None:self.geo_gate.invalidate()
            self.case_gate.invalidate()
            cursor=await spool.dataset_cursor(
                refreshed,control=control,current=self.checkpoint_binding_current)
            _LOG.info('target_dataset_cursor_binding_rebound run_id=%s runtime_incarnation=%s '
                'previous_connection_generation=%s connection_generation=%s',
                refreshed.run_id,refreshed.runtime_incarnation,binding.connection_generation,
                refreshed.connection_generation)
            binding=refreshed
            self.binding=refreshed
        if cursor is not self.coverage:
            _LOG.info('target_dataset_cursor run_id=%s dataset_version=%s accepted_seq=%s applied_seq=%s pending_count=%s',
                binding.run_id,checkpoint.dataset_version,cursor.accepted_sequence,cursor.applied_sequence,len(cursor.pending))
        return cursor

    async def _settle_restored_source_jobs(self,coverage):
        if self.config.queue._source_commands is None:return
        with self.config.queue.connect(write=False) as db:
            recovered=db.execute(
                "SELECT o.operation_key,o.outcome_state FROM jobs j INDEXED BY bge_pending "
                "JOIN rkb_control_operations o ON o.operation_key=json_extract(j.identity,'$.operation_key') "
                "WHERE j.state='pending' AND j.kind='source_command' AND j.result IS NULL "
                "AND j.actor=o.person_id AND j.idempotency='source-command:'||o.operation_key "
                "AND json_extract(j.identity,'$.command_sha256')=o.command_sha256 "
                "AND json_extract(j.identity,'$.database_generation')=o.database_generation "
                "AND json_extract(j.identity,'$.sequence')=o.sequence "
                "AND o.database_generation=? AND o.sequence<=? "
                "AND o.seal_state='ACCEPTED' AND o.apply_state IN ('APPLIED','REJECTED_PRECONDITION') "
                "AND o.outcome_state IN ('NOT_SENT','DURABLE') ORDER BY j.created,j.id LIMIT 16",
                (coverage.database_generation,coverage.applied_sequence)).fetchall()
        settled=[]
        for row in recovered:
            settled.extend(await self.config.spool._write(
                self.config.spool._settle_recovered_jobs,row['operation_key'],
                None if row['outcome_state']=='DURABLE' else coverage))
        for job in settled:self.config.queue._notify_result(job)
        if settled:
            self.config.queue.shared_reads.wake()
            _LOG.info('source_recovered_queue_settled run_id=%s applied_seq=%s count=%s',
                coverage.binding.run_id,coverage.applied_sequence,len(settled))
        return tuple(settled)

    def _kick_dataset_checkpoint(self,binding,*,dataset):
        # A terminal native Case APPLIED or REJECTED_PRECONDITION after the
        # restored Dataset cursor blocks the next book packet until Saved.
        # Request the existing planned-stop capture only for a verified cursor;
        # UNKNOWN, incomplete and durable outcomes retain the normal policy.
        # A covering retained publication already owns this urgent save;
        # reconcile it on the existing cadence instead of forcing new archives.
        if dataset:
            with self.config.queue.connect(write=False) as db:
                case_terminal=db.execute(
                    "SELECT 1 FROM rkb_control_operations AS op INDEXED BY rkb_control_pending "
                    "WHERE outcome_state<>'DURABLE' AND sequence<=? "
                    "AND seal_state='ACCEPTED' AND apply_state IN ('APPLIED','REJECTED_PRECONDITION') AND outcome_state='NOT_SENT' "
                    "AND json_extract(CAST(command_bytes AS TEXT),'$.route') LIKE 'disagreement.%' "
                    "AND NOT EXISTS (SELECT 1 FROM rkb_dataset_seed s WHERE s.provider_ref=? "
                    "AND s.state IN ('publishing','published') AND s.package_json IS NOT NULL "
                    "AND json_extract(s.package_json,'$.database_generation')=op.database_generation "
                    "AND json_extract(s.package_json,'$.base_sequence')>=op.sequence) LIMIT 1",
                    (self.coverage.applied_sequence,self.dataset_checkpoints.store.publisher.ref)).fetchone() is not None
            if case_terminal:
                self.dataset_checkpoints.kick(binding,planned_stop=True)
                return
        self.dataset_checkpoints.kick(binding)

    def _coverage_idle(self):
        """Nothing new to verify and ample time left on the current proof.

        Re-observing an unchanged native prefix every tick only adds WSS/queue
        work and PG SHARE locks; the proof keeps its own deadline and any new
        accepted/applied command, pending restriction or write still extends.
        """
        c=self.coverage;spool=self.config.spool
        verifier=getattr(c,'verifier',None);deadline=getattr(c,'deadline',None)
        if verifier is None or deadline is None:return False
        margin=2*self.config.refresh_seconds+getattr(verifier,'timeout_seconds',10)
        return (deadline-verifier.clock()>margin and not c.pending and not spool._writing
                and spool._source_anchor is c
                and c.applied_sequence==c.accepted_sequence==spool._source_covered_sequence)

    async def refresh(self):
        if self.dataset_seed is not None and self.dataset_seed.published():
            # The one-time seed is finished. Do not keep polling S3 as a live
            # journal while the controller prepares the Dataset restore.
            self.coverage=None;self.gate.invalidate()
            return False
        """Maintenance only; public reads use the PG binding independently."""
        if not self.running or self.closed:return False
        phase = 'runtime_rotation_check'
        try:
            if (self.dataset_checkpoints is not None and self.config.writer_owner is not None
                    and not self.restart_requested):
                with self.config.queue.connect(write=False) as db:
                    run_id=db.execute('SELECT current_run FROM control WHERE id=1').fetchone()[0]
                    runtime=self.config.queue._runtime_row(db,run_id) if run_id else None
                if (run_id and run_id!=self.config.writer_owner.run_id and runtime is not None
                        and runtime['expected_json'] and (self.config.queue.path.parent/'bge-launches'/run_id/'target.json').is_file()):
                    # Graceful ASGI shutdown, then a nonzero process exit lets
                    # the existing systemd Restart=on-failure rebuild normally.
                    import os,signal
                    self.restart_requested=True
                    _LOG.info('target_source_rotation state=restart run_id=%s',run_id)
                    # Uvicorn re-raises captured signals after cleanup. SIGINT
                    # returns through its KeyboardInterrupt handler, allowing
                    # main to select the systemd restart exit status below.
                    os.kill(os.getpid(),signal.SIGINT)
                    return False
            phase = 'writer_publication_reconcile'
            owner=self.config.writer_owner
            if owner is not None:
                # Read back an owned UNKNOWN publication even if its worker
                # disconnected, before restore/current-runtime checks reject it.
                with self.config.queue.connect(write=False) as db:
                    pending=db.execute('SELECT 1 FROM rkb_writer_control WHERE run_id=? AND writer_generation=? AND publication_json IS NOT NULL',
                        (owner.run_id,self.config.writer_generation)).fetchone()
                if pending:await owner.reconcile(self.config.spool.journal.store)
            phase = 'source_restore'
            if self.restorer is not None and not self.restorer.complete:
                await self.restorer.refresh()
            phase = 'current_runtime_binding'
            try:
                binding=await asyncio.to_thread(current_binding,self.config.queue)
            except TargetUnavailable:
                if self.binding is not None and self.checkpoint_binding_current(self.binding):
                    return False  # Retain the verified prefix for this current writer's final checkpoint.
                # The migrated worker can reconnect before its lost receipt
                # advances our observed version. Reconcile that original job
                # through existing pre-ready authority, then resume READY.
                self.schema_migrations.resume_attachment()
                raise
            phase = 'writer_ensure_current'
            if self.config.writer_owner is not None:
                await self.config.writer_owner.ensure_current(self.config.spool.journal)
            if not self.binding_current(binding):raise PermissionError('current writer binding unavailable')
            phase = 'native_history_coverage'
            dataset=self.restorer is not None and self.dataset_checkpoints is not None
            if dataset:
                coverage=await self._dataset_coverage(binding)
            elif binding==self.binding and self.coverage is not None and self.coverage.current():
                if getattr(self.history,'_native_prefix',False) is None:
                    # A schema promotion deliberately retires the native prefix.
                    # Delta verification cannot use it; rebuild in this tick.
                    coverage=await self.history.restore(self.binding)
                else:
                    coverage=self.coverage if self._coverage_idle() else await self.history.extend(self.binding)
            else:
                # Only a different runtime/binding revokes an in-flight PG read.
                # A failed history renewal must not invalidate a healthy read
                # ticket every maintenance tick on the same native database.
                changed=binding!=self.binding
                self.coverage=None
                if changed:
                    self.gate.invalidate()
                    if self.geo_gate is not None:self.geo_gate.invalidate()
                    self.case_gate.invalidate()
                self.binding=binding
                coverage=await self.history.restore(binding)
            if not coverage.current() or not self.binding_current(self.binding):
                raise PermissionError('native history proof no longer current')
            self.coverage=coverage
            if self.schema_migrations.pending() is not None:
                # Dataset upload/readback may take minutes; keep ordinary
                # history/read coverage refreshing beside the same barrier.
                self.schema_migrations.kick(self.binding)
                return self.reads_current()
            if dataset:await self._settle_restored_source_jobs(coverage)
            phase = 'native_intake_recovery'
            importer=getattr(self,'importer',None)
            if importer is not None and importer.native_intake is not None:
                await importer.native_intake.recover_packets()
            phase = 'dataset_checkpoint_kick'
            if self.dataset_checkpoints is not None:
                # Kaggle Dataset can take minutes to become ready. Capture
                # continues through the existing background owner, never
                # holding the source-history maintenance tick or import stage.
                self._kick_dataset_checkpoint(self.binding,dataset=dataset)
            phase = 'dataset_seed_capture'
            if self.dataset_seed is not None:
                await self.dataset_seed.capture_once(self.binding)
                # Seed publication does not authorize an S3-backed importer.
                # Keep new writes pending until Dataset cold restore is wired.
                self.coverage=None;self.gate.invalidate()
                return False
            if self.snapshot is not None:self.snapshot.kick(self.binding)
            if self.geo_installer is not None:self.geo_installer.kick(self.binding)
            if self.reads_current():
                # Mark the original demand complete only after the full
                # verified history/read gate is current, never at BGE heartbeat.
                self.config.queue.finish_startup(binding.run_id)
            _LOG.info('target_source_routing state=ready connection_generation=%s module_file=%s',
                binding.connection_generation,__file__)
            return True
        except asyncio.CancelledError:
            self.coverage=None
            # A cancelled maintenance/history attempt does not invalidate a
            # concurrent read of the same live PG generation.
            raise
        except Exception as exc:
            self.coverage=None
            # Verification failure closes writes only. Existing read tickets
            # retain their independent current-binding/actor fences.
            context = _target_routing_error_context(exc)
            owner = self.config.writer_owner
            retained = getattr(self, 'binding', None)
            _LOG.warning(
                'target_source_routing state=closed phase=%s reason=%s code=%s cause_type=%s '
                'missing_attribute=%s attribute_owner=%s trace=%s owner_type=%s '
                'retained_run_id=%s runtime_incarnation=%s connection_generation=%s writer_generation=%s module_file=%s',
                phase, type(exc).__name__, context['code'], context['cause_type'],
                context['missing_attribute'], context['attribute_owner'], context['trace'],
                type(owner).__name__ if owner is not None else 'none',
                getattr(retained, 'run_id', 'unknown'),
                getattr(retained, 'runtime_incarnation', 'unknown'),
                getattr(retained, 'connection_generation', 'unknown'),
                self.config.writer_generation,
                __file__,
            )
            return False

    async def _maintain(self,*,initial=False):
        if initial:await self.refresh()
        while True:
            await asyncio.sleep(self.config.refresh_seconds)
            await self.refresh()

    async def before_planned_stop(self,run_id,connection_generation):
        """Await current Dataset outcome on the EXISTING authenticated STOP path.

        Do not extend the nine-hour run for provider publication. A former
        writer may await its already-started task but cannot create a new
        archive after attachment retirement; failure is reported, not Saved.
        """
        checkpoint=self.dataset_checkpoints
        if checkpoint is None:return None
        # During a normal successor rotation self.binding can already point
        # to the NEW run. Still await the exact existing old-run checkpoint
        # task; never use that old task to grant a new capture/promotion.
        if (self.binding is None and self.restorer is not None and not self.restorer.complete
                and self.restorer.writer.current(database_generation=self.restorer.database.database_generation,
                    writer_generation=self.config.writer_generation)):
            await self.refresh()
        binding=self.binding or (self.restorer.binding
            if self.restorer is not None and self.restorer.complete else None)
        if binding is not None and binding.run_id==run_id:
            try:current=current_binding(self.config.queue,allow_draining=True)
            except TargetUnavailable:raise RuntimeError('dataset_checkpoint_stop_binding_changed') from None
            if (current.run_id,current.runtime_incarnation,current.connection_generation)!=(
                    run_id,binding.runtime_incarnation,connection_generation):
                raise RuntimeError('dataset_checkpoint_stop_binding_changed')
            self.restorer.dispatch.bind_attachment(current)
            self.coverage=await self._dataset_coverage(current)
            binding=self.binding
        if (binding is None or binding.run_id!=run_id
                or binding.connection_generation!=connection_generation):
            binding=getattr(checkpoint,'_task_binding',None)
            task=getattr(checkpoint,'_task',None)
            if (binding is None or task is None
                    or binding.run_id!=run_id
                    or binding.connection_generation!=connection_generation):
                raise RuntimeError('dataset_checkpoint_stop_binding_changed')
        queue=self.config.queue
        with queue.connect(write=False) as db:
            run=db.execute('SELECT started,ready_at,diagnostics FROM runs WHERE id=?',(run_id,)).fetchone()
        if run is None:
            raise RuntimeError('dataset_checkpoint_stop_run_missing')
        from .bge_queue import runtime_started
        remaining=9*3600-(queue.clock()-runtime_started(run))
        if remaining<=0:
            raise TimeoutError('dataset_checkpoint_nine_hour_limit')
        async with asyncio.timeout(remaining):
            importer=getattr(self,'importer',None)
            if importer is not None and importer.native_intake is not None:
                await importer.native_intake.recover_packets()
            return await checkpoint.before_stop(binding)

    @asynccontextmanager
    async def lifespan(self,server):
        if self.running or self.closed:raise RuntimeError('one target service lifespan required')
        self.running=True
        try:
            if self.restorer is None:await self.refresh()
            self._maintenance=asyncio.create_task(self._maintain(initial=self.restorer is not None),name='rkb-source-history-maintenance')
            yield self
        finally:
            # Cooperative shutdown still requests the existing forced
            # checkpoint before retiring the current writer. An unavailable
            # Dataset leaves the old saved_seq truthful and the local tail
            # intact; provider STOP is never misrepresented as a new Saved.
            if (self.dataset_checkpoints is not None and self.binding is not None
                    and self.reads_current()):
                try:
                    await self.before_planned_stop(self.binding.run_id,self.binding.connection_generation)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    _LOG.warning('target_dataset_checkpoint state=stop_pending reason=%s',type(exc).__name__)
            self.running=False;self.coverage=None;self.gate.invalidate()
            if self.geo_gate is not None:self.geo_gate.invalidate()
            self.case_gate.invalidate()
            if self._maintenance is not None:
                self._maintenance.cancel()
                try:await self._maintenance
                except asyncio.CancelledError:pass
            if self.dataset_checkpoints is not None:await self.dataset_checkpoints.aclose()
            await self.schema_migrations.aclose()
            if self.geo_installer is not None:await self.geo_installer.aclose()
            if self.snapshot is not None:await self.snapshot.aclose()
            if self.restorer is not None:await self.restorer.aclose()
            if self.editorial is not None:await self.editorial.aclose()
            try:await self.source_dispatch.aclose()
            finally:
                self.closed=True
                self.admission.close()
                self.config.spool.close()
                if self.config.writer_owner is not None:self.config.writer_owner.close()
