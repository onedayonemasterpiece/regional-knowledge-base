"""Controller composition over synthetic fixed native phases; no provider/PG."""
import base64
from contextlib import asynccontextmanager
from dataclasses import asdict,replace
import json
import logging
import sys
from types import SimpleNamespace

import pytest

from regional_knowledge.kaggle_apply import ApplyReceipt
from regional_knowledge.kaggle_owned_pg import OwnedDatabase
from regional_knowledge.kaggle_pg_snapshot_native import BlobRef,SnapshotError,SnapshotLimits,encode,sha
from regional_knowledge.pg_snapshot_recovery import PhysicalSnapshotRecovery,S3SnapshotTransport
from test_control_spool import env,accept,SOURCE,VERSIONS
from test_source_history_verifier import Pg,verifier
from test_source_read_gate import binding
from test_participants import people


def versions():
    return dict(schema_version=16,server_version_num=170006,pgvector_version='0.8.2',catalog_sha256=sha(b'catalog'),
        model_sha256='1'*64,tokenizer_sha256='2'*64,schema_revision=VERSIONS.schema,
        function_revision=VERSIONS.function,executor_revision=VERSIONS.executor)


class Transport:
    def __init__(self,blob):self.blob=blob;self.verifications=[]
    async def verify(self,ref):
        assert ref==self.blob;self.verifications.append(ref)


class Native:
    def __init__(self,e,blob):self.e,self.blob=e,blob;self.events=[];self.database=None;self.final=None
    async def capture(self,b,**kwargs):
        self.events.append('capture')
        return dict(database_generation='db-source',writer_generation='writer-1',applied_sequence=0,
            applied_prefix_sha256='a'*64,versions=kwargs['versions'],blob=asdict(self.blob),system_identifier='synthetic-system',
            file_count=3,unpacked_bytes=100,inventory_sha256='b'*64,backup_manifest_sha256='c'*64,
            native_tools={n:dict(path='/synthetic/'+n,size=1,sha256='d'*64,version_output='PG17')
                          for n in ('pg_basebackup','pg_verifybackup','postgres')})
    async def prepare(self,b,**kwargs):
        assert any('/recovery-intents/' in key for key in self.e.store.objects)
        self.events.append('prepare');self.database=kwargs['database'];return 'retained-native-session'
    async def apply(self,b,handle,**kwargs):
        assert handle=='retained-native-session' and kwargs['command_bytes']==self.e.cmd.encode()
        assert kwargs['original_pg_writer']=='writer-1'
        assert set(kwargs)=={'command_bytes','accepted','handler_sha256','original_pg_writer'}|(
            {'retained_rejection'} if getattr(self,'retained',False) else set())
        if getattr(self,'retained',False):assert kwargs['retained_rejection']['outcome_b64']==base64.b64encode(b'exact synthetic committed native outcome').decode()
        self.events.append('apply');body=b'exact synthetic committed native outcome'
        c=self.e.cmd
        return dict(database_generation='db-source',operation_key=c.operation_key,sequence=c.sequence,
            command_sha256=sha(c.encode()),status='rejected_precondition',outcome_sha256=sha(body),
            duplicate=False,outcome_b64=base64.b64encode(body).decode())
    async def finish(self,b,handle,**kwargs):
        assert self.e.journal.prefix+'/outcomes/'+sha(self.e.cmd.operation_key.encode()) in self.e.store.objects
        self.events.append('rollover-and-readiness');self.final=json.loads(kwargs['control_bytes'])
        return 'opaque-native-capability-reference'
    async def verify_initialized(self,b,reference):
        assert reference=='opaque-native-capability-reference'
        return dict(database=self.database,identity=['run','nonce','inc'],applied_sequence=1,schema_version=self.database['schema_version'])


@asynccontextmanager
async def guard(binding):yield


def decoder(wire):
    value=dict(wire);outcome=base64.b64decode(value.pop('outcome_b64'))
    assert sha(outcome)==value['outcome_sha256']
    return ApplyReceipt(**value,outcome=outcome),{}


@pytest.mark.asyncio
@pytest.mark.parametrize('size,level',[(79,logging.INFO),(80,logging.WARNING),(100,logging.WARNING)])
async def test_snapshot_capture_reports_archive_capacity(env,monkeypatch,caplog,size,level):
    pg=Pg();b=binding();history=verifier(env,pg,b,monkeypatch)
    await history.establish_genesis(b)
    blob=BlobRef(env.journal.prefix+'/snapshots/blobs/'+'a'*64,size,'a'*64,'"native-version-1"')
    controller=PhysicalSnapshotRecovery(env.journal,Transport(blob),Native(env,blob),
        registry=env.registry,history_verifier=history,maintenance_guard=guard,
        current=lambda value:value is b,private_storage_current=lambda:True,
        limits=SnapshotLimits(max_archive_bytes=100))
    with caplog.at_level(logging.INFO,logger='regional_knowledge.pg_snapshot_recovery'):
        await controller.create_base(b,versions=versions(),writer_generation='writer-1')
    record=next(r for r in caplog.records if r.getMessage().startswith('snapshot_base_sealed '))
    assert record.levelno==level
    assert f'bytes={size} archive_limit_bytes=100 archive_ratio={size/100:.3f}' in record.getMessage()


@pytest.mark.asyncio
@pytest.mark.parametrize('retained',[False,True])
async def test_snapshot_manifest_tail_remote_outcome_rollover_pointer_order(env,monkeypatch,retained):
    pg=Pg();b=binding();history=verifier(env,pg,b,monkeypatch)
    await history.establish_genesis(b)
    blob=BlobRef(env.journal.prefix+'/snapshots/blobs/'+'a'*64,123,'a'*64,'"native-version-1"')
    native=Native(env,blob);transport=Transport(blob)
    controller=PhysicalSnapshotRecovery(env.journal,transport,native,registry=env.registry,history_verifier=history,
        maintenance_guard=guard,current=lambda value:value is b,private_storage_current=lambda:True)
    base=await controller.create_base(b,versions=versions(),writer_generation='writer-1')
    assert base.last_sequence==0 and not any(key.endswith('/snapshots/current') for key in env.store.objects)
    await accept(env);env.store.writer='writer-2'
    old_identity=dict(operation_key=env.cmd.operation_key,command_sha256=sha(env.cmd.encode()),
        database_generation='db-source',writer_generation='writer-1',sequence=env.cmd.sequence)
    with env.q.connect() as db:
        db.execute("insert into jobs(id,actor,idempotency,kind,texts,identity,state,created,updated,attempt) values(?,?,?,?,?,?,?,?,?,?)",
            ('old-accepted-job',env.cmd.person_id,'source-command:'+env.cmd.operation_key,'source_command','[]',
             json.dumps(old_identity),'pending',1.,1.,1))
    await env.spool.mark_apply_sent(env.cmd.operation_key)
    native.retained=retained
    if retained:
        from test_control_spool import receipt
        original=receipt(env.cmd,status='rejected_precondition')
        original=replace(original,outcome=b'exact synthetic committed native outcome',
            outcome_sha256=sha(b'exact synthetic committed native outcome'))
        await env.spool.record_apply(env.cmd.operation_key,original)
    from regional_knowledge.kaggle_source_commands import receipt_wire
    monkeypatch.setitem(sys.modules,'regional_knowledge.kaggle_source_commands',SimpleNamespace(decode_receipt=decoder,receipt_wire=receipt_wire))
    database=OwnedDatabase('VERIFIED_INITIALIZED', 'db-source', 'writer-2', '/kaggle/temp/restore/socket', 'rkb', ownership_evidence='synthetic-owned-restore')
    proof=await controller.recover(base, b, database=database, expected_versions=versions(), identity=('run', 'nonce', 'inc'), operation_key='recovery-1')
    assert native.events==['capture','prepare','apply','rollover-and-readiness']
    assert proof.applied_sequence==1 and json.loads(proof.control)['heads'][0][0]==SOURCE
    restored=await env.spool.get(env.cmd.operation_key)
    assert restored.apply_state=='REJECTED_PRECONDITION' and restored.outcome_state=='DURABLE'
    with env.q.connect(write=False) as db:
        job=db.execute("select state,result,identity from jobs where id='old-accepted-job'").fetchone()
        assert job['state']=='done' and json.loads(job['result'])['remote_outcome_durable'] is True
        assert json.loads(job['identity'])==old_identity  # Original writer/actor/bytes remain audit evidence.
    assert json.loads(proof.control)['heads'][0][3]==1
    assert len(transport.verifications)==2
    with pytest.raises(SnapshotError,match='proof_unknown'):
        await replace(proof).verify_for(database,'run','nonce','inc')
    new_binding=binding();controller.current=lambda value:value is new_binding
    with pytest.raises(SnapshotError,match='current_private_authority'):
        await proof.verify_for(database,'run','nonce','inc')
    assert await controller.rebind(proof,new_binding) is proof
    pointer=await controller.promote(proof,new_binding,expected_token=None)
    assert json.loads(pointer.data)['verified_cursor']==1
    assert json.loads(pointer.data)['manifest']==base.wire()


@pytest.mark.asyncio
async def test_tail_uses_exact_ancestor_and_original_revisions(env,monkeypatch):
    from test_control_spool import withdraw
    pg=Pg();b=binding();history=verifier(env,pg,b,monkeypatch)
    first=await accept(env)
    await accept(env,withdraw(env.p.owner.subject,2),predecessor=await env.journal.head())
    controller=PhysicalSnapshotRecovery(env.journal,None,None,registry=env.registry,history_verifier=history,
        maintenance_guard=guard,current=lambda value:True,private_storage_current=lambda:True)
    tail=[item async for item in controller._tail(await env.journal.head(),first.manifest,1)]
    assert len(tail)==1 and tail[0][0].sequence==2
    assert tail[0][0].schema_revision==VERSIONS.schema
    assert tail[0][1].manifest.last_sequence==2
    with pytest.raises(SnapshotError):
        [item async for item in controller._tail(None,first.manifest,1)]



@pytest.mark.asyncio
async def test_tail_replays_all_5000_saved_commands_without_budget(env):
    from regional_knowledge.recovery_journal import ObjectRef
    from types import SimpleNamespace as NS

    segments = {}
    previous = None
    for end in range(100, 5001, 100):
        ref = ObjectRef('synthetic/segment-' + str(end), sha(str(end).encode()), 1, end)
        raws = [replace(env.cmd, sequence=i, operation_key='saved-' + str(i)).encode()
            for i in range(end - 99, end + 1)]
        segments[ref] = (previous, raws)
        previous = ref

    async def read_segment(ref):
        return segments[ref]

    controller = PhysicalSnapshotRecovery(NS(read_segment=read_segment), None, None,
        registry=env.registry, history_verifier=None, maintenance_guard=guard,
        current=lambda value: True, private_storage_current=lambda: True)
    import inspect
    pending = controller._tail(NS(reference=previous), None, 0)
    tail = await pending if inspect.isawaitable(pending) else [item async for item in pending]
    assert [command.sequence for command, _ in tail] == list(range(1, 5001))


@pytest.mark.asyncio
async def test_s3_blob_verification_streams_and_rejects_hash_version_and_private_errors():
    from test_recovery_s3 import fixture,PREFIX,Body,BotoFailure
    client,authority,store=fixture();data=b'synthetic-private-backup'
    client.objects[PREFIX+'blob']=(data,'"v1"')
    transport=S3SnapshotTransport(store);ref=BlobRef(PREFIX+'blob',len(data),sha(data),'"v1"')
    await transport.verify(ref)
    with pytest.raises(SnapshotError):await transport.verify(replace(ref,native_version='"v2"'))
    with pytest.raises(SnapshotError):await transport.verify(replace(ref,sha256='f'*64))
    client.get_failure=BotoFailure('AccessDenied',403)
    with pytest.raises(Exception) as caught:await transport.verify(ref)
    assert 'do-not-echo-provider-message' not in str(caught.value)


@pytest.mark.asyncio
@pytest.mark.parametrize('known',[False,True])
async def test_replica_restore_reuses_verified_phases_without_canonical_journal_or_job_mutation(env,monkeypatch,known):
    pg=Pg();b=binding();history=verifier(env,pg,b,monkeypatch)
    await history.establish_genesis(b)
    blob=BlobRef(env.journal.prefix+'/snapshots/blobs/'+'a'*64,123,'a'*64,'"native-version-1"')
    class ReplicaNative(Native):
        async def prepare(self,b,**kwargs):
            self.events.append('prepare');self.database=kwargs['database'];return 'retained-native-session'
        async def finish(self,b,handle,**kwargs):
            self.events.append('rollover-and-readiness');self.final=json.loads(kwargs['control_bytes'])
            return 'opaque-native-capability-reference'
        async def verify_initialized(self,b,reference):
            return dict(database=self.database,identity=['run','nonce','inc'],applied_sequence=self.final['sequence'],schema_version=self.database['schema_version'])
    native=ReplicaNative(env,blob)
    controller=PhysicalSnapshotRecovery(env.journal,Transport(blob),native,registry=env.registry,
        history_verifier=history,maintenance_guard=guard,current=lambda value:value is b,
        private_storage_current=lambda:True)
    base=await controller.create_base(b,versions=versions(),writer_generation='writer-1')
    await accept(env)
    if known:
        from test_control_spool import receipt
        body=b'exact synthetic committed native outcome'
        original=replace(receipt(env.cmd,status='rejected_precondition'),outcome=body,outcome_sha256=sha(body))
        await env.spool.mark_apply_sent(env.cmd.operation_key)
        await env.spool.record_apply(env.cmd.operation_key,original)
        native.retained=True
    before=dict(env.store.objects)
    with env.q.connect(write=False) as db:
        row_before=tuple(db.execute('SELECT * FROM rkb_control_operations WHERE operation_key=?',(env.cmd.operation_key,)).fetchone())
    database=OwnedDatabase(mode='VERIFIED_INITIALIZED',database_generation='db-source',writer_generation='reader-one',
        socket='/kaggle/temp/restore/socket',dbname='rkb',schema_version=16,ownership_evidence='synthetic-private-replica')
    from regional_knowledge.kaggle_source_commands import receipt_wire
    monkeypatch.setitem(sys.modules,'regional_knowledge.kaggle_source_commands',SimpleNamespace(decode_receipt=decoder,receipt_wire=receipt_wire))
    proof=await controller.recover_replica(base,b,database=database,expected_versions=versions(),
        identity=('run','nonce','inc'),operation_key='same-replica-restore')
    assert proof.applied_sequence==int(known) and env.store.objects==before
    with env.q.connect(write=False) as db:
        assert tuple(db.execute('SELECT * FROM rkb_control_operations WHERE operation_key=?',(env.cmd.operation_key,)).fetchone())==row_before
    assert native.events==['capture','prepare']+(['apply'] if known else [])+['rollover-and-readiness']
    with pytest.raises(SnapshotError,match='replica_cannot_promote_writer'):
        await controller.promote(proof,b,expected_token=None)
    assert env.store.objects==before
