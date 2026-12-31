import json
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from regional_knowledge.kaggle_dataset_base import DatasetFile
from regional_knowledge.kaggle_dataset_checkpoint import SourceDatasetCheckpoints
from regional_knowledge.kaggle_pg_snapshot_native import encode,sha
from test_dataset_recovery_store import prepared
from test_control_spool import env,people,receipt


@pytest.mark.asyncio
@pytest.mark.parametrize('advance_sequence',[True,False])
async def test_work_cycle_waits_for_quiet_then_resumes_published_version_after_lost_native_readback(tmp_path,monkeypatch,advance_sequence):
    p=prepared(tmp_path);store=p.store;clock=[0.];calls=[]
    base_sequence=8 if advance_sequence else 7
    if not advance_sequence:
        assert await store.put_if_absent(p.prefix+'outcomes/late',b'late outcome bytes')
    control=encode(dict(database_generation='db',sequence=base_sequence))
    archive=replace(p.checkpoint.archive,name='pg-'+64*'a'+'.blob')
    manifest=encode(dict(database_generation='db',applied_sequence=base_sequence,
        blob=dict(size=archive.size,sha256=archive.sha256),
        source_control=dict(key=p.prefix+'source-base-control/'+sha(control),sha256=sha(control))))
    journal=store.export_control()
    def pin(name,data):return DatasetFile(name,len(data),sha(data))
    checkpoint=replace(p.checkpoint,dataset_version=2,base_sequence=base_sequence,archive=archive,
        manifest=pin('base-manifest.json',manifest),control=pin('source-control.json',control),
        journal=pin('journal-control.json',journal))
    class Publisher:
        ref=p.publisher.ref
        def version_created_at(self,version):return 0.
        def read_control(self,file,*,version):
            assert version==2
            return {'base-manifest.json':manifest,'source-control.json':control,'journal-control.json':journal}[file.name]
    store.publisher=Publisher()
    with p.q.connect() as db:
        db.execute('CREATE TABLE rkb_control_spool_meta(id INTEGER PRIMARY KEY,sequence INTEGER)')
        db.execute('INSERT INTO rkb_control_spool_meta VALUES(1,?)',(base_sequence,))
        db.execute('CREATE TABLE rkb_control_operations(operation_key TEXT,sequence INTEGER,seal_state TEXT,apply_state TEXT,outcome_state TEXT)')
    proof=NS(applied_sequence=base_sequence,accepted_sequence=base_sequence)
    versions=dict(schema_version=16,server_version_num=170010,pgvector_version='0.8.2',catalog_sha256='a'*64,
        model_sha256='b'*64,tokenizer_sha256='c'*64,schema_revision='schema11',
        function_revision='geo6',executor_revision='executor1')
    class Batch:
        def __init__(self,startup,config,publisher):self.config=config;self.tickets=NS()
        async def capture_once(self,binding):
            with p.q.connect() as db:
                if db.execute('SELECT 1 FROM rkb_dataset_seed WHERE operation_key=?',(self.config.operation_key,)).fetchone():return 2
                calls.append('capture_and_publish')
                package=dict(database_generation='db',base_sequence=base_sequence,manifest_sha256=checkpoint.manifest.sha256,
                    previous_version=1,files=[dict(name=f.name,size=f.size,sha256=f.sha256)
                        for f in (checkpoint.manifest,archive,checkpoint.control,checkpoint.journal)])
                db.execute('INSERT INTO rkb_dataset_seed VALUES(?,?,?,?,?)',
                    (self.config.operation_key,Publisher.ref,'published',json.dumps(package),2))
            return 2
    monkeypatch.setattr('regional_knowledge.kaggle_dataset_checkpoint._WorkCycleCapture',Batch)
    async def request(binding,phase,args,**kwargs):
        calls.append('native_verify')
        assert phase=='dataset_verify' and args['checkpoint']==checkpoint.wire()
        if calls.count('native_verify')==1:raise TimeoutError('readback lost; publication already happened')
        return dict(dataset_ref=Publisher.ref,dataset_version=2,base_sequence=base_sequence,
            archive_sha256=archive.sha256,archive_size=archive.size)
    startup=NS(config=NS(queue=p.q,spool=NS(journal=NS(store=store,prefix=p.prefix.rstrip('/'))),
        source_restore=NS(versions=versions),history_adapter=NS(database=NS(**versions))),
        coverage=proof,history=NS(schema_version=16,catalog_hash=versions['catalog_sha256']),
        restorer=NS(dispatch=NS(request=request)),binding_current=lambda binding:True)
    startup.checkpoint_binding_current=startup.binding_current
    owner=SourceDatasetCheckpoints(startup,clock=lambda:clock[0],wall_clock=lambda:clock[0],quiet_seconds=30)
    assert not await owner.refresh('binding')
    clock[0]=29
    assert not await owner.refresh('binding') and not calls
    clock[0]=31
    from regional_knowledge.kaggle_dataset_checkpoint import CheckpointPending
    with pytest.raises(CheckpointPending) as pending:await owner.refresh('binding')
    assert type(pending.value.__cause__) is TimeoutError and pending.value.args[0]=='TimeoutError'
    assert store.latest_checkpoint.dataset_version==1
    # A restarted owner resumes that exact published package; it cannot publish
    # version 3 just because version 2's native readback response was lost.
    again=SourceDatasetCheckpoints(startup,clock=lambda:clock[0],wall_clock=lambda:clock[0])
    assert await again.refresh('binding')
    assert store.latest_checkpoint==checkpoint
    assert calls==['capture_and_publish','native_verify','native_verify']
    assert not await again.refresh('binding')


@pytest.mark.asyncio
async def test_capture_materializes_crash_gap_outcome_before_export_and_keeps_it_pending(tmp_path,env):
    from regional_knowledge.kaggle_dataset_checkpoint import _WorkCycleCapture
    from regional_knowledge.recovery_journal import RecoveryJournal
    p=prepared(tmp_path);journal=RecoveryJournal(p.store,stream='stream')
    command=env.cmd
    seal=await journal.seal([command],predecessor=None,writer_generation='writer')
    native=receipt(command,database='db')
    with p.q.connect() as db:
        db.execute('CREATE TABLE rkb_control_operations(operation_key TEXT,sequence INTEGER,seal_state TEXT,'
            'apply_state TEXT,outcome_state TEXT,outcome_sha256 TEXT)')
        db.execute('INSERT INTO rkb_control_operations VALUES(?,?,?,?,?,?)',
            (command.operation_key,1,'ACCEPTED','APPLIED','NOT_SENT',native.outcome_sha256))
    async def get(key):
        assert key==command.operation_key
        return NS(command=command,accepted=seal,apply_receipt=native,database_generation='db')
    proof=NS(current=lambda:True,accepted_sequence=1,applied_sequence=1,pending=('not remotely saved',))
    batch=_WorkCycleCapture.__new__(_WorkCycleCapture);batch.queue=p.q
    batch.startup=NS(config=NS(writer_generation='writer',spool=NS(journal=journal,get=get,_source_covered_sequence=1)),
        restorer=NS(physical=NS(limits=NS(max_receipts=100))))
    key=journal.prefix+'/outcomes/'+sha(command.operation_key.encode())
    assert await p.store.read(key,max_bytes=8192) is None
    assert not batch._prefix_ready(proof)
    await batch._prepare_prefix(proof)
    stored=await p.store.read(key,max_bytes=8192)
    assert stored is not None and batch._prefix_ready(proof)
    assert not p.store.remote_durable(key,stored.data)
    assert json.loads(stored.data)['outcome_sha256']==native.outcome_sha256
    assert key in {o['key'] for o in json.loads(p.store.export_control())['objects']}
    with p.q.connect(write=False) as db:
        assert db.execute('SELECT outcome_state FROM rkb_control_operations').fetchone()[0]=='NOT_SENT'


@pytest.mark.asyncio
async def test_prepare_prefix_reconciles_sent_unknown_outcome_with_same_operation_key(tmp_path,people):
    from regional_knowledge.control_spool import ControlSpool
    from regional_knowledge.kaggle_dataset_checkpoint import _WorkCycleCapture
    from regional_knowledge.kaggle_apply import HandlerRegistry
    from regional_knowledge.recovery_journal import RecoveryJournal
    from test_control_spool import handler,withdraw

    p=prepared(tmp_path);journal=RecoveryJournal(p.store,stream='stream')
    spool=ControlSpool(p.q,people.registry,journal,HandlerRegistry([handler()]))
    command=withdraw(people.owner.subject)
    try:
        await spool.stage_source_withdraw(people.admin,command,database_generation='db')
        await spool.seal(people.admin,command.operation_key,predecessor=None,writer_generation='writer')
        native=receipt(command,database='db')
        await spool.record_apply(command.operation_key,native)
        await spool._write(spool._outcome_sent,command.operation_key)
        with p.q.connect(write=False) as db:
            row=db.execute('SELECT sequence,seal_state,apply_state,outcome_state FROM rkb_control_operations '
                'WHERE operation_key=?',(command.operation_key,)).fetchone()
        assert tuple(row)==(1,'ACCEPTED','APPLIED','SENT_UNKNOWN')

        spool._source_covered_sequence=1
        proof=NS(current=lambda:True,accepted_sequence=1,applied_sequence=1,pending=('outcome not Dataset-covered',))
        startup=NS(config=NS(queue=p.q,spool=spool,writer_generation='writer'),
            restorer=NS(physical=NS(limits=NS(max_receipts=100))))
        batch=_WorkCycleCapture.__new__(_WorkCycleCapture)
        batch.startup=startup;batch.queue=p.q

        await batch._prepare_prefix(proof)

        entry=await spool.get(command.operation_key)
        assert entry.outcome_state=='NOT_SENT'
        outcome_key=journal.prefix+'/outcomes/'+sha(command.operation_key.encode())
        stored=await p.store.read(outcome_key,max_bytes=8192)
        assert stored is not None and not p.store.remote_durable(outcome_key,stored.data)
        outcome=json.loads(stored.data)
        assert (outcome['operation_key'],outcome['sequence'],outcome['outcome_sha256'])==(
            command.operation_key,1,native.outcome_sha256)
        assert batch._prefix_ready(proof)
        with p.q.connect(write=False) as db:
            rows=db.execute('SELECT operation_key,outcome_state FROM rkb_control_operations').fetchall()
        assert [(row['operation_key'],row['outcome_state']) for row in rows]==[
            (command.operation_key,'NOT_SENT')]
    finally:
        spool.close()


def control_cycle(tmp_path,monkeypatch,*,interval=900,quiet=30):
    """Real capture, tickets, store and owner; only native/provider I/O is fake."""
    import asyncio
    from regional_knowledge.kaggle_dataset_checkpoint import _WorkCycleCapture
    from regional_knowledge.kaggle_dataset_publisher import DatasetUpload
    from regional_knowledge.recovery_journal import RecoveryJournal
    p=prepared(tmp_path);p.clock=[0.];p.alive=True;p.calls=[];p.uploads={};p.saved={}
    p.saved_times={}
    p.fail_finalize=False;p.fail_verify=False;p.bad_verify=False;p.on_verify=None
    p.q.clock=lambda:0.
    p.binding=NS(run_id='run',runtime_incarnation='inc',writer_generation='writer')
    with p.q.connect() as db:
        db.execute("CREATE TABLE IF NOT EXISTS runs(id TEXT,started REAL,ready_at REAL,diagnostics TEXT NOT NULL DEFAULT '{}',status TEXT NOT NULL DEFAULT 'ready')")
        db.execute("INSERT INTO runs(id,started,status) VALUES('run',0,'ready')")
        db.execute('CREATE TABLE rkb_control_spool_meta(id INTEGER PRIMARY KEY,sequence INTEGER)')
        db.execute('INSERT INTO rkb_control_spool_meta VALUES(1,7)')
        db.execute('CREATE TABLE rkb_control_operations(operation_key TEXT,sequence INTEGER,seal_state TEXT,'
            'apply_state TEXT,outcome_state TEXT,outcome_sha256 TEXT)')
        db.execute('CREATE TABLE rkb_control_source_heads(source_id TEXT,sequence INTEGER,command_sha256 TEXT,'
            'restriction INTEGER,pending INTEGER,unknown INTEGER)')
    versions=dict(schema_version=16,server_version_num=170010,pgvector_version='0.8.2',catalog_sha256='a'*64,
        model_sha256='b'*64,tokenizer_sha256='c'*64,schema_revision='schema11',
        function_revision='geo6',executor_revision='executor1')
    # Model the real verified v1 package: work-cycle delta publication reuses
    # the exact baseline grant, rather than inventing a replacement upload.
    baseline_files=[]
    for pin in (p.checkpoint.manifest,p.checkpoint.archive,p.checkpoint.control,p.checkpoint.journal):
        baseline_files.append(dict(name=pin.name,size=pin.size,sha256=pin.sha256,
            token='baseline-'+pin.sha256,url='https://storage.googleapis.com/fixture'))
    baseline_package=dict(files=baseline_files,previous_version=0,base_sequence=p.checkpoint.base_sequence,
        database_generation=p.checkpoint.database_generation,manifest_sha256=p.checkpoint.manifest.sha256)
    with p.q.connect() as db:
        db.execute("UPDATE rkb_dataset_seed SET state='published',package_json=? WHERE operation_key='seed'",
            (json.dumps(baseline_package,separators=(',',':')),))
    p.proof=NS(applied_sequence=7,accepted_sequence=7,current=lambda:True,head=None,
        pending=(),database_generation='db')
    original=p.publisher
    class Publisher:
        ref=original.ref
        def published_version(self,*,operation):
            return next((version for version,saved in p.saved.items() if saved[0]==operation),None)
        def version_created_at(self,version):return p.saved_times.get(version,0.)
        def reserve(self,*,name,size,sha256,now):
            return DatasetUpload(name,size,sha256,'token-'+sha256,'https://storage.googleapis.com/fixture')
        def observe(self):return max(p.saved,default=1)
        def finalize(self,*,files,operation,previous_version,delete_old_versions=False):
            assert delete_old_versions==operation.startswith('dataset-prune:')
            p.calls.append('prune' if delete_old_versions else 'finalize')
            assert previous_version==self.observe()
            version=previous_version+1
            p.saved_times[version]=p.clock[0]
            p.saved[version]=(operation,files,p.saved[previous_version][2].copy() if delete_old_versions else {f.name:p.uploads.get(f.name) for f in files})
            if p.fail_finalize:
                p.fail_finalize=False;raise TimeoutError('provider committed; response lost')
            return version
        def reconcile(self,*,files,operation,expected_version):
            p.calls.append('reconcile')
            saved=p.saved.get(expected_version)
            return bool(saved and (operation,files)==saved[:2])
        def read_control(self,file,*,version):
            if version==1:return original.read_control(file,version=version)
            data=p.saved[version][2][file.name]
            assert (len(data),sha(data))==(file.size,file.sha256)
            return data
    p.store.publisher=Publisher()
    async def capture(batch,physical,bridge,binding,sequence):
        p.calls.append('capture')
        ticket=await batch.tickets.issue_upload(binding,batch.config.operation_key+':archive',
            size=20,sha256=sha(b'fixture archive'))
        return dict(database_generation='db',writer_generation='writer',applied_sequence=sequence,
            versions={k:v for k,v in versions.items() if k in ('schema_version','server_version_num','pgvector_version','model_sha256','tokenizer_sha256')},blob=dict(key=ticket.key,size=ticket.size,sha256=ticket.sha256,native_version='fixture'))
    monkeypatch.setattr(_WorkCycleCapture,'_capture',capture)
    monkeypatch.setattr('regional_knowledge.kaggle_dataset_seed._put_control',
        lambda grant,data:p.uploads.__setitem__(grant.name,
            b''.join(data.chunks()) if hasattr(data,'chunks') else data))
    async def request(binding,phase,args,**kwargs):
        assert phase=='dataset_verify';p.calls.append('verify')
        if p.fail_verify:
            p.fail_verify=False;raise TimeoutError('native readback response lost')
        if p.on_verify is not None:await p.on_verify()
        cp=args['checkpoint'];archive=cp['archive']
        return dict(dataset_ref=Publisher.ref,dataset_version=cp['dataset_version'],
            base_sequence=cp['base_sequence'],archive_sha256='0'*64 if p.bad_verify else archive['sha256'],
            archive_size=archive['size'])
    spool=NS(journal=RecoveryJournal(p.store,stream='stream'),_lock=asyncio.Lock(),_source_covered_sequence=7)
    p.startup=NS(config=NS(queue=p.q,spool=spool,writer_owner=p.guard,writer_generation='writer',
        source_restore=NS(versions=versions),history_adapter=NS(database=NS(**versions))),
        coverage=p.proof,history=NS(schema_version=16,catalog_hash='a'*64,acl_hash='d'*64,registry_hash='e'*64,routes=()),
        restorer=NS(complete=True,physical=NS(journal=spool.journal,
            limits=NS(max_receipts=100,max_control_bytes=1024*1024)),dispatch=NS(request=request)),
        binding_current=lambda binding:p.alive and binding is p.binding)
    p.startup.checkpoint_binding_current=p.startup.binding_current
    p.owner=SourceDatasetCheckpoints(p.startup,clock=lambda:p.clock[0],wall_clock=lambda:p.clock[0],interval_seconds=interval,quiet_seconds=quiet)
    return p


@pytest.mark.asyncio
async def test_work_cycle_serializes_dataset_journal_to_bounded_disk_spool(tmp_path):
    import asyncio
    import base64
    import hashlib
    import json
    import tracemalloc
    from regional_knowledge.kaggle_dataset_checkpoint import _WorkCycleCapture
    from regional_knowledge.kaggle_dataset_seed import PreparedControlFile

    p=prepared(tmp_path)
    payload=b'x'*(64*1024)
    with p.q.connect() as db:
        db.executemany('INSERT INTO rkb_dataset_recovery_objects VALUES(?,?,?,?,NULL)',
            ((p.store.storage_identity,p.prefix+f'outcomes/synthetic/{i:04d}',payload,f'token-{i}')
                for i in range(128)))
    with p.q.connect(write=False) as db:
        covered,params=p.store._covered_command_bindings()
        base_version=p.store.latest_checkpoint.journal_baseline_version
        rows=db.execute('SELECT key,data,token FROM rkb_dataset_recovery_objects AS command WHERE storage=? '
            'AND key NOT LIKE ? AND (covered_version IS NULL OR covered_version>?) AND NOT ('+covered+') ORDER BY key',
            (p.store.storage_identity,p.prefix+'snapshots/%',base_version)+params).fetchall()
    records=[dict(key=row['key'],token=row['token'],data_b64=base64.b64encode(row['data']).decode())
        for row in rows]
    expected=b'{"codec":"rkb.dataset-journal.v1","objects":['+b','.join(
        json.dumps(record,sort_keys=True,separators=(',',':')).encode() for record in records)+b']}'
    batch=_WorkCycleCapture.__new__(_WorkCycleCapture)
    batch.startup=NS(config=NS(spool=NS(journal=NS(store=p.store))))
    await asyncio.to_thread(lambda:None)

    tracemalloc.start()
    try:
        control=await batch._journal_control()
        _,peak=tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    try:
        assert isinstance(control,PreparedControlFile)
        assert control.file._rolled is True
        assert len(expected)>8*1024**2
        control.file.seek(0)
        actual=control.file.read()
        if actual!=expected:
            expected_items={item['key']:item for item in json.loads(expected)['objects']}
            actual_items={item['key']:item for item in json.loads(actual)['objects']}
            missing=sorted(set(expected_items)-set(actual_items))
            extra=sorted(set(actual_items)-set(expected_items))
            changed=[]
            for key in sorted(set(expected_items)&set(actual_items)):
                left,right=expected_items[key],actual_items[key]
                if left!=right:
                    changed.append((key,left.get('token')==right.get('token'),
                        len(left.get('data_b64','')),len(right.get('data_b64','')),
                        left.get('data_b64')==right.get('data_b64')))
            pytest.fail(f'spool mismatch sizes expected={len(expected)} actual={len(actual)} '
                f'objects expected={len(expected_items)} actual={len(actual_items)} '
                f'missing={missing[:20]} extra={extra[:20]} changed={changed[:20]} '
                f'peak={peak}')
        assert control.size==len(actual)
        assert control.sha256==hashlib.sha256(actual).hexdigest()
        assert peak<4*1024**2
    finally:
        control.close()


async def put_control(p,name='one',data=b'pending'):
    key=p.prefix+'control/expert-requests/'+name+'/result'
    old=await p.store.read(key,max_bytes=1024)
    assert await p.store.compare_and_swap(key,data,expected_token=old.token if old else None,writer_generation='writer')
    return key


@pytest.mark.asyncio
async def test_planned_stop_without_coverage_does_not_release_unsaved_prefix(tmp_path,monkeypatch):
    from regional_knowledge.kaggle_dataset_checkpoint import CheckpointPending
    p=control_cycle(tmp_path,monkeypatch)
    with p.q.connect() as db:
        db.execute('UPDATE rkb_control_spool_meta SET sequence=8 WHERE id=1')
    p.startup.coverage=None
    assert not await p.owner.refresh(p.binding)  # Ordinary startup can await coverage.
    with pytest.raises(CheckpointPending):
        await p.owner.before_stop(p.binding)
    assert p.store.latest_checkpoint.base_sequence==7 and not p.calls


@pytest.mark.asyncio
@pytest.mark.parametrize('unknown_field',[None,'seal_state','apply_state','outcome_state'])
async def test_stop_checkpoint_uses_canonical_unknown_not_stale_source_head(tmp_path,monkeypatch,unknown_field):
    from regional_knowledge.kaggle_dataset_checkpoint import CheckpointPending
    p=control_cycle(tmp_path,monkeypatch)
    await put_control(p)
    states=dict(seal_state='ACCEPTED',apply_state='APPLIED',outcome_state='DURABLE')
    if unknown_field:states[unknown_field]='SENT_UNKNOWN'
    with p.q.connect() as db:
        db.execute('INSERT INTO rkb_control_source_heads VALUES(?,?,?,?,?,?)',
            ('source',7,'a'*64,1,1,1))
        db.execute('INSERT INTO rkb_control_operations VALUES(?,?,?,?,?,?)',
            ('operation',7,states['seal_state'],states['apply_state'],states['outcome_state'],'b'*64))
    if unknown_field:
        with pytest.raises(CheckpointPending):await p.owner.before_stop(p.binding)
        assert 'capture' not in p.calls and p.store.latest_checkpoint.dataset_version==1
    else:
        assert await p.owner.before_stop(p.binding)
        assert p.calls==['capture','finalize','verify']
        assert p.store.latest_checkpoint.base_sequence==7
        control=json.loads(p.saved[2][2]['source-control.json'])
        assert control['heads']==[['source',7,'a'*64,1,0,0]]


@pytest.mark.asyncio
async def test_failed_control_upload_retries_current_bytes_after_ticket_expiry(tmp_path,monkeypatch):
    from regional_knowledge.kaggle_dataset_checkpoint import CheckpointPending
    from regional_knowledge.kaggle_dataset_publisher import DatasetPublicationError
    p=control_cycle(tmp_path,monkeypatch)
    key=await put_control(p,data=b'first')
    fail=True
    def upload(grant,data):
        nonlocal fail
        if grant.name=='journal-delta.json' and fail:
            fail=False
            raise DatasetPublicationError('dataset_control_upload_pending')
        p.uploads[grant.name]=b''.join(data.chunks()) if hasattr(data,'chunks') else data
    monkeypatch.setattr('regional_knowledge.kaggle_dataset_seed._put_control',upload)
    with pytest.raises(CheckpointPending):
        await p.owner.refresh(p.binding,planned_stop=True)
    assert p.store.latest_checkpoint.dataset_version==1 and not p.saved
    with p.q.connect() as db:
        db.execute("UPDATE rkb_dataset_blob_upload SET expires=0 WHERE name LIKE '%.json'")
    await put_control(p,data=b'changed while publication has not started')
    assert await p.owner.refresh(p.binding,planned_stop=True)
    assert p.store.latest_checkpoint.dataset_version==2
    assert p.store.remote_durable(key,b'changed while publication has not started')
    assert not p.store.remote_durable(key,b'first')
    assert p.calls.count('finalize')==1


@pytest.mark.asyncio
async def test_control_bytes_at_unchanged_pg_cursor_are_grouped_not_per_write_or_tick(tmp_path,monkeypatch):
    p=control_cycle(tmp_path,monkeypatch)
    assert not await p.owner.refresh(p.binding,planned_stop=True) and not p.calls
    p.clock[0]=1000
    p.saved_times[1]=1000  # Recent genesis; this test exercises quiet grouping.
    keys=[await put_control(p,str(i)) for i in range(3)]
    assert not await p.owner.refresh(p.binding) and not p.calls
    p.clock[0]=1029
    assert not await p.owner.refresh(p.binding) and not p.calls
    p.clock[0]=1031
    assert await p.owner.refresh(p.binding)
    assert p.store.latest_checkpoint.dataset_version==2
    assert p.store.latest_checkpoint.base_sequence==7
    assert all(p.store.remote_durable(key,b'pending') for key in keys)
    assert p.store.pending_control() is None and p.calls==['capture','finalize','verify']
    assert not await p.owner.refresh(p.binding,planned_stop=True)
    assert p.calls==['capture','finalize','verify']


@pytest.mark.asyncio
@pytest.mark.parametrize('lost',['finalize','verify'])
async def test_control_only_lost_ack_resumes_same_operation_version_after_restart(tmp_path,monkeypatch,lost):
    from regional_knowledge.kaggle_dataset_checkpoint import CheckpointPending
    p=control_cycle(tmp_path,monkeypatch);key=await put_control(p)
    setattr(p,'fail_'+lost,True)
    await p.owner.refresh(p.binding);p.clock[0]=31
    with pytest.raises(CheckpointPending):await p.owner.refresh(p.binding)
    assert not p.store.remote_durable(key,b'pending') and p.store.latest_checkpoint.dataset_version==1
    p.startup.checkpoint_binding_current=p.startup.binding_current
    p.owner=SourceDatasetCheckpoints(p.startup,clock=lambda:p.clock[0],wall_clock=lambda:p.clock[0])
    assert await p.owner.refresh(p.binding)
    assert p.store.remote_durable(key,b'pending') and p.store.latest_checkpoint.dataset_version==2
    assert p.calls.count('capture')==p.calls.count('finalize')==1
    assert not await p.owner.refresh(p.binding) and len(p.saved)==1


@pytest.mark.asyncio
@pytest.mark.parametrize('late_data',[b'new bytes',b'pending'])
async def test_late_control_cas_after_capture_remains_pending_for_next_group(tmp_path,monkeypatch,late_data):
    p=control_cycle(tmp_path,monkeypatch);key=await put_control(p)
    other=await put_control(p,'other')
    async def late():
        p.on_verify=None
        await put_control(p,data=late_data)
    p.on_verify=late
    await p.owner.refresh(p.binding);p.clock[0]=31
    assert await p.owner.refresh(p.binding)
    assert p.store.latest_checkpoint.dataset_version==2
    assert not p.store.remote_durable(key,late_data) and p.store.remote_durable(other,b'pending')
    assert p.store.pending_control() is not None
    p.clock[0]=32
    assert not await p.owner.refresh(p.binding) and p.calls.count('capture')==1
    p.clock[0]=63
    assert await p.owner.refresh(p.binding)
    assert p.store.latest_checkpoint.dataset_version==4 and p.store.remote_durable(key,late_data)
    assert p.calls.count('prune')==1
    assert p.calls.count('capture')==2


@pytest.mark.asyncio
async def test_new_control_write_restarts_quiet_window_but_periodic_bound_still_applies(tmp_path,monkeypatch):
    p=control_cycle(tmp_path,monkeypatch,interval=60);await put_control(p)
    await p.owner.refresh(p.binding)
    for tick in (20,40):
        p.clock[0]=tick;await put_control(p,data=str(tick).encode())
        assert not await p.owner.refresh(p.binding) and not p.calls
    p.clock[0]=61
    assert await p.owner.refresh(p.binding)
    assert p.store.latest_checkpoint.dataset_version==2 and p.calls.count('capture')==1


@pytest.mark.asyncio
async def test_control_native_failure_preserves_current_proof_and_retry_uses_same_package(tmp_path,monkeypatch):
    from regional_knowledge.kaggle_dataset_checkpoint import CheckpointPending
    p=control_cycle(tmp_path,monkeypatch);key=await put_control(p);p.bad_verify=True
    await p.owner.refresh(p.binding);p.clock[0]=31
    with pytest.raises(CheckpointPending):await p.owner.refresh(p.binding)
    assert p.startup.coverage is p.proof and p.proof.current()
    assert not p.store.remote_durable(key,b'pending') and p.store.latest_checkpoint.dataset_version==1
    p.bad_verify=False
    assert await p.owner.refresh(p.binding)
    assert p.calls.count('capture')==1 and p.store.remote_durable(key,b'pending')


@pytest.mark.asyncio
async def test_retired_writer_cannot_capture_or_promote_and_overlapping_tick_does_not_duplicate(tmp_path,monkeypatch):
    import asyncio
    from regional_knowledge.kaggle_dataset_checkpoint import CheckpointPending
    p=control_cycle(tmp_path,monkeypatch);key=await put_control(p)
    await p.owner.refresh(p.binding);p.clock[0]=31;p.alive=False
    with pytest.raises(CheckpointPending):await p.owner.refresh(p.binding)
    assert not p.calls
    p.alive=True;entered=asyncio.Event();release=asyncio.Event()
    async def retire():
        entered.set();await release.wait();p.alive=False
    p.on_verify=retire
    first=asyncio.create_task(p.owner.refresh(p.binding));await entered.wait()
    assert not await p.owner.refresh(p.binding,planned_stop=True)
    release.set()
    with pytest.raises(CheckpointPending):await first
    assert p.store.latest_checkpoint.dataset_version==1 and not p.store.remote_durable(key,b'pending')
    p.alive=True;p.on_verify=None
    assert await p.owner.refresh(p.binding)
    assert p.store.latest_checkpoint.dataset_version==2 and p.calls.count('capture')==1


@pytest.mark.asyncio
async def test_session_checkpoint_waits_15_minutes_of_quiet_not_15_seconds(tmp_path,monkeypatch):
    p=control_cycle(tmp_path,monkeypatch,interval=1800,quiet=900)
    await put_control(p)
    assert not await p.owner.refresh(p.binding)
    p.clock[0]=899
    assert not await p.owner.refresh(p.binding) and not p.calls
    p.clock[0]=900
    assert await p.owner.refresh(p.binding)
    assert p.calls==['capture','finalize','verify']
    assert p.owner.saved_seq==7


@pytest.mark.asyncio
async def test_continuous_writes_request_checkpoint_at_30_minutes_without_faked_rpo(tmp_path,monkeypatch):
    p=control_cycle(tmp_path,monkeypatch,interval=1800,quiet=900)
    await put_control(p)
    assert not await p.owner.refresh(p.binding)
    for second in (300,600,900,1200,1500,1799):
        p.clock[0]=second
        await put_control(p,data=('at-'+str(second)).encode())
        assert not await p.owner.refresh(p.binding) and not p.calls
    p.clock[0]=1800
    await put_control(p,data=b'continuous')
    assert await p.owner.refresh(p.binding)
    assert p.owner.saved_seq==7 and p.calls.count('capture')==1
    # Timer is an attempt cadence, not a guarantee of durable provider bytes.
    assert p.store.pending_control() is None


@pytest.mark.asyncio
async def test_cooperative_stop_forces_checkpoint_without_waiting_for_quiet(tmp_path,monkeypatch):
    import asyncio
    p=control_cycle(tmp_path,monkeypatch,interval=1800,quiet=900)
    key=await put_control(p)
    async with p.owner._refresh_lock:
        stopped=asyncio.create_task(p.owner.before_stop(p.binding))
        await asyncio.sleep(0)
        assert not stopped.done(), 'busy checkpoint lock is not proof that the prefix is protected'
    assert await stopped
    assert p.owner.saved_seq==7
    assert p.store.remote_durable(key,b'pending')
    assert p.calls==['capture','finalize','verify']


@pytest.mark.asyncio
async def test_background_capture_never_holds_intake_lock_and_is_single_flight(tmp_path,monkeypatch):
    import asyncio
    from regional_knowledge.kaggle_dataset_checkpoint import _WorkCycleCapture

    p=control_cycle(tmp_path,monkeypatch)
    await put_control(p)
    assert not await p.owner.refresh(p.binding)
    p.clock[0]=31
    captured=asyncio.Event();resume=asyncio.Event()
    previous=_WorkCycleCapture._capture

    async def slow_capture(self,*args):
        captured.set()
        await resume.wait()
        return await previous(self,*args)

    monkeypatch.setattr(_WorkCycleCapture,'_capture',slow_capture)
    assert p.owner.kick(p.binding)
    await asyncio.wait_for(captured.wait(),timeout=2)
    # Native APPLIED source stages use this same lock. A Dataset publication
    # must not own it for an unbounded provider-readiness interval.
    assert not p.startup.config.spool._lock.locked()
    await asyncio.wait_for(p.startup.config.spool._lock.acquire(),timeout=.3)
    p.startup.config.spool._lock.release()
    assert not p.owner.kick(p.binding)
    resume.set()
    await asyncio.wait_for(p.owner._task,timeout=2)
    assert p.calls==['capture','finalize','verify']
    assert p.owner.saved_seq==7
    await p.owner.aclose()


@pytest.mark.asyncio
async def test_runtime_timer_saves_without_per_checkpoint_controller_kick(tmp_path,monkeypatch):
    import asyncio

    p=control_cycle(tmp_path,monkeypatch,interval=1800,quiet=30)
    key=await put_control(p)
    assert not await p.owner.refresh(p.binding)
    p.clock[0]=31
    p.startup.binding=p.binding
    p.startup.running=True
    p.startup.closed=False
    p.owner.timer_tick_seconds=1
    kicked=[]
    original=p.owner.kick

    def record_kick(binding,*,planned_stop=False):
        kicked.append(binding)
        return original(binding,planned_stop=planned_stop)

    p.owner.kick=record_kick
    assert p.owner.start_timer(p.binding)
    assert not p.owner.start_timer(p.binding)

    async def checkpoint_finished():
        while p.owner._task is None or not p.owner._task.done():
            await asyncio.sleep(.01)

    try:
        # No controller refresh occurs after start_timer: the in-runtime loop
        # independently reaches the same verified capture/publish/readback path.
        await asyncio.wait_for(checkpoint_finished(),timeout=3)
        assert kicked==[p.binding]
        assert p.calls==['capture','finalize','verify']
        assert p.store.remote_durable(key,b'pending')
        assert p.owner.saved_seq==7
    finally:
        await p.owner.stop_timer()
        await p.owner.aclose()
    assert p.owner._timer_task is None
    assert not p.owner.start_timer(p.binding)


@pytest.mark.asyncio
async def test_runtime_timer_and_local_trigger_share_one_capture(tmp_path,monkeypatch):
    import asyncio
    from regional_knowledge.kaggle_dataset_checkpoint import _WorkCycleCapture

    p=control_cycle(tmp_path,monkeypatch,interval=1800,quiet=30)
    key=await put_control(p)
    assert not await p.owner.refresh(p.binding)
    p.clock[0]=31
    p.startup.binding=p.binding
    p.startup.running=True
    p.startup.closed=False
    p.owner.timer_tick_seconds=1

    captured=asyncio.Event()
    release=asyncio.Event()
    second_kick=asyncio.Event()
    kicks=[]
    original_kick=p.owner.kick
    original_capture=_WorkCycleCapture._capture

    def record_kick(binding,*,planned_stop=False):
        kicks.append(binding)
        result=original_kick(binding,planned_stop=planned_stop)
        if len(kicks)>=2:
            second_kick.set()
        return result

    async def slow_capture(self,*args):
        captured.set()
        await release.wait()
        return await original_capture(self,*args)

    p.owner.kick=record_kick
    monkeypatch.setattr(_WorkCycleCapture,'_capture',slow_capture)
    assert p.owner.start_timer(p.binding)
    # This is the existing local/controller-triggered save arriving before
    # the timer's first tick. Both initiators must share the same in-flight job.
    assert p.owner.kick(p.binding)
    try:
        await asyncio.wait_for(captured.wait(),timeout=2)
        await asyncio.wait_for(second_kick.wait(),timeout=2)
        assert kicks==[p.binding,p.binding]
        assert p.owner._task is not None and not p.owner._task.done()
        assert p.calls==[]
        release.set()
        await asyncio.wait_for(p.owner._task,timeout=3)
        assert p.calls==['capture','finalize','verify']
        assert p.store.remote_durable(key,b'pending')
        assert p.owner.saved_seq==7
    finally:
        release.set()
        await p.owner.stop_timer()
        await p.owner.aclose()


@pytest.mark.asyncio
async def test_failed_dataset_verify_does_not_promote_saved_seq_or_discard_tail(tmp_path,monkeypatch):
    from regional_knowledge.kaggle_dataset_checkpoint import CheckpointPending
    p=control_cycle(tmp_path,monkeypatch,interval=1800,quiet=900)
    key=await put_control(p)
    p.fail_verify=True
    with pytest.raises(CheckpointPending):
        await p.owner.refresh(p.binding,planned_stop=True)
    assert p.owner.saved_seq==7 and p.store.latest_checkpoint.dataset_version==1
    assert not p.store.remote_durable(key,b'pending')
    # The ordinary controller restart path resumes the very same version.
    p.startup.checkpoint_binding_current=p.startup.binding_current
    p.owner=SourceDatasetCheckpoints(p.startup,clock=lambda:p.clock[0],wall_clock=lambda:p.clock[0])
    assert await p.owner.refresh(p.binding)
    assert p.store.remote_durable(key,b'pending')
    assert p.owner.saved_seq==7
    assert p.calls.count('capture')==1


@pytest.mark.asyncio
async def test_existing_planned_idle_drain_forces_checkpoint_before_quiet_timeout(tmp_path,monkeypatch):
    p=control_cycle(tmp_path,monkeypatch,interval=1800,quiet=900)
    key=await put_control(p)
    assert not await p.owner.refresh(p.binding)
    p.clock[0]=11
    with p.q.connect() as db:
        db.execute("UPDATE runs SET status='draining' WHERE id='run'")
    p.startup.binding_current=lambda binding:False  # Public authority is closed.
    assert p.startup.checkpoint_binding_current(p.binding)
    assert await p.owner.refresh(p.binding)
    assert p.owner.saved_seq==7
    assert p.store.remote_durable(key,b'pending')
    assert p.calls==['capture','finalize','verify']


@pytest.mark.asyncio
async def test_early_successor_does_not_force_checkpoint_before_actual_drain(tmp_path,monkeypatch):
    """An early queued successor does not force an immediate final snapshot."""
    p=control_cycle(tmp_path,monkeypatch,interval=1800,quiet=900)
    key=await put_control(p)
    with p.q.connect() as db:
        db.execute('CREATE TABLE IF NOT EXISTS control(id INTEGER PRIMARY KEY,current_run TEXT,successor TEXT)')
        db.execute("INSERT INTO control VALUES(1,'run',NULL)")
    assert not await p.owner.refresh(p.binding)
    p.clock[0]=15
    with p.q.connect() as db:
        db.execute("UPDATE control SET successor='successor-run' WHERE id=1")
    assert not await p.owner.refresh(p.binding)
    assert p.calls==[]
    with p.q.connect() as db:db.execute("UPDATE runs SET status='draining' WHERE id='run'")
    assert await p.owner.refresh(p.binding)
    assert p.store.remote_durable(key,b'pending')
    assert p.calls==['capture','finalize','verify']


@pytest.mark.asyncio
async def test_api_restart_cannot_reset_saved_version_deadline(tmp_path,monkeypatch):
    p=control_cycle(tmp_path,monkeypatch,interval=1800,quiet=900)
    await put_control(p)
    assert not await p.owner.refresh(p.binding)
    p.clock[0]=1799
    await put_control(p,data=b'new write just before restart')
    p.startup.checkpoint_binding_current=p.startup.binding_current
    p.owner=SourceDatasetCheckpoints(p.startup,clock=lambda:p.clock[0],
        wall_clock=lambda:p.clock[0],interval_seconds=1800,quiet_seconds=900)
    assert not await p.owner.refresh(p.binding) and not p.calls
    p.clock[0]=1800
    await put_control(p,data=b'another write after restart')
    assert await p.owner.refresh(p.binding)
    assert p.owner.saved_seq==7 and p.calls.count('capture')==1
    # The next verified Saved version establishes the next deadline.
    p.clock[0]=1801
    await put_control(p,data=b'next cycle')
    p.startup.checkpoint_binding_current=p.startup.binding_current
    p.owner=SourceDatasetCheckpoints(p.startup,clock=lambda:p.clock[0],
        wall_clock=lambda:p.clock[0],interval_seconds=1800,quiet_seconds=900)
    assert not await p.owner.refresh(p.binding)
    assert p.calls.count('capture')==1


@pytest.mark.asyncio
async def test_missing_saved_timestamp_triggers_checkpoint_now(tmp_path,monkeypatch):
    p=control_cycle(tmp_path,monkeypatch)
    key=await put_control(p)
    def unavailable(version):raise TimeoutError('provider unavailable')
    monkeypatch.setattr(p.store.publisher,'version_created_at',unavailable)
    assert await p.owner.refresh(p.binding)
    assert p.owner.saved_seq==7 and p.store.remote_durable(key,b'pending')
    assert p.calls==['capture','finalize','verify']


@pytest.mark.asyncio
@pytest.mark.parametrize('identity_change',[None,'run','incarnation','coverage_cleared','suffix_applied','api_reconstructed','api_reconnecting','api_restoring'])
async def test_same_runtime_reconnect_before_stop_saves_on_current_connection(tmp_path,monkeypatch,identity_change):
    """Real stop callback, checkpoint capture, provider readback and Saved pointer."""
    from regional_knowledge.kaggle_service_startup import TargetServiceStartup
    from regional_knowledge.kaggle_restore_startup import SourceRestoreCoordinator
    p=control_cycle(tmp_path,monkeypatch,interval=1800,quiet=900)
    key=await put_control(p)
    old=NS(run_id='run',runtime_incarnation='inc',connection_generation=2,writer_generation='writer')
    new=NS(run_id='other' if identity_change=='run' else 'run',
        runtime_incarnation='other' if identity_change=='incarnation' else 'inc',
        connection_generation=2 if identity_change in ('coverage_cleared','suffix_applied','api_reconstructed','api_reconnecting','api_restoring') else 3,writer_generation='writer')
    p.binding=old;p.startup.binding=old;p.startup.dataset_checkpoints=p.owner
    if identity_change in ('api_reconstructed','api_reconnecting','api_restoring'):
        p.startup.binding=None
        p.startup.restorer.binding=old
        p.startup.restorer.complete=identity_change=='api_reconstructed'
        p.startup.restorer.database=NS(database_generation='db')
        p.startup.restorer.writer=NS(current=lambda **kw:identity_change!='api_restoring')
        async def resume_owner():
            assert identity_change=='api_reconnecting'
            p.startup.restorer.complete=True
        p.startup.refresh=resume_owner
    if identity_change=='coverage_cleared':p.startup.coverage=None
    if identity_change=='suffix_applied':
        p.startup.coverage=NS(**{**vars(p.proof),'applied_sequence':6})
    with p.q.connect() as db:
        db.execute("ALTER TABLE runs ADD COLUMN launch_nonce TEXT DEFAULT 'nonce'")
        db.execute("UPDATE runs SET status='draining'")
    def verified_binding(queue,*,allow_draining=False):
        assert allow_draining
        return new
    monkeypatch.setattr('regional_knowledge.kaggle_public_backend.current_binding',verified_binding)
    monkeypatch.setattr('regional_knowledge.kaggle_service_startup.current_binding',verified_binding)
    # The source-history cursor is already independently verified. Rebinding
    # its existing Dataset cursor must not reopen serving or start PG replay.
    rebinds=[]
    async def coverage(binding):
        assert binding is new
        p.binding=binding;p.startup.binding=binding
        rebinds.append(binding)
        if identity_change=='coverage_cleared' and len(rebinds)==1:return None
        return p.proof
    p.startup._dataset_coverage=coverage
    observed=[]
    dispatch=NS(identity=('run','nonce','inc'),bind_attachment=lambda binding:observed.append(binding))
    coordinator=NS(queue=p.q,startup=NS(schema_migrations=NS(resume_attachment=lambda:False)),dispatch=dispatch,
        _observe=lambda:(new,'nonce'))
    async def request(binding,*args,**kwargs):
        assert SourceRestoreCoordinator.resume_attachment(coordinator)
        return await native(binding,*args,**kwargs)
    native=p.startup.restorer.dispatch.request
    p.startup.restorer.dispatch=NS(bind_attachment=dispatch.bind_attachment,request=request)
    p.startup.binding_current=lambda binding:False  # Draining stays closed to public tools.
    if identity_change in ('run','incarnation','api_restoring'):
        with pytest.raises(RuntimeError,match='stop_binding_changed'):
            await TargetServiceStartup.before_planned_stop(p.startup,'run',new.connection_generation)
        assert not p.calls and not p.store.remote_durable(key,b'pending')
    else:
        if identity_change=='coverage_cleared':
            from regional_knowledge.kaggle_dataset_checkpoint import CheckpointPending
            with pytest.raises(CheckpointPending):
                await TargetServiceStartup.before_planned_stop(p.startup,'run',new.connection_generation)
            assert not p.calls and p.startup.coverage is None
        # The existing heartbeat retries this same callback; 785 rebinds the
        # cleared cursor again, then capture/readback settles the pending stop.
        assert await TargetServiceStartup.before_planned_stop(p.startup,'run',new.connection_generation)
        assert p.owner.saved_seq==7 and p.store.remote_durable(key,b'pending')
        assert p.calls==['capture','finalize','verify'] and observed and all(b is new for b in observed)
        assert not p.startup.binding_current(new)


@pytest.mark.asyncio
@pytest.mark.parametrize('first_result',['unknown','predecessor_changed'])
async def test_unknown_verified_files_prune_blocks_newer_publications_without_resubmission(tmp_path,first_result):
    from regional_knowledge.kaggle_dataset_publisher import DatasetPublicationError
    p=prepared(tmp_path);latest=replace(p.checkpoint,dataset_version=2)
    files=[dict(name=f.name,size=f.size,sha256=f.sha256,token='current-token',url='https://storage.googleapis.com/fixture')
           for f in (latest.manifest,latest.control,latest.journal,latest.archive)]
    package=dict(files=files,previous_version=1,base_sequence=7,database_generation='db',manifest_sha256=latest.manifest.sha256)
    old=dict(package,previous_version=None,files=[dict(f,token='old-token') for f in files])
    with p.q.connect() as db:
        db.execute("UPDATE rkb_dataset_seed SET state='verified',package_json=? WHERE version=1",(json.dumps(old),))
        db.execute("INSERT INTO rkb_dataset_seed VALUES('foreign','other-owner/unrelated','verified','{}',2)")
        db.execute("INSERT INTO rkb_dataset_seed VALUES(?,?,'verified',?,2)",('checkpoint-2',p.publisher.ref,json.dumps(package)))
        db.execute('UPDATE rkb_dataset_recovery_store SET latest_json=?',(json.dumps(latest.wire()),))
    publishes=[];verified=[False];native=[];provider_previous=[2]
    result_version=3 if first_result=='unknown' else 4
    class Publisher:
        ref=p.publisher.ref
        def observe(self):return provider_previous[0]
        def finalize(self,**kw):
            assert kw['delete_old_versions'] is True and kw['operation'].startswith('dataset-prune:')
            assert [f.sha256 for f in kw['files']]==[f['sha256'] for f in files]
            publishes.append(kw['operation'])
            if len(publishes)==1:
                if first_result=='unknown':raise TimeoutError('lost prune acknowledgment')
                provider_previous[0]=3
                raise DatasetPublicationError('dataset_publication_predecessor_changed')
            assert first_result=='predecessor_changed' and kw['previous_version']==3
            return result_version
        def read_control(self,file,*,version):
            assert version==result_version
            return p.publisher.read_control(file,version=1)
    p.store.publisher=Publisher()
    startup=NS(config=NS(queue=p.q,spool=NS(journal=NS(store=p.store)),writer_owner=p.guard,
                         writer_generation='writer'),coverage=NS(applied_sequence=100),
               checkpoint_binding_current=lambda _:True)
    async def native_verify(binding,operation,previous):
        assert operation.startswith('dataset-prune:'),'a newer snapshot must not pass an unknown destructive request'
        native.append(operation)
        if not verified[0]:raise DatasetPublicationError('prune remains pending')
        with p.q.connect() as db:db.execute("UPDATE rkb_dataset_seed SET state='published',version=? WHERE operation_key=?",(result_version,operation,))
        alias=replace(latest,dataset_version=result_version)
        observed=dict(dataset_ref=Publisher.ref,dataset_version=result_version,base_sequence=7,
                      archive_sha256=alias.archive.sha256,archive_size=alias.archive.size)
        return alias,observed,p.ref,result_version
    def owner():
        result=object.__new__(SourceDatasetCheckpoints)
        result.startup,result.store,result._capture_verify=startup,p.store,native_verify
        return result
    from regional_knowledge.kaggle_dataset_checkpoint import CheckpointPending
    with pytest.raises(CheckpointPending) as first:await owner()._prune_verified('binding',latest)
    assert type(first.value.__cause__) is (TimeoutError if first_result=='unknown' else DatasetPublicationError)
    with p.q.connect(write=False) as db:
        retained=db.execute("SELECT operation_key,package_json FROM rkb_dataset_seed WHERE operation_key LIKE 'dataset-prune:%'").fetchone()
    with pytest.raises(CheckpointPending) as second:await owner()._refresh('binding')
    assert type(second.value.__cause__) is DatasetPublicationError
    assert len(publishes)==(1 if first_result=='unknown' else 2) and p.store.latest_checkpoint==latest
    with p.q.connect(write=False) as db:
        after=tuple(db.execute("SELECT operation_key,package_json FROM rkb_dataset_seed WHERE operation_key LIKE 'dataset-prune:%'").fetchone())
        assert after[0]==retained[0]
        if first_result=='unknown':assert after==tuple(retained)
    verified[0]=True
    assert await owner()._refresh('binding')
    assert len(publishes)==(1 if first_result=='unknown' else 2) and p.store.latest_checkpoint.dataset_version==result_version
    assert p.store.latest_checkpoint.base_sequence==7 and len(native)==2


@pytest.mark.asyncio
async def test_missing_existing_dataset_stops_before_any_archive_upload_or_recreation(tmp_path,monkeypatch):
    p=control_cycle(tmp_path,monkeypatch);await put_control(p)
    monkeypatch.setattr(p.store.publisher,'observe',lambda:None)
    with pytest.raises(SystemExit) as stopped:await p.owner.refresh(p.binding,planned_stop=True)
    assert stopped.value.code==77 and p.calls==[] and p.store.latest_checkpoint.dataset_version==1


@pytest.mark.asyncio
async def test_failed_native_capture_restarts_existing_quiet_and_periodic_windows(tmp_path,monkeypatch):
    from regional_knowledge.kaggle_dataset_checkpoint import CheckpointPending
    from regional_knowledge.kaggle_pg_snapshot_native import SnapshotError
    p=control_cycle(tmp_path,monkeypatch,interval=1800,quiet=900)
    await put_control(p)
    attempts=[]
    async def fail_capture(*args,**kwargs):
        attempts.append(p.clock[0])
        raise SnapshotError('snapshot_io_pending_reconciliation')
    monkeypatch.setattr(p.owner,'_capture_verify',fail_capture)
    p.clock[0]=1801
    with pytest.raises(CheckpointPending):await p.owner.refresh(p.binding)
    saved=p.store.latest_checkpoint
    for moment in (1806,1811,2699):
        p.clock[0]=moment
        assert not await p.owner.refresh(p.binding)
    assert attempts==[1801] and p.store.latest_checkpoint==saved
    p.clock[0]=2701
    with pytest.raises(CheckpointPending):await p.owner.refresh(p.binding)
    assert attempts==[1801,2701]



def test_workcycle_reuses_verified_journal_baseline_grant_and_rebases_after_clean_host(tmp_path):
    import base64
    from regional_knowledge.kaggle_dataset_checkpoint import _WorkCycleCapture
    from regional_knowledge.kaggle_dataset_seed import PreparedControlFile
    from regional_knowledge.kaggle_dataset_publisher import DatasetUpload

    p=prepared(tmp_path)
    token=dict(name='journal-control.json',size=p.checkpoint.journal.size,
        sha256=p.checkpoint.journal.sha256,token='baseline-token',
        url='https://storage.googleapis.com/baseline')
    package=dict(files=[token],manifest_sha256=p.checkpoint.manifest.sha256,
        database_generation='db',base_sequence=p.checkpoint.base_sequence)
    with p.q.connect() as db:
        db.execute("UPDATE rkb_dataset_seed SET state='verified',version=1,package_json=? WHERE operation_key='seed'",
            (json.dumps(package,separators=(',',':')),))
    owner=_WorkCycleCapture.__new__(_WorkCycleCapture)
    owner.queue=p.q
    owner.startup=NS(config=NS(spool=NS(journal=NS(store=p.store))))
    delta=p.store.prepare_control(base_version=1)
    publications=owner._journal_publications(delta)
    assert owner._journal_base_version()==1
    assert publications[0][0]=='journal-control.json'
    assert isinstance(publications[0][1],DatasetUpload)
    assert (publications[0][1].token,publications[0][1].sha256)==('baseline-token',p.checkpoint.journal.sha256)
    assert publications[1]==('journal-delta.json',delta)
    delta.close()

    # A clean host has the immutable baseline bytes restored but not the old
    # per-upload grant row. It publishes one fresh full baseline and rebases.
    with p.q.connect() as db:
        db.execute("DELETE FROM rkb_dataset_seed WHERE operation_key='seed'")
    staged_delta=p.store.prepare_control(base_version=1)
    rebased=owner._journal_publications(staged_delta)
    assert owner._journal_base_version() is None
    assert len(rebased)==1 and rebased[0][0]=='journal-control.json'
    full=rebased[0][1]
    assert isinstance(full,PreparedControlFile)
    try:
        envelope=json.loads(b''.join(full.chunks()))
        assert p.prefix+'commands/one' in {item['key'] for item in envelope['objects']}
    finally:
        full.close()


@pytest.mark.asyncio
async def test_cold_queue_age_does_not_force_a_fresh_runtime_checkpoint(tmp_path,monkeypatch):
    p=control_cycle(tmp_path,monkeypatch,interval=1800,quiet=900)
    await put_control(p)
    p.q.clock=lambda:10*3600
    with p.q.connect() as db:
        db.execute("UPDATE runs SET ready_at=? WHERE id='run'",(9*3600,))
    assert not await p.owner.refresh(p.binding)
    assert not p.calls


def checkpoint_capture_fixture(tmp_path,*,capture_sequence=10,current_sequence=20):
    import json
    from types import SimpleNamespace as NS
    p=prepared(tmp_path)
    versions=dict(server_version_num=170010,pgvector_version='0.8.2',
        model_sha256='b'*64,tokenizer_sha256='c'*64)
    identity=('run','nonce','inc')
    proof=NS(current=lambda:True,applied_sequence=current_sequence,database_generation='db')
    args=dict(expected_sequence=capture_sequence,versions={**versions,'schema_version':16})
    seed_key='dataset-checkpoint:'+sha(encode([p.publisher.ref,1,'db',capture_sequence]))
    native_operation=sha(encode([seed_key,identity]))
    operation_key=sha(encode({'operation':native_operation,'phase':'capture','arguments':args}))
    job_identity=dict(phase='capture',arguments=args,operation_key=operation_key,
        request_sha256=sha(encode({'phase':'capture','arguments':args})),
        database_generation='db',writer_generation='writer',run_id=identity[0],
        launch_nonce=identity[1],runtime_incarnation=identity[2])
    with p.q.connect() as db:
        db.execute("""CREATE TABLE jobs(
            id TEXT PRIMARY KEY,actor TEXT,kind TEXT,state TEXT,identity TEXT,result TEXT,created REAL)""")
        db.execute("INSERT INTO rkb_dataset_seed VALUES(?,?,?,?,?)",
            (seed_key,p.publisher.ref,'pending',None,None))
        db.execute("INSERT INTO jobs VALUES(?,?,?,?,?,?,?)",(
            'capture-job','maintenance:run','recovery_phase','done',json.dumps(job_identity),
            json.dumps({'value':{'status':'pending','handle':'a'*64}}),100.))
    class Dispatch:
        def __init__(self):
            self.identity=identity;self.calls=[]
            self.result=dict(database_generation='db',writer_generation='writer',
                applied_sequence=capture_sequence,versions=args['versions'],
                blob=dict(size=123,sha256='d'*64,key='capture/blob'))
        async def request(self,binding,phase,arguments,*,operation_key):
            self.calls.append((binding,phase,arguments,operation_key))
            return self.result
    dispatch=Dispatch()
    startup=NS(config=NS(queue=p.q,source_restore=NS(versions=versions),
        history_adapter=NS(database=NS()),writer_generation='writer'),
        history=NS(schema_version=16),restorer=NS(dispatch=dispatch))
    owner=SourceDatasetCheckpoints.__new__(SourceDatasetCheckpoints)
    owner.startup=startup;owner.store=p.store;owner.queue=p.q
    return owner,p,dispatch,seed_key,operation_key,args,proof


@pytest.mark.asyncio
async def test_prior_pending_native_capture_is_resumed_exactly_and_superseded_before_new_prefix(tmp_path):
    owner,p,dispatch,seed_key,operation_key,args,proof=checkpoint_capture_fixture(tmp_path)
    binding=object()
    assert await owner._resume_older_capture(binding,proof)
    assert dispatch.calls==[(binding,'capture',args,operation_key)]
    with p.q.connect(write=False) as db:
        seed=db.execute('SELECT state,package_json,version FROM rkb_dataset_seed WHERE operation_key=?',
            (seed_key,)).fetchone()
        job=db.execute("SELECT state,identity,result FROM jobs WHERE id='capture-job'").fetchone()
    assert tuple(seed)==('superseded',None,None)
    assert job['state']=='done'
    assert json.loads(job['identity'])['operation_key']==operation_key
    assert json.loads(job['result'])['value']['handle']=='a'*64


@pytest.mark.asyncio
async def test_prior_capture_timeout_keeps_same_seed_and_never_starts_another_backup(tmp_path):
    from regional_knowledge.kaggle_dataset_checkpoint import CheckpointPending
    owner,p,dispatch,seed_key,operation_key,args,proof=checkpoint_capture_fixture(tmp_path)
    async def pending(binding,phase,arguments,*,operation_key):
        dispatch.calls.append((binding,phase,arguments,operation_key))
        raise TimeoutError('snapshot handle still running')
    dispatch.request=pending
    with pytest.raises(CheckpointPending,match='prior_capture_pending'):
        await owner._resume_older_capture(object(),proof)
    assert len(dispatch.calls)==1 and dispatch.calls[0][3]==operation_key
    with p.q.connect(write=False) as db:
        seed=db.execute('SELECT state,package_json FROM rkb_dataset_seed WHERE operation_key=?',
            (seed_key,)).fetchone()
    assert tuple(seed)==('pending',None)


@pytest.mark.asyncio
async def test_capture_for_current_prefix_is_left_to_existing_exact_resume_path(tmp_path):
    owner,p,dispatch,seed_key,operation_key,args,proof=checkpoint_capture_fixture(
        tmp_path,capture_sequence=20,current_sequence=20)
    assert not await owner._resume_older_capture(object(),proof)
    assert dispatch.calls==[]
    with p.q.connect(write=False) as db:
        seed=db.execute('SELECT state FROM rkb_dataset_seed WHERE operation_key=?',(seed_key,)).fetchone()
    assert seed['state']=='pending'


@pytest.mark.asyncio
@pytest.mark.parametrize('restorer',[None,NS(dispatch=None)])
async def test_prior_capture_preflight_skips_when_restore_dispatch_is_not_composed(tmp_path,restorer):
    owner,p,dispatch,seed_key,operation_key,args,proof=checkpoint_capture_fixture(tmp_path)
    owner.startup.restorer=restorer
    assert not await owner._resume_older_capture(object(),proof)
    assert dispatch.calls==[]
    with p.q.connect(write=False) as db:
        seed=db.execute('SELECT state,package_json FROM rkb_dataset_seed WHERE operation_key=?',
            (seed_key,)).fetchone()
    assert tuple(seed)==('pending',None)


@pytest.mark.asyncio
async def test_prior_capture_preflight_uses_existing_queue_on_checkpoint_owner(tmp_path):
    p=prepared(tmp_path)
    with p.q.connect() as db:
        db.execute('''CREATE TABLE jobs(
            id TEXT PRIMARY KEY,actor TEXT,kind TEXT,state TEXT,identity TEXT,result TEXT,created REAL)''')
    proof=NS(current=lambda:True,applied_sequence=9,database_generation='db')
    dispatch=NS(identity=('run','nonce','inc'))
    startup=NS(config=NS(queue=p.q,spool=NS(journal=NS(store=p.store))),
        restorer=NS(dispatch=dispatch),coverage=proof)
    owner=SourceDatasetCheckpoints(startup,clock=lambda:0.,wall_clock=lambda:0.)
    assert owner.queue is p.q
    assert not await owner._resume_older_capture(object(),proof)


def test_checkpoint_error_context_exposes_missing_attribute_and_only_bounded_frames():
    from regional_knowledge.kaggle_dataset_checkpoint import _checkpoint_error_context

    class Probe:
        pass

    from regional_knowledge.kaggle_dataset_checkpoint import CheckpointPending
    try:
        try:
            Probe().missing_checkpoint_owner
        except AttributeError as cause:
            raise CheckpointPending('wrapped') from cause
    except CheckpointPending as exc:
        attribute, owner_type, trace = _checkpoint_error_context(exc)
    else:
        raise AssertionError('expected wrapped AttributeError')

    assert attribute == 'missing_checkpoint_owner'
    assert owner_type == 'Probe'
    assert 'test_kaggle_dataset_checkpoint.py:' in trace
    assert len(trace) < 1200
    assert 'Probe object' not in trace

@pytest.mark.asyncio
async def test_capture_once_failure_logs_safe_reason_and_existing_operation_provenance(
        tmp_path, monkeypatch, caplog):
    import regional_knowledge.kaggle_dataset_checkpoint as checkpoint_module
    from regional_knowledge.kaggle_pg_snapshot_native import SnapshotError

    p = prepared(tmp_path)
    startup = NS(
        config=NS(
            queue=p.q,
            spool=NS(journal=NS(store=p.store, prefix=p.prefix.rstrip('/'))),
            source_restore=NS(versions={
                'server_version_num': 170010,
                'pgvector_version': '0.8.2',
                'model_sha256': 'b' * 64,
                'tokenizer_sha256': 'c' * 64,
                'protocol_version': '1',
            }),
            history_adapter=NS(database=NS()),
        ),
        history=NS(schema_version=16),
    )
    owner = SourceDatasetCheckpoints.__new__(SourceDatasetCheckpoints)
    owner.startup = startup
    owner.store = p.store
    binding = NS(
        run_id='run-uuid',
        runtime_incarnation='incarnation-1',
        connection_generation=17,
        database_generation='db-generation-1',
        provider_version=543,
    )
    operation = 'dataset-checkpoint:existing-operation'

    for reason, expected_code in (
        ('dataset_seed_requires_drained_prefix', 'dataset_seed_requires_drained_prefix'),
        ('private detail not_for_logs', 'unavailable'),
    ):
        class BrokenCapture:
            def __init__(self, _startup, _config, _publisher):
                pass

            async def capture_once(self, _binding):
                raise SnapshotError(reason)

        monkeypatch.setattr(checkpoint_module, '_WorkCycleCapture', BrokenCapture)
        caplog.clear()
        with caplog.at_level(30, logger='regional_knowledge.kaggle_dataset_checkpoint'):
            with pytest.raises(SnapshotError):
                await owner._capture_verify(binding, operation, p.store.latest_checkpoint)

        messages = [record.getMessage() for record in caplog.records
                    if record.name == 'regional_knowledge.kaggle_dataset_checkpoint']
        assert len(messages) == 1
        message = messages[0]
        assert 'phase=capture_once' in message
        assert 'error_type=SnapshotError' in message
        assert f'failure_code={expected_code}' in message
        assert f'operation_hash={sha(operation.encode("utf-8"))}' in message
        assert 'run_id=run-uuid' in message
        assert 'runtime_incarnation=incarnation-1' in message
        assert 'connection_generation=17' in message
        assert 'database_generation=db-generation-1' in message
        assert 'provider_version=543' in message
        assert 'private detail' not in message
