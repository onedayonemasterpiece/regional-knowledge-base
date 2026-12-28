"""Actual queue/admission/WSS phases beside blocked native I/O; no model or PG."""
import asyncio
from types import SimpleNamespace as NS

import pytest

from regional_knowledge.kaggle_pg_snapshot_native import NativeSnapshotFactory,SnapshotError,sha
from regional_knowledge.kaggle_recovery_phases import WorkerRecoveryPhases
from regional_knowledge.kaggle_recovery_dispatch import RecoveryPhaseDispatch
from regional_knowledge.kaggle_restore_startup import PreReadyRecoveryBinding
from regional_knowledge.kaggle_snapshot_io import SnapshotIo
from regional_knowledge.native_snapshot_transfer import SnapshotTicket
from test_bge_admission import state,auth,people,begin,answer,release
from test_kaggle_recovery_phases import database,response
from test_kaggle_original_intake import native as original_native


@pytest.fixture
def fast_page_poll_wait(monkeypatch):
    # Virtualize only the page-poll cadence; retain the real admission, queue,
    # compute-claim and blocked-I/O deadlines/assertions below.
    sleep=asyncio.sleep
    async def wait(seconds, *args, **kwargs):
        return await sleep(0 if seconds in (18, 20) else seconds, *args, **kwargs)
    monkeypatch.setattr('regional_knowledge.kaggle_recovery_dispatch.asyncio.sleep',wait)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind',['capture','dataset_verify','original_pages'])
async def test_actual_query_admission_between_short_snapshot_jobs_while_io_is_blocked(state,tmp_path,kind,original_native,fast_page_poll_wait):
    s=state;db=database();binding=PreReadyRecoveryBinding(s.run,'incarnation-a',s.generation,
        db.database_generation,db.writer_generation)
    active=(s.run,'incarnation-a',s.generation)
    native=object.__new__(NativeSnapshotFactory)
    native.database=db;native.identity=(s.run,s.nonce,'incarnation-a');native.limits=NS(timeout_seconds=10)
    native._owned_candidates=set();native._capabilities=set()
    native.current=lambda b:b==active
    started=asyncio.Event();finish_backup=asyncio.Event();upload_started=asyncio.Event();finish_upload=asyncio.Event()
    effects=[]
    class Tickets:
        async def issue_download(self,binding,key,blob):
            return SnapshotTicket('GET',sha(key.encode()),blob.key,blob.size,blob.sha256,10000,
                'https://fixture.invalid/archive',(('If-Match','version'),))
        async def upload_ticket(self,*,size,sha256):
            effects.append('grant')
            return SnapshotTicket('PUT',sha('snapshot:upload'.encode()),'blob',size,sha256,10000,
                'https://fixture.invalid/archive',(('Content-Length',str(size)),
                ('Content-Type','application/octet-stream'),('If-None-Match','*'))).wire()
    class Transfer:
        async def upload(self,ticket,path,*,operation_key):
            effects.append('upload');upload_started.set()
            assert ticket.operation_ref==sha(operation_key.encode())
            await finish_upload.wait()
            return 'immutable-version'
    tickets=Tickets()
    io=SnapshotIo(factory=native,tickets=tickets,transfer=Transfer())
    worker=WorkerRecoveryPhases(factory=native,download=lambda *a:None,workspace=lambda *a:tmp_path)
    worker.snapshot_io=io
    async def capture(binding,*,upload_callback,before_effect,**kwargs):
        effects.append('backup');started.set();await finish_backup.wait()
        await before_effect()
        blob=await upload_callback(tmp_path/'archive',size=1,sha256='a'*64)
        return dict(blob=blob.__dict__,applied_sequence=0)
    native.capture=capture
    async def verify(*args):
        effects.append('download');started.set();await finish_backup.wait()
        return dict(dataset_version=2,base_sequence=0)
    worker._dataset_verify=verify
    original=original_native.handler
    original.database=db;original.identity=native.identity;original.current=lambda b:b==active
    original.attached(s.generation);original.snapshot_io=io
    # This fixture enters the native page dispatcher directly, bypassing the
    # normal read_page() lookup. Keep its original-handle ownership proof real.
    original._records['retained-original']=dict(sha256='a'*64)
    async def pages(frame):
        effects.append('page');started.set();await finish_backup.wait()
        return dict(physical_page_index=0)
    original._execute=pages
    bridge=RecoveryPhaseDispatch(s.q,database=db,identity=native.identity,binding_current=lambda b:b==binding,
        snapshot_tickets=tickets,timeout_seconds=10)
    async def dispatch_transfer(*args):return None
    bridge.original_intake=NS(dispatch_transfer=dispatch_transfer)
    args=dict(versions={},expected_sequence=0) if kind=='capture' else dict(blob=dict(
        key='blob',size=1,sha256='a'*64,native_version='immutable-version'))
    if kind=='original_pages':args=dict(handle='retained-original',original_sha256='a'*64,index=0)
    producer=asyncio.create_task(bridge.request(binding,kind,args,operation_key='snapshot'))
    issued=[]

    async def pump_until(predicate):
        async with asyncio.timeout(8):
            while not predicate():
                if producer.done():
                    await producer
                    raise AssertionError('snapshot completed before the blocked I/O was released')
                work=await s.a.next_channel_work(s.run,s.token,s.generation)
                if work is None:await asyncio.sleep(.001);continue
                s.a.mark_work_sent(work)
                if work.kind=='read':
                    await s.a.finish_read(s.run,s.token,s.generation,answer(work))
                else:
                    frame=dict(type='DISPATCH',protocol_version=2,connection_generation=s.generation,
                        **dict(work.document_payload),compute_claim=work.compute_claim,
                        dispatch_generation=work.dispatch_generation)
                    if frame['phase']=='original_pages':issued.append(frame)
                    receipt=await (original(frame) if frame['phase']=='original_pages' else worker(frame))
                    await bridge.receive(response(s,frame,receipt['value']),run_id=s.run,token=s.token,generation=s.generation)
                await release(s,work)
                await asyncio.sleep(0)
    try:
        await pump_until(started.is_set)
        if kind=='original_pages':
            # A lost acknowledgement must replay the pending handle without
            # waiting on the renderer's original-file lock or starting twice.
            async with asyncio.timeout(.5):
                assert (await original(issued[0]))['value']['status']=='pending'
        read=await begin(s,'while-native-io-blocked')
        await pump_until(read.result.done)
        assert (await read.result).status=='ok' and not finish_backup.is_set() and not producer.done()
        finish_backup.set()
        if kind=='capture':
            await pump_until(upload_started.is_set)
            read=await begin(s,'while-upload-blocked')
            await pump_until(read.result.done)
            assert (await read.result).status=='ok' and not finish_upload.is_set() and not producer.done()
            finish_upload.set()
        await pump_until(producer.done)
        result=await producer
        assert result.get('applied_sequence',result.get('base_sequence',result.get('physical_page_index')))==0
        assert effects==({'capture':['backup','grant','upload'],'dataset_verify':['download'],'original_pages':['page']}[kind])
    finally:
        if not producer.done():producer.cancel()
        await asyncio.gather(producer,return_exceptions=True)
        await worker.aclose();await bridge.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize('scenario',['second_page','third_page','busy_slots'])
async def test_original_page_waiting_never_holds_compute_and_preserves_operation(state,original_native,scenario,fast_page_poll_wait):
    s=state;db=database();identity=(s.run,s.nonce,'incarnation-a');active=(s.run,'incarnation-a',s.generation)
    binding=PreReadyRecoveryBinding(s.run,active[1],s.generation,db.database_generation,db.writer_generation)
    native=object.__new__(NativeSnapshotFactory)
    native.database=db;native.identity=identity;native.limits=NS(timeout_seconds=10)
    native.current=lambda b:b==active;native._owned_candidates=set();native._capabilities=set()
    io=SnapshotIo(factory=native,tickets=None,transfer=None)
    worker=WorkerRecoveryPhases(factory=native,download=lambda *a:None,workspace=lambda *a:None);worker.snapshot_io=io
    original=original_native.handler
    original.database=db;original.identity=identity;original.current=lambda b:b==active
    original.attached(s.generation);original.snapshot_io=io
    # Direct dispatcher fixture: the runtime normally registers this record
    # during original_acquire before any original_pages phase is admitted.
    original._records['original']=dict(sha256='a'*64)
    started=[asyncio.Event() for _ in range(3)];finished=[asyncio.Event() for _ in range(3)];effects=[]
    running={'count':0,'peak':0}
    page_running={'count':0,'peak':0}
    def entered():
        running['count']+=1;running['peak']=max(running['peak'],running['count'])
    verified=[]
    async def render(frame):
        if frame['phase']=='original_verify':verified.append(True);return {'verified':True}
        index=frame['arguments']['index'];effects.append(index);started[index].set()
        page_running['count']+=1;page_running['peak']=max(page_running['peak'],page_running['count'])
        try:
            await finished[index].wait();return dict(physical_page_index=index)
        finally:page_running['count']-=1
    original._execute=render
    captures=[]
    async def capture(*args,**kwargs):captures.append(True);return {'applied_sequence':0}
    native.capture=capture
    bridge=RecoveryPhaseDispatch(s.q,database=db,identity=identity,binding_current=lambda b:b==binding,timeout_seconds=10)
    async def transfer(*args):return None
    bridge.original_intake=NS(dispatch_transfer=transfer)
    pending=[];receipts=[]
    def request(index):
        task=asyncio.create_task(bridge.request(binding,'original_pages',dict(handle='original',original_sha256='a'*64,index=index),
            operation_key='page:'+str(index)))
        pending.append(task);return task
    async def pump_until(predicate):
        async with asyncio.timeout(3):
            while not predicate():
                work=await s.a.next_channel_work(s.run,s.token,s.generation)
                if work is None:await asyncio.sleep(.001);continue
                s.a.mark_work_sent(work)
                if work.kind=='read':await s.a.finish_read(s.run,s.token,s.generation,answer(work))
                else:
                    frame=dict(type='DISPATCH',protocol_version=2,connection_generation=s.generation,
                        **dict(work.document_payload),compute_claim=work.compute_claim,dispatch_generation=work.dispatch_generation)
                    receipt=await (original(frame) if frame['phase'].startswith('original_') else worker(frame))
                    if frame['phase']=='original_pages':receipts.append((frame,receipt))
                    await bridge.receive(response(s,frame,receipt['value']),run_id=s.run,token=s.token,generation=s.generation)
                await release(s,work)
                await asyncio.sleep(0)
    occupied=asyncio.Event()
    async def hold(operation):
        entered()
        try:
            await occupied.wait();return {'complete':True}
        finally:running['count']-=1
    try:
        if scenario=='busy_slots':
            io.start('occupied-a',active,hold);io.start('occupied-b',active,hold)
            await asyncio.sleep(0)
        first=request(0)
        await pump_until(lambda:bool(receipts))
        assert receipts[0][1]['value']['status']=='pending'
        if scenario in ('second_page','third_page'):
            await pump_until(started[0].is_set)
            second=request(1)
            await pump_until(lambda:len(receipts)==2)
            assert receipts[1][1]['value']['status']=='pending' and not started[1].is_set()
            if scenario=='third_page':
                third=request(2)
                await pump_until(lambda:len(receipts)==3)
                assert receipts[2][1]['value']['status']=='pending' and not started[2].is_set()
                replay=request(2)  # The third page retains its exact operation key.
        else:
            await pump_until(started[0].is_set)
            second=request(0)  # Same durable/native operation, never a new retry key.
        read=await begin(s,'while-two-page-operations-wait')
        await pump_until(read.result.done)
        assert (await read.result).status=='ok' and not finished[0].is_set()
        proof=asyncio.create_task(bridge.request(binding,'original_verify',dict(handle='retained-original'),operation_key='verify-while-page-blocked'))
        pending.append(proof)
        await pump_until(proof.done)
        assert (await proof)=={'verified':True} and verified==[True] and not finished[0].is_set()
        if scenario!='busy_slots':
            # Queued pages cannot consume the slots that keep Saved advancing.
            saved=asyncio.create_task(bridge.request(binding,'capture',dict(versions={},expected_sequence=0),operation_key='capture-during-pages'))
            pending.append(saved)
            await pump_until(saved.done)
            assert (await saved)=={'applied_sequence':0} and captures==[True] and not finished[0].is_set()
        occupied.set()
        for event in finished:event.set()
        await pump_until(lambda:all(task.done() for task in pending))
        assert (await first)['physical_page_index']==0
        assert (await second)['physical_page_index']==(0 if scenario=='busy_slots' else 1)
        expected=[0] if scenario=='busy_slots' else [0,1,2] if scenario=='third_page' else [0,1]
        if scenario=='third_page':assert (await third)==(await replay)=={'physical_page_index':2}
        assert effects==expected and page_running=={'count':0,'peak':1}
        assert running['count']==0 and running['peak']<=2
        if scenario=='busy_slots':assert running['peak']==2
        assert [f['operation_key'] for f,_ in receipts]==['page:'+str(index) for index in expected]
    finally:
        for task in pending:
            if not task.done():task.cancel()
        await asyncio.gather(*pending,return_exceptions=True)
        await worker.aclose();await bridge.aclose()


@pytest.mark.asyncio
async def test_page_io_receipts_exceed_256_without_increasing_active_work():
    binding=('run','inc',1)
    io=SnapshotIo(factory=NS(_current=lambda b:None,limits=NS(timeout_seconds=2)),tickets=None,transfer=None)
    async def completed(operation):return {'page':True}
    gate=asyncio.Event()
    async def blocked(operation):await gate.wait();return {'page':True}
    try:
        first=None
        for index in range(257):
            receipt=io.start('page:'+str(index),binding,completed)
            if first is None:first=receipt
            await io.operations[receipt['handle']].task
        assert io.status(first['handle'],binding)=={'status':'complete','value':{'page':True}}
        one=io.start('blocked-one',binding,blocked);io.start('blocked-two',binding,blocked)
        with pytest.raises(SnapshotError,match='snapshot_io_capacity'):
            io.start('third',binding,blocked)
        assert io.start('blocked-one',binding,blocked)==one
    finally:await io.aclose()


@pytest.mark.asyncio
async def test_snapshot_io_rebind_keeps_one_operation_and_requires_current_attachment():
    active=[('run','inc',1)]
    native=NS(_current=lambda b:None if b==active[0] else (_ for _ in ()).throw(SnapshotError('detached')),
              limits=NS(timeout_seconds=2))
    io=SnapshotIo(factory=native,tickets=None,transfer=None)
    started=asyncio.Event();complete=asyncio.Event();calls=[]
    async def work(operation):calls.append(True);started.set();await complete.wait();return {'verified':True}
    first=io.start('same-operation',active[0],work)
    await started.wait()
    active[0]=('run','inc',2)
    with pytest.raises(SnapshotError):io.status(first['handle'],('run','inc',1))
    io.rebind(active[0]);complete.set()
    await io.operations[first['handle']].task
    assert io.status(first['handle'],active[0])==dict(status='complete',value={'verified':True})
    assert io.start('same-operation',active[0],work)==first and len(calls)==1
    await io.aclose()


@pytest.mark.asyncio
async def test_page_lock_timing_excludes_snapshot_attachment_wait(original_native,monkeypatch,caplog):
    import regional_knowledge.kaggle_original_native as original_module
    from test_kaggle_original_intake import frame
    caplog.set_level('INFO',logger=original_module.__name__)
    clock=[0.]
    monkeypatch.setattr(original_module,'time',NS(monotonic=lambda:clock[0]))
    binding=('run','inc',1);active=[binding]
    factory=object.__new__(NativeSnapshotFactory)
    factory.current=lambda value:value==active[0]
    factory.limits=NS(timeout_seconds=10)
    io=SnapshotIo(factory=factory,tickets=None,transfer=None)
    original=original_native.handler;original.snapshot_io=io
    original._records['fixture']=dict(sha256='a'*64)
    async def execute(frame):return {'physical_page_index':0}
    monkeypatch.setattr(original,'_execute',execute)
    try:
        receipt=await original(frame('original_pages',{'handle':'fixture','original_sha256':'a'*64,'index':0}))
        active[0]=None
        await asyncio.sleep(0)  # The real I/O task now waits for its attachment.
        task=io.operations[receipt['value']['handle']].task
        assert not task.done()
        clock[0]=10.;active[0]=binding
        io.rebind(binding)
        await task
        events=[r for r in caplog.records if 'native_original_page stage=book_lock_acquired' in r.message]
        assert len(events)==1 and events[0].args[-1]==0
    finally:await io.aclose()


@pytest.mark.asyncio
async def test_known_migration_busy_retries_one_new_job_and_then_reuses_success(state,monkeypatch):
    from regional_knowledge.kaggle_schema_live import LiveSchemaMigrations
    from regional_knowledge.kaggle_schema_migrate import MigrationDenied
    s=state;db=database();binding=PreReadyRecoveryBinding(s.run,'incarnation-a',s.generation,
        db.database_generation,db.writer_generation)
    native=object.__new__(NativeSnapshotFactory)
    native.database=db;native.identity=(s.run,s.nonce,'incarnation-a');native.current=lambda b:True
    native._owned_candidates=set();native._capabilities=set()
    worker=WorkerRecoveryPhases(factory=native,download=lambda *a:None,workspace=lambda *a:None)
    worker.schema_control=LiveSchemaMigrations(files={'sql/001_test.sql':b'SELECT 1;'},
        acquire=None,current=lambda _:None,download=None,database=db)
    calls=[]
    async def migrate(*args):
        calls.append(True)
        if len(calls)==1:raise MigrationDenied('migration_busy')
        return dict(schema_version=1)
    monkeypatch.setattr(LiveSchemaMigrations,'__call__',migrate)
    bridge=RecoveryPhaseDispatch(s.q,database=db,identity=native.identity,binding_current=lambda b:b==binding)
    async def run():
        task=asyncio.create_task(bridge.request(binding,'schema_migrate',{},operation_key='schema'))
        async with asyncio.timeout(2):
            while not task.done():
                work=await s.a.next_channel_work(s.run,s.token,s.generation)
                if work is None:await asyncio.sleep(.001);continue
                s.a.mark_work_sent(work)
                frame=dict(type='DISPATCH',protocol_version=2,connection_generation=s.generation,
                    **dict(work.document_payload),compute_claim=work.compute_claim,dispatch_generation=work.dispatch_generation)
                receipt=await worker(frame)
                await bridge.receive(response(s,frame,receipt['value']),run_id=s.run,token=s.token,generation=s.generation)
                await release(s,work)
                await asyncio.sleep(0)
        return await task
    try:
        assert (await run())==dict(status='rejected',reason='migration_busy',retryable=True)
        assert await run()==dict(schema_version=1)
        assert await run()==dict(schema_version=1) and len(calls)==2
        with s.q.connect(write=False) as conn:
            assert [r[0] for r in conn.execute("SELECT idempotency FROM jobs WHERE kind='recovery_phase' ORDER BY rowid")]==[
                'recovery:schema','recovery:schema:retry:1']
    finally:
        await worker.aclose();await bridge.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(('cause','safe_code'),[
    ('snapshot_native_version_mismatch','versions'),
    ('snapshot_receipt_metadata_bound','prefix'),
    ('snapshot_stage0_private_output_exclusion_required','workspace'),
    ('native_restore_binding_changed','binding'),
    ('snapshot_transfer_upload_unknown','upload_unknown'),
    ('native_backup_scoped_transport_unavailable','transport'),
    ('native_backup_version_or_writer','versions'),
    ('native_backup_pgvector_version','versions'),
    ('native_backup_cluster_not_dedicated','cluster'),
    ('native_backup_source_changed','source_changed'),
    ('native_backup_upload_receipt','upload_receipt'),
    ('snapshot_private_workspace_required','workspace'),
    ('snapshot_member_path_budget','archive'),
    ('snapshot_nonregular_member','archive'),
    ('snapshot_file_budget','archive'),
    ('snapshot_live_or_replica_state_refused','archive'),
    ('snapshot_applied_prefix_gap','prefix'),
    ('snapshot_disk_budget','disk'),
    ('snapshot_archive_byte_budget','archive'),
    ('snapshot_native_command_failed','subprocess'),
    ('snapshot_transfer_download_identity','download_identity'),
    ('snapshot_transfer_download_bytes','download_bytes'),
    ('snapshot_transfer_download_unavailable','download_unavailable'),
    ('snapshot_transfer_scope_or_expiry','transfer_scope'),
    ('unknown_transfer','unclassified'),
    ('unknown_snapshot','unclassified'),
    ('extra_args','unclassified'),
    ('other_exception','unclassified'),
])
async def test_snapshot_io_failed_status_returns_and_logs_only_exact_safe_code_once(caplog,cause,safe_code):
    secret='postgres://fixture:DO_NOT_LOG@private.invalid/path?token=fixture'
    from regional_knowledge.native_snapshot_transfer import SnapshotTransferError
    if cause=='unknown_transfer':
        original=SnapshotTransferError('snapshot_transfer_download_bytes '+secret)
    elif cause.startswith('snapshot_transfer_'):
        original=SnapshotTransferError(cause)
    elif cause=='unknown_snapshot':
        original=SnapshotError('snapshot_disk_budget '+secret)
    elif cause=='extra_args':
        original=SnapshotError('snapshot_disk_budget',secret)
    elif cause=='other_exception':
        original=RuntimeError(secret)
    else:
        original=SnapshotError(cause)
    binding=('run','incarnation',1)
    native=NS(_current=lambda _:None,limits=NS(timeout_seconds=2))
    io=SnapshotIo(factory=native,tickets=None,transfer=None)
    captures=[]
    async def failed_capture(operation):
        captures.append(operation)
        raise original
    started=io.start('one-failed-capture',binding,failed_capture)
    task=io.operations[started['handle']].task
    try:
        await asyncio.gather(task,return_exceptions=True)
        with caplog.at_level('WARNING',logger='regional_knowledge.kaggle_snapshot_io'):
            for _ in range(3):
                assert io.status(started['handle'],binding)==dict(
                    status='rejected',reason='snapshot_io_rejected',failure_code=safe_code)
        records=[record.getMessage() for record in caplog.records
                 if record.name=='regional_knowledge.kaggle_snapshot_io']
        logged_code=cause if cause not in ('unknown_transfer','unknown_snapshot','extra_args','other_exception') else safe_code
        assert records==[f'snapshot_io failed code={logged_code} error_type={type(original).__name__}']
        assert secret not in caplog.text
        assert task.exception() is original
        assert io.start('one-failed-capture',binding,failed_capture)==started
        assert io.operations[started['handle']].task is task and len(captures)==1
    finally:
        await io.aclose()
