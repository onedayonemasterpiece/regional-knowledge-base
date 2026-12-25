import importlib.util
from pathlib import Path
from enum import Enum
import json
import pytest
from uuid import uuid4



def test_archived_unknown_does_not_block_one_current_request(tmp_path):
    from regional_knowledge.bge_queue import BgeQueue
    q=BgeQueue(tmp_path/'unknown-orphan.sqlite',clock=lambda:1000.)
    before=q.request_startup()['run_id'];ref='owner/rkb-bge-m3-cpu'
    assert q.launch_claim(before,provider_ref=ref)
    with q.connect() as db:
        db.execute("update runs set status='expired' where id=?",(before,))
        db.execute('update control set current_run=null,successor=null where id=1')
    second=next(row['id'] for row in q.maintenance() if row['id']!=before and row['status']=='starting')
    assert q.launch_claim(second,provider_ref=ref)
    assert q.launch_claim(second,provider_ref=ref) is None
    with q.connect(write=False) as db:
        assert db.execute('select launch_state from runs where id=?',(before,)).fetchone()[0]=='dispatching'
        assert db.execute('select count(*) from runs').fetchone()[0]==2


def test_ready_writer_can_prequeue_one_successor_without_activating_it(tmp_path):
    """Queue latency overlaps useful work; an early CPU allocation stays parked."""
    from regional_knowledge.bge_queue import BgeQueue, ROTATE_SECONDS, RevokedRun
    now=[1000.]
    q=BgeQueue(tmp_path/'hot-rotation.sqlite',clock=lambda:now[0])
    run=q.request_startup()['run_id'];ref='owner/rkb-bge-m3-cpu'
    token=q.launch_claim(run,provider_ref=ref)
    q.launch_record(run,ref,provider_version=7);q.heartbeat(run,token,ready=True)
    new=q.reserve_successor()
    assert q.reserve_successor()==new
    next_token=q.launch_claim(new,provider_ref=ref)
    assert next_token and q.launch_claim(new,provider_ref=ref) is None
    template=(Path(__file__).parents[1]/'scripts/production/bge_kaggle_worker.py').read_text()
    generated=controller().worker_source(template,q,new,next_token,'https://example.invalid/bge-worker',transport='wss')
    assert "'wait_for_activation': True" in generated
    q.launch_record(new,ref,provider_version=8)
    assert q.activation_status(new,next_token)=={'activate':False,'reason':'predecessor_serving'}
    with pytest.raises(RevokedRun):q.activation_status(new,'wrong-token')
    for step in range(1,ROTATE_SECONDS//60+1):
        now[0]=1000.+step*60
        q.record_request_activity();q.heartbeat(run,token)
    q.maintenance()
    with q.connect(write=False) as db:
        assert tuple(db.execute('SELECT current_run,successor FROM control').fetchone())==(run,new)
        assert db.execute('SELECT status FROM runs WHERE id=?',(run,)).fetchone()[0]=='draining'
    assert q.activation_status(new,next_token)=={'activate':False,'reason':'predecessor_draining'}
    # Local pointer loss is not native termination proof.
    with q.connect() as db:
        db.execute("UPDATE runs SET status='expired' WHERE id=?",(run,))
        db.execute('UPDATE control SET current_run=NULL')
    q.maintenance()
    assert q.activation_status(new,next_token)=={'activate':False,'reason':'predecessor_terminal_receipt_pending'}
    from regional_knowledge.kaggle_provider_terminal import _NativeTerminalProof, _SNAPSHOT, _OBSERVED
    with q.connect(write=False) as db:old=dict(db.execute('SELECT * FROM runs WHERE id=?',(run,)).fetchone())
    now[0]+=1
    proof=_NativeTerminalProof({k:old[k] for k in _SNAPSHOT},now[0],now[0],'COMPLETE',_seal=_OBSERVED)
    assert q.retire_provider_reservation(proof)
    q.maintenance()
    assert q.activation_status(new,next_token)['activate'] is True
    from regional_knowledge.bge_queue import runtime_started
    with q.connect() as db:db.execute('UPDATE runs SET ready_at=? WHERE id=?',(now[0],new))
    with q.connect(write=False) as db:
        assert runtime_started(db.execute('SELECT * FROM runs WHERE id=?',(new,)).fetchone())==1000.
    with q.connect(write=False) as db:
        assert db.execute('SELECT count(*) FROM runs').fetchone()[0]==2
        assert tuple(db.execute('SELECT current_run,successor FROM control').fetchone())==(new,None)


def test_automatic_preallocation_repeats_after_successor_becomes_ready(tmp_path):
    from regional_knowledge.bge_queue import BgeQueue
    from regional_knowledge.kaggle_provider_terminal import _NativeTerminalProof, _SNAPSHOT, _OBSERVED
    now=[1000.]
    q=BgeQueue(tmp_path/'continuous-prequeue.sqlite',clock=lambda:now[0])
    old=q.request_startup()['run_id'];ref='owner/rkb-bge-m3-cpu'
    token=q.launch_claim(old,provider_ref=ref);q.launch_record(old,ref,provider_version=7)
    q.maintenance(preallocate=True)
    with q.connect(write=False) as db:
        cold_successor=db.execute('SELECT successor FROM control').fetchone()[0]
        assert cold_successor is not None
    q.heartbeat(old,token,ready=True)
    q.maintenance()
    with q.connect(write=False) as db:assert db.execute('SELECT successor FROM control').fetchone()[0]==cold_successor
    q.maintenance(preallocate=True)
    with q.connect(write=False) as db:new=db.execute('SELECT successor FROM control').fetchone()[0]
    next_token=q.launch_claim(new,provider_ref=ref);q.launch_record(new,ref,provider_version=8)
    assert q.activation_status(new,next_token)['activate'] is False
    for _ in range(3):q.maintenance(preallocate=True)
    with q.connect(write=False) as db:
        assert db.execute('SELECT count(*) FROM runs').fetchone()[0]==2
        row=dict(db.execute('SELECT * FROM runs WHERE id=?',(old,)).fetchone())
    now[0]+=1
    proof=_NativeTerminalProof({k:row[k] for k in _SNAPSHOT},now[0],now[0],'COMPLETE',_seal=_OBSERVED)
    assert q.retire_provider_reservation(proof)
    now[0]+=300  # Lost ready heartbeat expires through the existing lifecycle.
    assert q.request_startup()['run_id']==new
    q.maintenance(preallocate=True)
    assert q.activation_status(new,next_token)['activate'] is True
    q.heartbeat(new,next_token,ready=True)
    q.maintenance(preallocate=True)
    with q.connect(write=False) as db:
        current,successor=db.execute('SELECT current_run,successor FROM control').fetchone()
        assert current==new and successor not in (None,old,new)
        assert db.execute('SELECT count(*) FROM runs').fetchone()[0]==3


def test_controller_uses_compute_peer_instead_of_writer_successor(monkeypatch,tmp_path):
    from regional_knowledge.bge_queue import BgeQueue
    module=controller()
    monkeypatch.setenv('KAGGLE_USERNAME','fixture-owner')
    monkeypatch.setenv('RKB_BGE_KERNEL_SLUG','rkb-bge-m3-cpu')
    now=[1000.]
    queue=BgeQueue(tmp_path/'compute-role.sqlite',clock=lambda:now[0])
    writer_ref='fixture-owner/rkb-bge-m3-cpu'
    current=queue.request_startup()['run_id']
    token=queue.launch_claim(current,provider_ref=writer_ref)
    nonce=queue.prepare_channel(current)
    queue.launch_record(current,writer_ref,provider_version=470)
    attachment=queue.attach_channel(current,token,nonce,'writer-incarnation')
    generation=attachment['connection_generation']
    queue.heartbeat(current,token,ready=True,connection_generation=generation)
    parked=queue.reserve_successor()
    parked_token=queue.launch_claim(parked,provider_ref=writer_ref)
    queue.launch_record(parked,writer_ref,provider_version=471)

    runs=module.maintain_worker_roles(queue,object())
    helper_ref='fixture-owner/rkb-bge-m3-cpu-compute'
    with queue.connect(write=False) as db:
        pointers=db.execute('SELECT current_run,successor FROM control WHERE id=1').fetchone()
        parked_row=db.execute('SELECT status,launch_state FROM runs WHERE id=?',(parked,)).fetchone()
        helper_count=db.execute("SELECT count(*) FROM runs WHERE compute_only=1 AND provider_ref=?",(helper_ref,)).fetchone()[0]
    # Keep the dispatched successor linked as the exact provider owner
    # until its terminal receipt arrives; only then may the compute slot open.
    assert tuple(pointers)==(current,parked)
    assert tuple(parked_row)==('expired','dispatched')
    assert helper_count==0  # Never launch a third CPU session before exact terminal proof.
    assert parked in queue.provider_owned_run_ids()

    from regional_knowledge.kaggle_provider_terminal import _NativeTerminalProof,_SNAPSHOT,_OBSERVED
    now[0]+=1
    with queue.connect(write=False) as db:parked_row=dict(db.execute('SELECT * FROM runs WHERE id=?',(parked,)).fetchone())
    proof=_NativeTerminalProof({key:parked_row[key] for key in _SNAPSHOT},
        now[0],now[0],'COMPLETE',_seal=_OBSERVED)
    assert queue.retire_provider_reservation(proof)
    with queue.connect(write=False) as db:
        assert tuple(db.execute('SELECT current_run,successor FROM control WHERE id=1').fetchone())==(current,None)

    runs=module.maintain_worker_roles(queue,object())
    helper=next(row for row in runs if row['provider_ref']==helper_ref)
    with queue.connect(write=False) as db:
        helper_row=db.execute('SELECT compute_only,status FROM runs WHERE id=?',(helper['id'],)).fetchone()
    assert tuple(helper_row)==(1,'starting')
    assert helper['id'] in queue.provider_owned_run_ids()
    assert parked not in queue.provider_owned_run_ids()
    assert module.compute_notebook_ref()==helper_ref
    runs_again=module.maintain_worker_roles(queue,object())
    assert next(row for row in runs_again if row['provider_ref']==helper_ref)['id']==helper['id']
    with queue.connect(write=False) as db:
        assert db.execute("SELECT count(*) FROM runs WHERE compute_only=1 AND provider_ref=?",(helper_ref,)).fetchone()[0]==1
        assert db.execute('SELECT current_run,successor FROM control WHERE id=1').fetchone()[0]==current


def test_controller_keeps_unknown_or_attached_successors_fenced(tmp_path):
    from regional_knowledge.bge_queue import BgeQueue
    queue=BgeQueue(tmp_path/'successor-fences.sqlite',clock=lambda:1000.)
    writer_ref='owner/rkb-bge-m3-cpu'
    current=queue.request_startup()['run_id']
    token=queue.launch_claim(current,provider_ref=writer_ref)
    nonce=queue.prepare_channel(current)
    queue.launch_record(current,writer_ref,provider_version=7)
    attachment=queue.attach_channel(current,token,nonce,'writer-incarnation')
    queue.heartbeat(current,token,ready=True,connection_generation=attachment['connection_generation'])

    unknown=queue.reserve_successor()
    queue.launch_claim(unknown,provider_ref=writer_ref)  # Submission outcome is not known.
    assert queue.retire_unattached_successor() is None
    module=controller()
    module.maintain_worker_roles(queue,object())
    with queue.connect(write=False) as db:
        assert db.execute("SELECT count(*) FROM runs WHERE compute_only=1").fetchone()[0]==0
        assert db.execute('SELECT successor FROM control WHERE id=1').fetchone()[0]==unknown

    with queue.connect() as db:
        db.execute("UPDATE runs SET launch_state='dispatched',provider_version=8 WHERE id=?",(unknown,))
        db.execute("UPDATE runs SET connection_generation=1,channel_active=1 WHERE id=?",(unknown,))
    assert queue.retire_unattached_successor() is None
    with queue.connect(write=False) as db:
        assert db.execute('SELECT successor FROM control WHERE id=1').fetchone()[0]==unknown
        assert db.execute("SELECT count(*) FROM runs WHERE compute_only=1").fetchone()[0]==0


def test_preparation_failure_receipt_identifies_stage_without_secrets():
    """Installed logs give root-cause boundary without echoing env/token/URL."""
    module=controller()
    private="SECRET_VALUE_1234 https://private.example/?token=leak"
    exc=ValueError(private)
    expected=('create_private_folder','verify_empty_journal_intent',
              'compose_notebook_source','write_private_notebook','write_private_metadata')
    for stage in expected:
        row=module.provider_boundary_report(exc,'synthetic-run','launch_preparation',stage)
        raw=json.dumps(row)
        assert row==dict(event='bge_provider_boundary_failed',
                         run_id='synthetic-run',boundary='launch_preparation',
                         submission_state='not_sent',error_type='ValueError',
                         preparation_step=stage)
        assert private not in raw and 'SECRET_VALUE_1234' not in raw
    provider=module.provider_boundary_report(RuntimeError(private),
        'synthetic-run','save_kernel','provider_submission')
    assert provider['submission_state']=='unknown'
    assert 'preparation_step' not in provider
    assert private not in json.dumps(provider)
    forged=module.provider_boundary_report(exc,'synthetic-run','launch_preparation',
        'UNVERIFIED_'+private)
    assert forged['preparation_step']=='not_started'


def test_kaggle_status_accepts_current_sdk_enum_and_legacy_dictionary():
    path=Path(__file__).resolve().parents[1]/'scripts/production/bge_kaggle_controller.py'
    spec=importlib.util.spec_from_file_location('bge_controller_test',path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    class KernelWorkerStatus(Enum):ERROR=1;RUNNING=2
    class Response:status=KernelWorkerStatus.ERROR
    assert module.provider_phase(Response())=='ERROR'
    assert module.provider_phase({'status':'failed'})=='FAILED'
    assert module.provider_phase({'status':KernelWorkerStatus.RUNNING})=='RUNNING'

def controller():
    spec=importlib.util.spec_from_file_location('bge_controller_test',Path(__file__).resolve().parents[1]/'scripts/production/bge_kaggle_controller.py')
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module


def maintenance_main_fixture(monkeypatch,tmp_path):
    import sys
    from types import SimpleNamespace
    from regional_knowledge.bge_queue import BgeQueue

    module=controller();queue=BgeQueue(tmp_path/'PRIVATE.sqlite')
    monkeypatch.setattr(module,'BgeQueue',lambda _:queue)
    monkeypatch.setattr(module,'reconcile_provider_history',lambda *a,**kw:None)
    api=SimpleNamespace(authenticate=lambda:None)
    monkeypatch.setitem(sys.modules,'kaggle.api.kaggle_api_extended',
        SimpleNamespace(KaggleApi=lambda:api))
    read_text=Path.read_text
    monkeypatch.setattr(Path,'read_text',lambda self,*a,**kw:
        'KAGGLE_RKB_USERNAME=fixture-owner\nKAGGLE_RKB_KEY=fixture-secret\n'
        if self==Path('/home/dev/.env') else read_text(self,*a,**kw))
    monkeypatch.setenv('RKB_BGE_TARGET_CONFIG','')
    monkeypatch.setenv('RKB_BGE_QUEUE_PATH',str(queue.path))
    monkeypatch.setenv('RKB_BGE_BROKER_URL','https://fixture.invalid')
    return module,queue


def sqlite_failure(code=None,name=None):
    import sqlite3
    error=sqlite3.OperationalError('PRIVATE database or provider payload')
    if code is not None:error.sqlite_errorcode=code
    if name is not None:error.sqlite_errorname=name
    return error

@pytest.mark.parametrize('code,name,expected',[
    (5,'SQLITE_BUSY',True),(517,'SQLITE_BUSY_SNAPSHOT',True),
    (261,'SQLITE_BUSY_RECOVERY',True),(10,'SQLITE_IOERR',True),
    (266,'SQLITE_IOERR_READ',True),(6,'SQLITE_LOCKED',False),
    (262,'SQLITE_LOCKED_SHAREDCACHE',False),(13,'SQLITE_FULL',False),
    (None,None,False),
])
def test_controller_retry_classifies_sqlite_primary_code(code,name,expected):
    module=controller()
    assert module.retryable_controller_queue_error(sqlite_failure(code,name)) is expected


@pytest.mark.parametrize('failures,expected',[
    (1,5),(2,10),(3,20),(4,40),(5,60),(6,60),(30,60),
])
def test_controller_queue_retry_delay_is_capped(failures,expected):
    module=controller()
    assert module.controller_queue_retry_delay(failures)==expected



def test_installed_rotation_refreshes_main_before_any_provider_claim(monkeypatch,tmp_path):
    import sys
    from types import SimpleNamespace
    module,queue=maintenance_main_fixture(monkeypatch,tmp_path)
    queue.request_startup()
    source=tmp_path/'installed';scripts=source/'scripts/production';scripts.mkdir(parents=True)
    (source/'.rkb-release-sha').write_text('a'*40)
    (scripts/'bge_kaggle_worker.py').write_text('# fixture')
    monkeypatch.setattr(module,'__file__',str(scripts/'bge_kaggle_controller.py'))
    monkeypatch.setenv('KAGGLE_USERNAME','fixture-owner')
    class Exec(BaseException):pass
    calls=[]
    def refresh():
        calls.append('refresh')
        raise Exec
    monkeypatch.setitem(sys.modules,'deploy_story_registry',SimpleNamespace(refresh_main_for_rotation=refresh))
    monkeypatch.setattr(queue,'launch_claim',lambda *a,**kw:pytest.fail('claim before release refresh'))
    with pytest.raises(Exec):module.main()
    assert calls==['refresh']


def assert_maintenance_log(caplog,tmp_path,*,retry):
    events=[json.loads(record.message) for record in caplog.records
        if 'bge_controller_queue_tick_failed' in record.message]
    assert len(events)==1
    event=events[0]
    assert event['error_type']=='OperationalError'
    assert event['retry_next_tick'] is retry
    assert 'PRIVATE' not in json.dumps(event) and str(tmp_path) not in json.dumps(event)
    return event


def test_maintenance_busy_retries_next_tick_without_repeating_unknown_launch(monkeypatch,tmp_path,caplog):
    import sqlite3
    import pytest
    module,queue=maintenance_main_fixture(monkeypatch,tmp_path)
    run=queue.request_startup()['run_id']
    queue.launch_claim(run,provider_ref='fixture-owner/stable-slug')
    holder=sqlite3.connect(queue.path);holder.execute('BEGIN IMMEDIATE')
    observations=[];sleeps=[];owner_reads=[]
    owners=queue.provider_owned_run_ids
    def read_owners():
        assert sleeps==[5]  # No owner/launch processing on the failed tick.
        owner_reads.append(True)
        return owners()
    monkeypatch.setattr(queue,'provider_owned_run_ids',read_owners)
    def observe(*args,**kwargs):
        observations.append(True)
        return False  # Exact original launch remains unknown.
    monkeypatch.setattr(module,'reconcile_launch_due',observe)
    monkeypatch.setattr(queue,'launch_claim',lambda *a,**kw:pytest.fail('repeat launch claim'))
    class StopLoop(BaseException):pass
    def tick(seconds):
        assert seconds==5
        sleeps.append(seconds)
        if len(sleeps)==1:holder.rollback()
        else:raise StopLoop
    monkeypatch.setattr(module.time,'sleep',tick)
    try:
        with pytest.raises(StopLoop):module.main()
    finally:holder.close()
    assert sleeps==[5,5] and len(owner_reads)==len(observations)==1
    with queue.connect(write=False) as db:
        assert db.execute('SELECT launch_state FROM runs WHERE id=?',(run,)).fetchone()[0]=='dispatching'
        assert db.execute('SELECT count(*) FROM runs').fetchone()[0]==1
    event=assert_maintenance_log(caplog,tmp_path,retry=True)
    assert event['sqlite_errorcode']==sqlite3.SQLITE_BUSY
    assert event['sqlite_errorname']=='SQLITE_BUSY'
    assert event['error_frames'][0]['file']=='bge_kaggle_controller.py'
    assert event['error_frames'][-1]['function']=='connect'
    assert 1<=len(event['error_frames'])<=3


def test_maintenance_busy_rolls_back_before_next_tick(monkeypatch,tmp_path,caplog):
    import sqlite3
    import pytest
    module,queue=maintenance_main_fixture(monkeypatch,tmp_path)
    run=queue.request_startup()['run_id']
    with queue.connect(write=False) as db:
        before=db.execute('SELECT useful FROM runs WHERE id=?',(run,)).fetchone()[0]
    expire=queue._expire;failed=[];sleeps=[]
    def fail_once(db,now):
        if not failed:
            failed.append(True)
            db.execute('UPDATE runs SET useful=-1 WHERE id=?',(run,))
            raise sqlite_failure(517,'SQLITE_BUSY_SNAPSHOT')
        return expire(db,now)
    monkeypatch.setattr(queue,'_expire',fail_once)
    def owners():
        assert sleeps==[5]
        return []  # Recovery reaches successful maintenance without provider I/O.
    monkeypatch.setattr(queue,'provider_owned_run_ids',owners)
    class StopLoop(BaseException):pass
    def tick(seconds):
        assert seconds==5
        sleeps.append(seconds)
        with queue.connect(write=False) as db:
            assert db.execute('SELECT useful FROM runs WHERE id=?',(run,)).fetchone()[0]==before
        if len(sleeps)==2:raise StopLoop
    monkeypatch.setattr(module.time,'sleep',tick)
    with pytest.raises(StopLoop):module.main()
    assert sleeps==[5,5]
    assert_maintenance_log(caplog,tmp_path,retry=True)


@pytest.mark.parametrize('code,name',[
    (1,'SQLITE_ERROR'),(6,'SQLITE_LOCKED'),
    (262,'SQLITE_LOCKED_SHAREDCACHE'),(13,'SQLITE_FULL'),(None,None),
])
def test_maintenance_nonbusy_failure_is_logged_and_reraised(monkeypatch,tmp_path,caplog,code,name):
    module,queue=maintenance_main_fixture(monkeypatch,tmp_path)
    error=sqlite_failure(code,name)
    def fail(**kwargs):raise error
    monkeypatch.setattr(queue,'maintenance',fail)
    monkeypatch.setattr(module.time,'sleep',lambda _:pytest.fail('nonbusy retry'))
    with pytest.raises(type(error)) as caught:module.main()
    assert caught.value is error
    assert_maintenance_log(caplog,tmp_path,retry=False)


@pytest.mark.parametrize('stage',['provider_reconciliation','role_maintenance','provider_owner_read'])
def test_controller_sqlite_ioerr_retries_whole_tick_without_restart_or_launch(
        monkeypatch,tmp_path,caplog,stage):
    import sqlite3
    module,queue=maintenance_main_fixture(monkeypatch,tmp_path)
    error=sqlite_failure(sqlite3.SQLITE_IOERR,'SQLITE_IOERR')
    attempts=[]
    if stage=='provider_reconciliation':
        def fail_once(*args,**kwargs):
            if not attempts:
                attempts.append(True)
                raise error
        monkeypatch.setattr(module,'reconcile_provider_history',fail_once)
    elif stage=='role_maintenance':
        def fail_once(*args,**kwargs):
            if not attempts:
                attempts.append(True)
                raise error
            return []
        monkeypatch.setattr(module,'maintain_worker_roles',fail_once)
    else:
        def fail_once():
            if not attempts:
                attempts.append(True)
                raise error
            return []
        monkeypatch.setattr(queue,'provider_owned_run_ids',fail_once)

    class StopLoop(BaseException):pass
    sleeps=[]
    def tick(seconds):
        assert seconds==5
        sleeps.append(seconds)
        if len(sleeps)==2:raise StopLoop
    monkeypatch.setattr(module.time,'sleep',tick)
    with pytest.raises(StopLoop):module.main()
    assert attempts==[True] and sleeps==[5,5]
    event=assert_maintenance_log(caplog,tmp_path,retry=True)
    assert event['stage']==stage
    assert event['sqlite_errorcode']==sqlite3.SQLITE_IOERR
    assert event['sqlite_errorname']=='SQLITE_IOERR'


@pytest.mark.parametrize('status',['draining','starting'])
def test_disconnected_attached_run_probes_before_lease_expiry_with_existing_rate_limit(status):
    module=controller()
    class Queue:
        def clock(self):return 1000.
        def _run_expired(self,run,now):return False
    q=Queue();run=dict(id='disconnected-'+status,status=status,channel_active=1,connection_generation=1)
    assert not module.lease_terminal_probe_due(q,run,now=0.)
    run['channel_active']=0
    assert module.lease_terminal_probe_due(q,run,now=0.)
    assert not module.lease_terminal_probe_due(q,run,now=29.)
    assert module.lease_terminal_probe_due(q,run,now=30.)
    assert not module.lease_terminal_probe_due(q,dict(run,id='never-attached',status='starting',connection_generation=0),now=0.)
    assert module.lease_terminal_probe_due(q,dict(run,id='submitted-cold',status='starting',connection_generation=0,provider_version=7),now=0.)

def test_stable_notebook_across_runs_and_frozen_legacy_unknown_launch(monkeypatch,tmp_path):
    module=controller();monkeypatch.setenv('KAGGLE_USERNAME','fixture-owner')
    a={'id':str(uuid4()),'launch_state':'pending','provider_ref':None};b={**a,'id':str(uuid4())}
    assert module.notebook_ref(a,tmp_path)==module.notebook_ref(b,tmp_path)=='fixture-owner/rkb-bge-m3-cpu'
    a['launch_state']='dispatching';folder=tmp_path/a['id'];folder.mkdir()
    (folder/'kernel-metadata.json').write_text(json.dumps({'id':'fixture-owner/legacy-run-slug'}))
    assert module.notebook_ref(a,tmp_path)=='fixture-owner/legacy-run-slug'
    a['provider_ref']='fixture-owner/frozen-slug';monkeypatch.setenv('RKB_BGE_KERNEL_SLUG','changed-slug')
    assert module.notebook_ref(a,tmp_path)=='fixture-owner/frozen-slug'
    monkeypatch.setenv('RKB_BGE_KERNEL_SLUG','../unsafe')
    import pytest
    with pytest.raises(ValueError):module.notebook_ref(b,tmp_path)

def test_unknown_save_binds_source_run_and_version_without_second_push(monkeypatch,tmp_path):
    from regional_knowledge.bge_queue import BgeQueue
    module=controller();queue=BgeQueue(tmp_path/'queue.sqlite');queue.enqueue('actor','query',['fixture'])
    run=next(r for r in queue.maintenance() if r['status']=='starting');ref='fixture-owner/rkb-bge-m3-cpu'
    assert queue.launch_claim(run['id'],provider_ref=ref)
    run=next(r for r in queue.maintenance() if r['id']==run['id'])
    monkeypatch.setattr(module,'notebook_snapshot',lambda api,ref:{'run_id':'previous-run','version':4})
    assert not module.reconcile_launch(None,queue,run,ref)
    assert next(r for r in queue.maintenance() if r['id']==run['id'])['launch_state']=='dispatching'
    monkeypatch.setattr(module,'notebook_snapshot',lambda api,ref:{'run_id':run['id'],'version':5})
    assert module.reconcile_launch(None,queue,run,ref)
    bound=next(r for r in queue.maintenance() if r['id']==run['id']);assert bound['provider_version']==5
    assert queue.launch_claim(run['id'],provider_ref=ref) is None
    monkeypatch.setattr(module,'notebook_snapshot',lambda api,ref:{'run_id':run['id'],'version':6})
    assert not module.reconcile_launch(None,queue,bound,ref)
    import pytest
    with pytest.raises(ValueError):queue.launch_record(run['id'],ref,provider_version=6)
    with pytest.raises(ValueError):queue.launch_record(run['id'],'fixture-owner/another-slug')



def test_old_ready_run_terminal_does_not_resurrect_completed_idle_demand(tmp_path):
    from regional_knowledge.bge_queue import BgeQueue
    now=[1000.]
    queue=BgeQueue(tmp_path/'idle-terminal.sqlite',clock=lambda:now[0])
    demand=queue.request_startup()
    run_id=demand['run_id'];ref='fixture-owner/stable-slug'
    token=queue.launch_claim(run_id,provider_ref=ref)
    queue.launch_record(run_id,ref,provider_version=7)
    queue.heartbeat(run_id,token,ready=True)
    with queue.connect() as db:
        db.execute("update control set startup_state='ready' where id=1")
    # Simulate a separately execution-attested terminal outcome: this public
    # launch_record path is NOT called for version-only status observations.
    queue.launch_record(run_id,ref,failed=True,provider_version=7)
    with queue.connect(write=False) as db:
        assert db.execute('select startup_state from control where id=1').fetchone()[0]=='ready'
    now[0]+=61
    assert not any(x['status']=='starting' for x in queue.maintenance())
    assert len(queue.maintenance())==1


def test_run_identity_read_does_not_execute_notebook_source():
    module=controller()
    assert module.source_run_id("RUN_CONFIG = {'run_id':'exact','token':'private'}\nraise RuntimeError('not executed')")=='exact'
    assert module.source_run_id("RUN_CONFIG = __import__('os').environ") is None


def test_status_uses_native_frozen_version_not_old_cli_latest():
    from types import SimpleNamespace
    import pytest
    module=controller()
    calls=[]
    class Request:
        version_label=None
    class Client:
        def __enter__(self):
            self.kernels=SimpleNamespace(kernels_api_client=self)
            return self
        def __exit__(self,*args):pass
        def get_kernel_session_status(self,request):
            calls.append((request.user_name,request.kernel_slug,request.version_label))
            return {'status':'COMPLETE'}
    class Api:
        def build_kaggle_client(self):return Client()
        def kernels_status(self,*args):raise AssertionError('latest-by-slug is not exact')
    assert module.version_status(Api(),'owner/stable-slug',85,request_factory=Request)=={'status':'COMPLETE'}
    assert calls==[('owner','stable-slug','v85')]
    for bad in (None,True,0,'85'):
        with pytest.raises(ValueError):
            module.version_status(Api(),'owner/stable-slug',bad,request_factory=Request)
    with pytest.raises(RuntimeError,match='unsupported'):
        module.version_status(Api(),'owner/stable-slug',85,request_factory=lambda:object())


def test_unknown_launch_source_reconciliation_is_bounded_without_changing_original_state(monkeypatch,tmp_path):
    import pytest
    from regional_knowledge.bge_queue import BgeQueue
    module=controller();queue=BgeQueue(tmp_path/'queue.sqlite')
    with queue.connect() as db:run_id=queue._ensure(db,queue.clock(),useful=False)
    ref='fixture-owner/stable-slug';queue.launch_claim(run_id,provider_ref=ref)
    run=next(r for r in queue.maintenance() if r['id']==run_id)
    calls=[];probed={}
    def observation(api,requested):
        calls.append(requested);return {'run_id':'another-run','version':1}
    monkeypatch.setattr(module,'notebook_snapshot',observation)
    assert module.reconcile_launch_due(None,queue,run,ref,probed,now=100) is False
    for now in (100,105,110,129.9):
        assert module.reconcile_launch_due(None,queue,run,ref,probed,now=now) is None
    assert calls==[ref]
    def unavailable(api,requested):calls.append(requested);raise OSError('synthetic native source unavailable')
    monkeypatch.setattr(module,'notebook_snapshot',unavailable)
    with pytest.raises(OSError):module.reconcile_launch_due(None,queue,run,ref,probed,now=130)
    assert module.reconcile_launch_due(None,queue,run,ref,probed,now=135) is None
    assert calls==[ref,ref]
    unchanged=next(r for r in queue.maintenance() if r['id']==run_id)
    assert unchanged['launch_state']=='dispatching' and unchanged['provider_version'] is None
    assert queue.launch_claim(run_id,provider_ref=ref) is None
    monkeypatch.setattr(module,'notebook_snapshot',lambda api,ref:{'run_id':run_id,'version':92})
    assert module.reconcile_launch_due(None,queue,run,ref,probed,now=160) is True
    assert next(r for r in queue.maintenance() if r['id']==run_id)['provider_version']==92


def test_restore_launch_refuses_writer_generation_used_by_another_run(tmp_path):
    """Fresh targets launch before the writer moves; reused generations are refused."""
    import pytest
    from regional_knowledge.bge_queue import BgeQueue
    module=controller();q=BgeQueue(tmp_path/'writer-binding.sqlite',clock=lambda:1000.)
    with q.connect() as db:
        db.execute('CREATE TABLE rkb_writer_generations(writer_generation TEXT,database_generation TEXT,run_id TEXT,stream TEXT,revision INTEGER,retired INTEGER)')
        db.execute("INSERT INTO rkb_writer_generations VALUES('writer-old','db','retired-run','s',19,1)")
    # Legitimate launch: rkb_writer_control still names the previous run.
    module.require_writer_binding(q,'successor-run','writer-new')
    module.require_writer_binding(q,'retired-run','writer-old')
    with pytest.raises(ValueError):module.require_writer_binding(q,'successor-run','writer-old')
    report=module.provider_boundary_report(ValueError('x'),'successor-run','launch_preparation','verify_writer_binding')
    assert report['submission_state']=='not_sent' and report['preparation_step']=='verify_writer_binding'



def test_dead_run_recovery_phases_are_not_startup_demand_or_capacity(tmp_path):
    """Run-bound recovery phases of an expired run stay as evidence only."""
    from regional_knowledge.bge_queue import BgeQueue
    q=BgeQueue(tmp_path/'orphans.sqlite',clock=lambda:1000.)
    dead=q.request_startup()['run_id']
    with q.connect() as db:
        for n in range(256):
            db.execute("insert into jobs(id,actor,idempotency,kind,texts,identity,state,created,updated) values(?,?,?,?,?,?,?,?,?)",
                (f'orphan-{n}','maintenance:'+dead,f'recovery:{n}','recovery_phase','[]','{}','pending',900.,900.))
        db.execute("update runs set status='expired' where id=?",(dead,))
        db.execute("update control set current_run=null,successor=null,startup_ref=null,startup_state=null where id=1")
    assert not any(row['id']!=dead and row['status']=='starting' for row in q.maintenance())
    with q.connect(write=False) as db:
        assert db.execute('select count(*) from runs').fetchone()[0]==1
    # Real new work is still admitted despite 256 retained dead-run phases,
    # and it is the only thing that creates a new cold run.
    assert q.enqueue('actor','doc-1',['text'],kind='document')
    with q.connect(write=False) as db:
        assert db.execute("select count(*) from runs where status='starting'").fetchone()[0]==1


def test_saved_kernel_ref_accepts_only_the_same_owner_slug_forms():
    module=controller()
    for value in ('owner/rkb-bge-m3-cpu','/owner/rkb-bge-m3-cpu','/code/owner/rkb-bge-m3-cpu','code/owner/rkb-bge-m3-cpu/'):
        assert module.saved_kernel_ref(value)=='owner/rkb-bge-m3-cpu'
    for value in ('other/rkb-bge-m3-cpu','/code/owner/other','/code/other/owner/rkb-bge-m3-cpu',None,''):
        assert module.saved_kernel_ref(value)!='owner/rkb-bge-m3-cpu'
    assert module.ref_shape('/code/owner/rkb-bge-m3-cpu','owner/rkb-bge-m3-cpu')=='/code/<owner>/<slug>'


def test_allocated_standby_waits_before_wss_model_and_pg(tmp_path,monkeypatch):
    import io
    spec=importlib.util.spec_from_file_location('parked_worker',Path(__file__).parents[1]/'scripts/production/bge_kaggle_worker.py')
    worker=importlib.util.module_from_spec(spec);spec.loader.exec_module(worker)
    worker.RUN_CONFIG={'run_id':'standby','token':'fixture','broker':'https://example.invalid/bge-worker',
        'transport':'wss','wait_for_activation':True}
    outcomes=iter([False,False,True]);calls=[]
    def observe(request,timeout):
        assert request.full_url.endswith('/activation') and timeout==30
        calls.append('observe')
        return io.StringIO(json.dumps({'activate':next(outcomes)}))
    monkeypatch.setattr(worker.urllib.request,'urlopen',observe)
    monkeypatch.setattr(worker.time,'sleep',lambda seconds:calls.append(('park',seconds)))
    monkeypatch.setattr(worker,'Path',lambda _:tmp_path/'summary.json')
    monkeypatch.setattr(worker,'run_wss_worker',lambda *a,**kw:calls.append('wss'),raising=False)
    worker.main()
    assert calls==['observe',('park',30),'observe',('park',30),'observe','wss']


def test_standby_retries_transient_broker_failures_until_activation(monkeypatch,capsys,tmp_path):
    import io
    spec=importlib.util.spec_from_file_location('offline_parked_worker',Path(__file__).parents[1]/'scripts/production/bge_kaggle_worker.py')
    worker=importlib.util.module_from_spec(spec);spec.loader.exec_module(worker)
    worker.RUN_CONFIG={'run_id':'offline-standby','token':'fixture','broker':'https://example.invalid/bge-worker',
        'transport':'wss','wait_for_activation':True}
    now=[0.];sleeps=[];attempts=[]
    outcomes=[
        worker.urllib.error.URLError('synthetic broker outage'),
        worker.urllib.error.HTTPError('https://example.invalid',502,'bad gateway',{},io.BytesIO(b'gateway')),
        worker.urllib.error.HTTPError('https://example.invalid',503,'service unavailable',{},io.BytesIO(b'unavailable')),
        {'activate':False,'reason':'predecessor_serving'},
        {'activate':False,'reason':'predecessor_serving'},
        {'activate':True},
    ]
    monkeypatch.setattr(worker.time,'monotonic',lambda:now[0])
    def sleep(seconds):
        sleeps.append(seconds);now[0]+=seconds
    monkeypatch.setattr(worker.time,'sleep',sleep)
    def observe(request,timeout):
        attempts.append(timeout)
        outcome=outcomes[len(attempts)-1]
        if isinstance(outcome,BaseException):raise outcome
        return io.StringIO(json.dumps(outcome))
    monkeypatch.setattr(worker.urllib.request,'urlopen',observe)
    monkeypatch.setattr(worker,'Path',lambda _:tmp_path/'summary.json')
    monkeypatch.setattr(worker,'run_wss_worker',lambda *a,**kw:None,raising=False)
    worker.main()
    assert attempts==[30]*6
    assert sleeps==[30]*5
    output=capsys.readouterr().out
    events=[json.loads(line) for line in output.splitlines()]
    assert [event['event'] for event in events].count('bge_standby_observation_failed')==3
    pending=[event for event in events if event['event']=='bge_standby_pending']
    assert len(pending)==2 and all(event['reason']=='predecessor_serving' for event in pending)
    activated=next(event for event in events if event['event']=='bge_standby_activated')
    assert activated['attempt']==6 and activated['waited_seconds']==150
    assert 'bge_standby_timeout' not in output


@pytest.mark.parametrize('current_started',[False,True])
def test_first_allocated_parked_worker_serves_without_waiting_for_queued_current(tmp_path,current_started):
    from regional_knowledge.bge_queue import BgeQueue
    q=BgeQueue(tmp_path/'allocated-first.sqlite',clock=lambda:1000.)
    current=q.request_startup()['run_id'];ref='owner/rkb-bge-m3-cpu'
    current_token=q.launch_claim(current,provider_ref=ref)
    q.launch_record(current,ref,provider_version=7)
    successor=q.reserve_successor()
    token=q.launch_claim(successor,provider_ref=ref)
    q.launch_record(successor,ref,provider_version=8)
    if current_started:assert q.activation_status(current,current_token)=={'activate':True}
    assert q.activation_status(successor,token)['activate'] is (not current_started)
    winner,parked=(current,successor) if current_started else (successor,current)
    with q.connect(write=False) as db:
        assert tuple(db.execute('select current_run,successor from control').fetchone())==(winner,parked)
        assert db.execute('select count(*) from runs').fetchone()[0]==2
    current_status=q.activation_status(current,current_token)
    assert current_status['activate'] is current_started
    if not current_started:
        assert current_status['reason']=='predecessor_cold_start_pending'
    assert q.activation_status(successor,token)['activate'] is (not current_started)


@pytest.mark.parametrize('attached',[False,True])
def test_parked_worker_preserves_current_attachment_and_unresolved_previous_writer(tmp_path,attached):
    from regional_knowledge.bge_queue import BgeQueue
    q=BgeQueue(tmp_path/'allocated-fences.sqlite',clock=lambda:1000.)
    current=q.request_startup()['run_id'];ref='owner/rkb-bge-m3-cpu'
    current_token=q.launch_claim(current,provider_ref=ref)
    q.launch_record(current,ref,provider_version=7)
    successor=q.reserve_successor()
    token=q.launch_claim(successor,provider_ref=ref)
    q.launch_record(successor,ref,provider_version=8)
    with q.connect() as db:
        if attached:
            db.execute('update runs set connection_generation=1,channel_active=1 where id=?',(current,))
        else:
            old=q._new_run(db,1000.)
            db.execute("update runs set ready_at=900,status='expired',compute_only=0 where id=?",(old,))
    assert q.activation_status(successor,token)['activate'] is False
    with q.connect(write=False) as db:
        assert tuple(db.execute('select current_run,successor from control').fetchone())==(current,successor)


def test_activation_broker_returns_retryable_503_for_unexpected_queue_failure(caplog):
    import asyncio
    import sqlite3
    from starlette.requests import Request
    from regional_knowledge.bge_broker import register_routes
    from regional_knowledge.bge_contract import SPACE

    routes={}
    class App:
        def custom_route(self,path,methods):
            assert methods==['POST']
            return lambda handler:routes.setdefault(path,handler)
    class Queue:
        def activation_status(self,run_id,token):
            assert (run_id,token)==('fixture-run','fixture-token')
            error=sqlite3.OperationalError('PRIVATE sqlite path')
            error.sqlite_errorcode=sqlite3.SQLITE_IOERR
            error.sqlite_errorname='SQLITE_IOERR'
            raise error

    register_routes(App(),Queue())
    body=json.dumps({'space':SPACE,'run_id':'fixture-run'}).encode()
    scope={'type':'http','http_version':'1.1','method':'POST','scheme':'https',
        'path':'/bge-worker/activation','raw_path':b'/bge-worker/activation',
        'query_string':b'','headers':[(b'authorization',b'Bearer fixture-token'),
            (b'content-length',str(len(body)).encode())],
        'server':('fixture.invalid',443),'client':('127.0.0.1',12345)}
    async def receive():
        return {'type':'http.request','body':body,'more_body':False}
    response=asyncio.run(routes['/bge-worker/activation'](Request(scope,receive)))
    assert response.status_code==503
    assert json.loads(response.body)=={'error':'activation_unavailable'}
    messages=' '.join(record.message for record in caplog.records)
    assert 'bge_broker_activation_failed' in messages
    assert 'OperationalError' in messages
    assert 'sqlite_errorcode=10' in messages
    assert 'sqlite_errorname=SQLITE_IOERR' in messages
    assert 'PRIVATE sqlite path' not in messages
