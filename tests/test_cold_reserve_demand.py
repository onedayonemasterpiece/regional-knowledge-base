"""Cold allocation must overlap the standby queue and preserve useful compute."""
from regional_knowledge.bge_queue import BgeQueue, IDLE_SECONDS, MAX_LIFETIME
from test_bge_compute_slot import attach

def test_parked_allocation_outlives_queued_age_but_keeps_runtime_limit(tmp_path):
    from regional_knowledge.bge_queue import BgeQueue, MAX_LIFETIME, runtime_started
    now = [1000.]
    q = BgeQueue(tmp_path/'parked-clock.sqlite', clock=lambda:now[0])
    master = q.request_startup()['run_id']
    token = q.launch_claim(master, provider_ref='owner/worker')
    q.launch_record(master, 'owner/worker', provider_version=1)
    q.heartbeat(master, token, ready=True)
    parked = q.reserve_successor()
    token = q.launch_claim(parked, provider_ref='owner/worker')
    q.launch_record(parked, 'owner/worker', provider_version=2)
    now[0] += 6*3600
    status=q.activation_status(parked, token)
    assert status == {'activate':False,'reason':'predecessor_serving'}
    allocated = now[0]
    now[0] = 1000.+MAX_LIFETIME+1
    q.maintenance()
    with q.connect(write=False) as db:
        run = db.execute('SELECT * FROM runs WHERE id=?', (parked,)).fetchone()
        assert run['status'] == 'starting'
        assert runtime_started(run) == allocated
        assert q._run_expired(run, allocated+MAX_LIFETIME)
    status=q.activation_status(parked, token)
    assert status == {'activate':False,'reason':'predecessor_terminal_receipt_pending'}


def test_queued_master_reserves_one_parked_successor(tmp_path):
    now = [1000.]
    q = BgeQueue(tmp_path/'queue.sqlite', clock=lambda: now[0])
    master = q.request_startup()['run_id']
    q.maintenance(preallocate=True)
    with q.connect(write=False) as db:
        assert db.execute('select successor from control').fetchone()[0] is None
    q.launch_claim(master, provider_ref='fixture/writer')
    q.launch_record(master, 'fixture/writer', provider_version=1)
    for _ in range(3):
        q.maintenance(preallocate=True)
    with q.connect(write=False) as db:
        current, successor = db.execute('select current_run,successor from control').fetchone()
        assert current == master and successor and successor != master
        assert db.execute('select count(*) from runs').fetchone()[0] == 2
    token = q.launch_claim(successor, provider_ref='fixture/writer')
    q.launch_record(successor, 'fixture/writer', provider_version=2)
    assert token and q.activation_status(successor, token) == {'activate': True}
    assert q.reserve_successor() == master
    with q.connect(write=False) as db:
        assert db.execute('select current_run from control').fetchone()[0] == successor
        previous = dict(db.execute('select * from runs where id=?', (master,)).fetchone())
    from regional_knowledge.kaggle_provider_terminal import _NativeTerminalProof, _SNAPSHOT, _OBSERVED
    now[0] += 1
    proof = _NativeTerminalProof({k:previous[k] for k in _SNAPSHOT}, now[0], now[0], 'ERROR', _seal=_OBSERVED)
    assert q.retire_provider_reservation(proof)
    q.maintenance()
    assert q.activation_status(successor, token) == {'activate': True}
    with q.connect(write=False) as db:
        assert tuple(db.execute('select current_run,successor from control').fetchone()) == (successor,None)


def test_helper_waits_for_durable_master_demand_then_drains_without_demand(tmp_path):
    now = [1000.]
    q = BgeQueue(tmp_path/'queue.sqlite', clock=lambda: now[0])
    master = q.request_startup()['run_id']
    q.launch_claim(master, provider_ref='fixture/writer')
    q.launch_record(master, 'fixture/writer', provider_version=1)
    helper = q.reserve_compute('fixture/compute')
    token, generation = attach(q, helper, 2)
    for _ in range(32):
        now[0] += 60
        q.heartbeat(helper, token, ready=True, connection_generation=generation)
        q.maintenance()
    assert q.channel_status(helper, token, generation)['active']
    assert not q.stop_eligible(helper, token, generation)
    with q.connect() as db:
        row = db.execute('select * from runs where id=?', (helper,)).fetchone()
        assert q._run_expired(row, row['ready_at']+MAX_LIFETIME)
        db.execute("update runs set status='expired' where id=?", (master,))
        db.execute('update control set current_run=null,startup_state=null')
    now[0] += IDLE_SECONDS+1
    q.maintenance()
    with q.connect(write=False) as db:
        assert db.execute('select status from runs where id=?', (helper,)).fetchone()[0] in ('draining','expired')
