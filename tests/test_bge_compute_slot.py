"""Real queue transactions: helpers never acquire the PG writer slot."""
import pytest
from regional_knowledge.bge_queue import BgeQueue
from regional_knowledge.bge_contract import SPACE


def attach(queue, run, version):
    token = queue.launch_claim(run, provider_ref='fixture/writer' if version == 1 else None)
    assert token
    nonce = queue.prepare_channel(run)
    queue.launch_record(run, 'fixture/writer' if version == 1 else 'fixture/compute', provider_version=version)
    attachment = queue.attach_channel(run, token, nonce, 'incarnation-' + run)
    generation = attachment['connection_generation']
    queue.heartbeat(run, token, ready=True, connection_generation=generation)
    return token, generation


def test_compute_slot_does_not_replace_writer_or_take_regular_document(tmp_path):
    queue = BgeQueue(tmp_path / 'queue.sqlite')
    original = queue.enqueue('owner', 'original', ['Fictional original'], kind='document')
    with queue.connect(write=False) as db:
        master = db.execute('select current_run from control').fetchone()[0]
    attach(queue, master, 1)
    successor = queue.reserve_successor()
    helper = queue.reserve_compute('fixture/compute')
    assert queue.reserve_compute('fixture/compute') == helper
    token, generation = attach(queue, helper, 2)
    with queue.connect(write=False) as db:
        assert tuple(db.execute('select current_run,successor from control').fetchone()) == (master, successor)
    assert queue.claim(helper, token, connection_generation=generation) is None
    assert not queue.stop_eligible(helper, token, generation)
    child = queue.enqueue('owner', 'vector', ['Fictional vector input'], kind='document',
        identity={'source_vector': {'operation_key': 'fixture-parent'}})
    claimed = queue.claim(helper, token, connection_generation=generation)
    assert claimed['id'] == child and claimed['id'] != original
    assert queue.resume_channel_claim(helper, token, generation) == claimed
    vector = [1., *([0.] * 1023)]
    assert queue.complete(helper, token, child, claimed['claim'], SPACE, [vector], {},
        connection_generation=generation) == 'accepted'
    assert queue.complete(helper, token, child, claimed['claim'], SPACE, [vector], {},
        connection_generation=generation) == 'duplicate'
    assert queue.reserve_compute('fixture/compute') == helper
    assert {master, successor, helper} <= queue.provider_owned_run_ids()
    with pytest.raises(ValueError, match='writer notebook'):
        queue.reserve_compute('fixture/writer')


def test_compute_slot_retries_only_after_known_pre_submission_rejection(tmp_path):
    queue=BgeQueue(tmp_path/'compute-retry.sqlite')
    first=queue.reserve_compute('fixture/compute')
    assert queue.launch_claim(first)
    queue.launch_record(first,'fixture/compute',failed=True)
    second=queue.reserve_compute('fixture/compute')
    assert second!=first
    with queue.connect(write=False) as db:
        rows=db.execute("SELECT id,launch_state,provider_version,compute_only FROM runs WHERE provider_ref='fixture/compute' ORDER BY rowid").fetchall()
    assert [tuple(row) for row in rows]==[
        (first,'failed',None,1),(second,'pending',None,1)]
    # An ambiguous submission, or a dispatched session with no terminal
    # receipt, must keep reusing its exact existing run rather than retrying.
    token=queue.launch_claim(second)
    assert token
    with queue.connect() as db:
        db.execute("UPDATE runs SET launch_state='dispatching' WHERE id=?",(second,))
    assert queue.reserve_compute('fixture/compute')==second


def test_compute_notebook_has_model_but_no_database_or_writer_expectation(tmp_path):
    import ast
    from test_kaggle_target_runtime import generate
    from test_kaggle_generated_restore import target
    queue = BgeQueue(tmp_path / 'queue.sqlite')
    run = queue.reserve_compute('fixture/compute')
    source = generate(queue, run, target())
    compile(source, 'compute-notebook', 'exec')
    config = next(ast.literal_eval(node.value) for node in ast.parse(source).body
        if isinstance(node, ast.Assign) and any(isinstance(name, ast.Name) and name.id == 'RUN_CONFIG'
            for name in node.targets))
    assert config['compute_only'] is True and config['shared_reads'] is False
    assert 'target_runtime' not in config and 'wait_for_activation' not in config
    assert config['prepared_model']['entries']
    with queue.connect(write=False) as db:
        assert queue._runtime_row(db, run) is None
        assert tuple(db.execute('select current_run,successor from control').fetchone()) == (None, None)


def test_real_helper_socket_completes_vector_without_writer_checkpoint(tmp_path):
    from starlette.applications import Starlette
    from starlette.testclient import TestClient
    from regional_knowledge.bge_channel import channel_route
    from regional_knowledge.bge_contract import REVISION
    queue = BgeQueue(tmp_path / 'queue.sqlite')
    helper = queue.reserve_compute('fixture/compute')
    token = queue.launch_claim(helper)
    nonce = queue.prepare_channel(helper)
    queue.launch_record(helper, 'fixture/compute', provider_version=2)
    child = queue.enqueue('owner', 'vector', ['Fictional vector input'], kind='document',
        identity={'source_vector': {'operation_key': 'fixture-parent'}})
    async def forbidden_checkpoint(*args):
        raise AssertionError('compute helper cannot capture writer PG')
    app = Starlette(routes=[channel_route(queue, before_stop=forbidden_checkpoint)])
    with TestClient(app) as client:
        with client.websocket_connect('/bge-worker/channel', headers={'Authorization': 'Bearer ' + token}) as ws:
            ws.send_json(dict(type='ATTACH', protocol_version=2, run_id=helper,
                launch_nonce=nonce, runtime_incarnation='compute-incarnation'))
            welcome = ws.receive_json()
            generation = welcome['connection_generation']
            ws.send_json(dict(type='READY', protocol_version=2, connection_generation=generation,
                space=SPACE, model_revision=REVISION))
            assert ws.receive_json()['type'] == 'READY_ACK'
            dispatched = ws.receive_json()
            assert dispatched['type'] == 'DISPATCH' and dispatched['id'] == child
            ws.send_json(dict(type='RESULT', protocol_version=2, connection_generation=generation,
                job_id=child, claim=dispatched['claim'], space=SPACE,
                vectors=[[1., *([0.] * 1023)]], timings={}))
            assert ws.receive_json()['status'] == 'accepted'
    assert queue.result('owner', child)['state'] == 'done'
