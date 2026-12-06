"""A helper's real queue claim survives retirement of the master runtime."""
from test_bge_compute_slot import attach
from regional_knowledge.bge_queue import BgeQueue
from regional_knowledge.bge_contract import SPACE
from regional_knowledge.kaggle_provider_terminal import _NativeTerminalProof, _SNAPSHOT, _OBSERVED


def test_helper_result_survives_master_retirement_and_new_writer(tmp_path):
    clock = [1000.]
    queue = BgeQueue(tmp_path / 'queue.sqlite', clock=lambda: clock[0])
    queue.enqueue('owner', 'original', ['Fictional original'], kind='document')
    with queue.connect(write=False) as db:
        master = db.execute('select current_run from control').fetchone()[0]
    attach(queue, master, 1)
    successor = queue.reserve_successor()
    queue.launch_claim(successor, provider_ref='fixture/writer')
    queue.prepare_channel(successor)
    queue.launch_record(successor, 'fixture/writer', provider_version=3)
    helper = queue.reserve_compute('fixture/compute')
    token, generation = attach(queue, helper, 2)
    child = queue.enqueue('owner', 'retained-vector', ['Fictional vector'], kind='document',
        identity={'source_vector': {'operation_key': 'accepted-packet'}})
    claimed = queue.claim(helper, token, connection_generation=generation)
    with queue.connect(write=False) as db:
        previous = dict(db.execute('select * from runs where id=?', (master,)).fetchone())
    clock[0] += 1
    now = queue.clock()
    proof = _NativeTerminalProof({k: previous[k] for k in _SNAPSHOT}, now, now,
        'ERROR', _seal=_OBSERVED)
    assert queue.retire_provider_reservation(proof)
    clock[0] += 60
    queue.heartbeat(helper, token, ready=True, connection_generation=generation)
    clock[0] += 61
    queue.heartbeat(helper, token, ready=True, connection_generation=generation)
    queue.maintenance()
    assert queue.channel_status(helper, token, generation)['active']
    assert queue.reserve_compute('fixture/compute') == helper
    vector = [1., *([0.] * 1023)]
    assert queue.complete(helper, token, child, claimed['claim'], SPACE, [vector], {},
        connection_generation=generation) == 'accepted'
    with queue.connect(write=False) as db:
        assert db.execute('select current_run from control').fetchone()[0] == successor
    assert queue.result('owner', child)['result']['vectors'] == [vector]
