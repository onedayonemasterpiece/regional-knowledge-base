"""Bounded compute fixture, not a model benchmark or corpus import."""
import asyncio
import pytest
from regional_knowledge.kaggle_parallel_encode import encode_missing

VECTOR = [1., *([0.] * 1023)]

@pytest.mark.asyncio
async def test_two_encoders_overlap_and_keep_exact_input_result_binding():
    entered = set()
    both = asyncio.Event()
    calls = []
    async def encode(slot, text):
        entered.add(slot)
        if len(entered) == 2:
            both.set()
        await asyncio.wait_for(both.wait(), .5)
        calls.append((slot, text))
        return VECTOR
    encoders = [lambda text: encode('master', text), lambda text: encode('helper', text)]
    inputs = [('first', 'Fictional first input'), ('second', 'Fictional second input'),
              ('third', 'Fictional third input')]
    results = await encode_missing(inputs, encoders)
    assert list(results) == ['first', 'second', 'third']
    assert results == {key: VECTOR for key, _ in inputs}
    assert sorted(text for _, text in calls) == sorted(text for _, text in inputs)
    assert entered == {'master', 'helper'}

@pytest.mark.asyncio
async def test_failure_drains_other_compute_before_returning():
    entered = asyncio.Event()
    drained = asyncio.Event()
    async def fail(text):
        await entered.wait()
        raise ValueError('fixture invalid input')
    async def pending(text):
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            drained.set()
    with pytest.raises(ExceptionGroup):
        await encode_missing([('a', 'A'), ('b', 'B')], [fail, pending])
    assert drained.is_set()

@pytest.mark.asyncio
async def test_three_encoders_are_supported_without_three_writer_paths():
    reached = set()
    ready = asyncio.Event()
    async def encode(slot, text):
        reached.add(slot)
        if len(reached) == 3:
            ready.set()
        await asyncio.wait_for(ready.wait(), .5)
        return VECTOR
    result = await encode_missing([(str(i), str(i)) for i in range(9)],
        [lambda text, slot=slot: encode(slot, text) for slot in range(3)])
    assert list(result) == [str(i) for i in range(9)]
    assert reached == {0, 1, 2}

@pytest.mark.asyncio
async def test_real_transport_retains_helper_request_across_reconnect(monkeypatch):
    from test_bge_wss_worker import module, CONFIG
    from test_bge_shared_worker import Peer
    from test_kaggle_bootstrap import candidate
    from regional_knowledge.kaggle_bootstrap import PreparedRuntime
    from regional_knowledge.kaggle_source_vector_channel import REMOTE_ENCODERS
    transport = module('bge_wss_transport')
    monkeypatch.setattr(transport.random, 'uniform', lambda *_: .001)
    peer = Peer(); stop = asyncio.Event(); calls = []
    async def read(*args):raise AssertionError('fixture has no reads')
    async def source(job):
        calls.append(job['id'])
        result = await encode_missing([('a', 'Fictional first'), ('b', 'Fictional second')],
            (worker._forward, *REMOTE_ENCODERS.get()))
        assert result == {'a': VECTOR, 'b': VECTOR}
        return {'native': 'fixture source result'}
    async def prepare(encoder, **identity):return PreparedRuntime(read, candidate(), source)
    import time
    def encode(text):
        time.sleep(.05)
        return VECTOR
    worker = transport.BgeWssTransport(dict(CONFIG, shared_reads=True), lambda: encode, lambda: {},
        prepare_runtime=prepare, connector=peer.connect, stop=stop,
        heartbeat_seconds=.01, maximum_seconds=3)
    task = asyncio.create_task(worker.run())
    try:
        await peer.wait('READY')
        await peer.put(dict(type='DISPATCH', id='source-job', claim='source-claim', kind='source_command',
            run_id=CONFIG['run_id'], launch_nonce=CONFIG['launch_nonce'], runtime_incarnation=worker.incarnation,
            command_sha256='a'*64, command_b64='synthetic', accepted={}, handler_sha256='b'*64,
            database_generation='db', writer_generation='writer', compute_claim='actual-slot',
            dispatch_generation=1, compute_slots=1))
        first = await peer.wait('SOURCE_VECTOR_REQUEST')
        await peer.disconnect()
        repeated = await peer.wait('SOURCE_VECTOR_REQUEST', generation=2)
        assert {k:v for k,v in first.items() if k!='connection_generation'} == {
            k:v for k,v in repeated.items() if k!='connection_generation'}
        await peer.put(dict(type='SOURCE_VECTOR_RESULT', request_id=first['request_id'], vector=VECTOR), generation=2)
        await peer.wait('SOURCE_COMMAND_RESULT', generation=2)
        await peer.put(dict(type='RESULT_ACK', job_id='source-job', claim='source-claim',
            status='accepted'), generation=2)
        await asyncio.sleep(.02)
        assert calls == ['source-job']
    finally:
        stop.set();await asyncio.wait_for(task, 3)
