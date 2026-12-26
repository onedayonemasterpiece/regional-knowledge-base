"""Accepted parent, real helper queue and existing journal; no corpus/provider."""
import asyncio
import pytest

from test_kaggle_source_commands import accepted, dispatch, state, auth, people
from test_bge_compute_slot import attach
from regional_knowledge.kaggle_source_vectors import SourceVectorCompute
from regional_knowledge.bge_contract import SPACE


@pytest.mark.asyncio
async def test_lost_parent_reply_reuses_completed_compute_from_existing_journal(accepted):
    e = accepted
    _, _, parent = await dispatch(e)
    helper = e.s.q.reserve_compute('fixture/compute')
    token, generation = attach(e.s.q, helper, 2)
    compute = SourceVectorCompute(e.bridge)
    frame = dict(parent, job_id=parent['id'], text='Fictional exact final BGE input')
    args = dict(run_id=e.s.run, token=e.s.token, generation=e.s.generation)
    task = asyncio.create_task(compute.compute(frame, **args))
    try:
        async with asyncio.timeout(2):
            while (child := e.s.q.claim(helper, token, connection_generation=generation)) is None:
                await asyncio.sleep(.01)
        vector = [1., *([0.] * 1023)]
        e.s.q.complete(helper, token, child['id'], child['claim'], SPACE, [vector], {},
            connection_generation=generation)
        assert await task == vector
        # Simulate expiry of the transient queue result, not the retained journal.
        with e.s.q.connect() as db:
            db.execute('DELETE FROM jobs WHERE id=?', (child['id'],))
        assert await compute.compute(frame, **args) == vector
        assert e.s.q.claim(helper, token, connection_generation=generation) is None
        with e.s.q.connect(write=False) as db:
            assert db.execute('SELECT current_run FROM control').fetchone()[0] == e.s.run
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_other_claim_cannot_enqueue_compute(accepted):
    e = accepted
    _, _, parent = await dispatch(e)
    frame = dict(parent, job_id=parent['id'], claim='wrong', text='Fictional input')
    with pytest.raises(PermissionError, match='parent assignment'):
        await SourceVectorCompute(e.bridge).compute(frame,
            run_id=e.s.run, token=e.s.token, generation=e.s.generation)
    with e.s.q.connect(write=False) as db:
        assert not db.execute("SELECT 1 FROM jobs WHERE json_extract(identity,'$.source_vector') IS NOT NULL").fetchone()


@pytest.mark.asyncio
async def test_master_admission_does_not_take_its_helper_child(accepted):
    e = accepted
    child = e.s.q.enqueue(e.command.person_id, 'helper-only', ['Fictional vector'],
        kind='document', identity={'source_vector': {'sequence': e.command.sequence}})
    _, _, rows, _ = e.s.q._admission_snapshot(e.s.run, e.s.token, e.s.generation,
        document_actors=(e.command.person_id,))
    assert child not in {row['id'] for row in rows}


@pytest.mark.asyncio
async def test_restore_apply_waits_for_recovery_owner_after_api_restart(accepted):
    import base64
    from test_kaggle_recovery_phases import database, work_for
    from regional_knowledge.kaggle_recovery_dispatch import RecoveryPhaseDispatch
    from regional_knowledge.source_stage import canonical, digest
    e = accepted
    text = 'Fictional final input retained across an API-only restart'
    binding = dict(command_sha256=digest(e.command.encode()),
        sequence=e.command.sequence, input_sha256=digest(text.encode()), space=SPACE)
    key = e.journal.prefix + '/source-vectors/' + f'{e.command.sequence:020d}/' + digest(canonical(binding))
    vector = [1., *([0.] * 1023)]
    await e.journal.store.put_if_absent(key, canonical({**binding, 'vector': vector}))
    recovery = RecoveryPhaseDispatch(e.s.q, database=database(),
        identity=(e.s.run,e.s.nonce,'incarnation-a'), binding_current=lambda b:b is e.s)
    task = owner_task = None
    try:
        task, _, parent = await work_for(e.s, recovery, phase='apply',
            args={'command_b64':base64.b64encode(e.command.encode()).decode()})
        frame = dict(parent, job_id=parent['id'], text=text)
        assert parent['compute_slots'] == 1

        # The replacement MCP process has not composed its local recovery
        # owner yet. A reconnecting worker can ask for this retained vector
        # before the next maintenance tick; the request must survive that gap.
        e.s.q._recovery_phases = None

        async def restore_owner():
            await asyncio.sleep(0.05)
            e.s.q._recovery_phases = recovery

        owner_task = asyncio.create_task(restore_owner())
        assert await asyncio.wait_for(SourceVectorCompute(e.bridge).compute(frame,
            run_id=e.s.run, token=e.s.token, generation=e.s.generation), timeout=2) == vector
        await owner_task
        with e.s.q.connect(write=False) as db:
            assert not db.execute("select 1 from jobs where json_extract(identity,'$.source_vector') is not null").fetchone()
    finally:
        if owner_task is not None:
            owner_task.cancel()
            await asyncio.gather(owner_task, return_exceptions=True)
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        e.s.q._recovery_phases = recovery
        await recovery.aclose()


@pytest.mark.asyncio
async def test_restore_apply_reuses_vector_without_a_running_helper(accepted):
    import base64
    from test_kaggle_recovery_phases import database, work_for
    from regional_knowledge.kaggle_recovery_dispatch import RecoveryPhaseDispatch
    from regional_knowledge.source_stage import canonical, digest
    e = accepted
    text = 'Fictional final input already computed before rotation'
    binding = dict(command_sha256=digest(e.command.encode()),
        sequence=e.command.sequence, input_sha256=digest(text.encode()), space=SPACE)
    key = e.journal.prefix + '/source-vectors/' + f'{e.command.sequence:020d}/' + digest(canonical(binding))
    vector = [1., *([0.] * 1023)]
    await e.journal.store.put_if_absent(key, canonical({**binding, 'vector': vector}))
    recovery = RecoveryPhaseDispatch(e.s.q, database=database(),
        identity=(e.s.run,e.s.nonce,'incarnation-a'), binding_current=lambda b:b is e.s)
    task = None
    try:
        task, _, parent = await work_for(e.s, recovery, phase='apply',
            args={'command_b64':base64.b64encode(e.command.encode()).decode()})
        frame = dict(parent, job_id=parent['id'], text=text)
        assert parent['compute_slots'] == 1
        assert await SourceVectorCompute(e.bridge).compute(frame,
            run_id=e.s.run, token=e.s.token, generation=e.s.generation) == vector
        with e.s.q.connect(write=False) as db:
            assert not db.execute("select 1 from jobs where json_extract(identity,'$.source_vector') is not null").fetchone()
    finally:
        if task is not None:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
        await recovery.aclose()


from test_bge_shared_channel import peer


@pytest.mark.parametrize("cache_failure", [False, True])
def test_real_master_socket_accepts_helper_vector_and_commits_parent_once(peer, cache_failure):
    import base64
    import time
    from test_bge_shared_channel import connect, ready, receive_expected, send, release
    from test_kaggle_source_commands import (journal_fixture, source_import_handler, VERSIONS,
        ControlSpool, HandlerRegistry, resolved, AcceptedSourceDispatch, native_receipt, receipt_wire)
    p = peer
    with p.q.connect() as db:db.execute('delete from jobs where id=?', (p.document,))
    retained = {}
    async def configure():
        _, journal = journal_fixture()
        if cache_failure:
            from regional_knowledge.recovery_journal import StoreUnavailable
            original_put = journal.store.put_if_absent
            async def put(key, data):
                if "/source-vectors/" in key:raise StoreUnavailable("synthetic compute cache unavailable")
                return await original_put(key, data)
            journal.store.put_if_absent = put
        handler = source_import_handler(revisions=VERSIONS, check_sha256='a'*64, apply_sha256='b'*64)
        spool = ControlSpool(p.q,p.auth.p.registry,journal,HandlerRegistry([handler]))
        command = resolved(person_id=p.auth.p.owner.subject)
        await spool.stage_source_import(p.auth.p.admin,command,database_generation='synthetic-db')
        await spool.seal(p.auth.p.admin,command.operation_key,predecessor=None,writer_generation='writer-1')
        bridge = AcceptedSourceDispatch(spool,binding_current=lambda **v:v['database_generation']=='synthetic-db')
        job = await bridge.enqueue(p.auth.p.admin,command.operation_key,writer_generation='writer-1')
        retained.update(spool=spool,bridge=bridge,job=job,command=command,handler=handler)
    p.client.portal.call(configure)
    helper = p.q.reserve_compute('fixture/compute')
    helper_token, helper_generation = attach(p.q,helper,2)
    try:
        with connect(p) as socket:
            socket.send_json(dict(type='ATTACH',protocol_version=2,run_id=p.run,
                launch_nonce=p.nonce,runtime_incarnation='synthetic-incarnation',source_vector_compute=True))
            generation = socket.receive_json()['connection_generation']
            ready(socket,generation)
            parent = receive_expected(socket,'DISPATCH')
            assert parent['compute_slots'] == 1
            send(socket,generation,'SOURCE_VECTOR_REQUEST',request_id='vector-fixture',job_id=parent['id'],
                text='Fictional exact BGE input',**{k:parent[k] for k in
                    ('claim','run_id','launch_nonce','runtime_incarnation')})
            deadline = time.monotonic()+3
            while (child := p.q.claim(helper,helper_token,connection_generation=helper_generation)) is None:
                assert time.monotonic()<deadline
                time.sleep(.01)
            vector = [1., *([0.] * 1023)]
            p.q.complete(helper,helper_token,child['id'],child['claim'],SPACE,[vector],{},
                connection_generation=helper_generation)
            response = receive_expected(socket,'SOURCE_VECTOR_RESULT')
            assert response['vector'] == (None if cache_failure else vector)
            assert response['request_id']=='vector-fixture'
            release(socket,generation,parent)
            send(socket,generation,'SOURCE_COMMAND_RESULT',job_id=parent['id'],claim=parent['claim'],
                receipt=receipt_wire(native_receipt(retained['command'],retained['handler'])),
                **{k:parent[k] for k in ('run_id','launch_nonce','runtime_incarnation','compute_claim','dispatch_generation')})
            assert receive_expected(socket,'RESULT_ACK')['status']=='apply_received'
            assert receive_expected(socket,'RESULT_ACK')['status']=='accepted'
            assert p.q.result(p.auth.p.owner.subject,retained['job'])['result']['remote_outcome_durable']
    finally:
        p.client.portal.call(retained['bridge'].aclose)
        retained['spool'].close()



@pytest.mark.asyncio
async def test_non_apply_recovery_parent_falls_back_to_local_vector(accepted, caplog):
    from test_kaggle_recovery_phases import database, work_for
    from regional_knowledge.kaggle_recovery_dispatch import RecoveryPhaseDispatch

    e = accepted
    recovery = RecoveryPhaseDispatch(e.s.q, database=database(),
        identity=(e.s.run,e.s.nonce,'incarnation-a'), binding_current=lambda b:b is e.s)
    task = None
    try:
        task, _, parent = await work_for(e.s, recovery, phase='finish',
            args={'reference':'finish-only-fixture'})
        assert parent['phase'] == 'finish'
        frame = dict(parent, job_id=parent['id'], request_id='stale-helper-request',
            text='Fictional exact BGE input that will be encoded locally')
        caplog.set_level('WARNING', logger='regional_knowledge.kaggle_source_vectors')
        assert await SourceVectorCompute(e.bridge).compute(frame,
            run_id=e.s.run, token=e.s.token, generation=e.s.generation) is None
        assert 'source_vector_fallback' in caplog.text
        assert 'parent_phase=finish' in caplog.text
        with e.s.q.connect(write=False) as db:
            assert not db.execute("SELECT 1 FROM jobs WHERE json_extract(identity,'$.source_vector') IS NOT NULL").fetchone()
    finally:
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await recovery.aclose()
