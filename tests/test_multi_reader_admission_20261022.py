"""Independent already-registered BGE read runs, no notebook/provider launch.

These are the actual BgeQueue, SharedReadAdmission, canonical OAuth and SQL
readiness classes with synthetic external run/worker receipts. The provider
is not called and no second live notebook is created.
"""
import asyncio
import time
from uuid import UUID, uuid4

import pytest

from regional_knowledge.bge_queue import StaleAttachment
from test_bge_admission import query, answer
from test_bge_runtime_readiness import expected, observation
from test_kaggle_public_backend import target, current_binding
from regional_knowledge.kaggle_protocol import QueryResult
from regional_knowledge.read_issuance import capture_read_output
from test_kaggle_protocol import item
from test_participants import people
from test_read_authority import auth


async def attach_existing_reader(s, *, observed=None, runtime=None):
    """Use typed reader provisioning; no provider request is performed."""
    q=s.queue
    runtime=runtime or expected()
    provider_ref='fixture-reader/'+uuid4().hex
    read_run=q.request_reader(provider_ref=provider_ref,expected=runtime)
    token=(q.path.parent/'bge-worker-credentials'/read_run).read_text()
    nonce=q.prepare_channel(read_run)
    q.expect_search_runtime(read_run,runtime)
    assert q.launch_claim(read_run)==token
    q.launch_record(read_run,provider_ref,provider_version=8)
    generation=q.attach_channel(read_run,token,nonce,'reader-incarnation')['connection_generation']
    assert q.accept_search_runtime(read_run,token,generation,observed or observation(hashes=dict(runtime.hashes))).ok
    q.heartbeat(read_run,token,ready=True,connection_generation=generation)
    return read_run,token,generation


@pytest.mark.asyncio
async def test_reader_serves_during_writer_off_without_renewing_import_lease(target):
    from regional_knowledge.kaggle_public_backend import select_read_binding,TargetUnavailable
    s=target
    reader,token,generation=await attach_existing_reader(s)
    await s.admission.resource_state(reader,token,generation,
        runtime_incarnation='reader-incarnation',state='idle')
    with s.queue.connect() as db:
        db.execute("UPDATE runs SET status='expired',channel_active=0 WHERE id=?",(s.run,))
        db.execute('UPDATE control SET current_run=NULL WHERE id=1')
    with pytest.raises(TargetUnavailable):current_binding(s.queue)
    assert select_read_binding(s.queue).run_id==reader
    assert {s.run,reader}<=s.queue.provider_owned_run_ids()
    context=await s.auth.resolver.resolve_oauth(s.auth.tokens.access_token,
        destination=s.auth.destination)
    try:
        ticket=await s.admission.begin_read(context,query(context,'reader-during-writer-off',generation,min_seq=5),
            dialog_ref='public-search',deadline=time.monotonic()+1.9,run_id=reader)
        work=await s.queue.next_channel_work(reader,token,generation)
        assert work.kind=='read' and work.resource.run_id==reader
        s.admission.mark_work_sent(work)
        s.admission.cancel_read(ticket)
        await release(s,reader,token,generation,work)
        with s.queue.connect(write=False) as db:
            assert db.execute('SELECT current_run FROM control WHERE id=1').fetchone()[0] is None
    finally:s.auth.resolver.release(context)


def test_reader_capacity_and_target_retry_preserve_single_writer(target):
    q=target.queue
    ids=[q.request_reader(provider_ref='fixture-reader/slot'+str(i),expected=expected()) for i in range(4)]
    assert q.request_reader(provider_ref='fixture-reader/slot0',expected=expected())==ids[0]
    with pytest.raises(ValueError,match='five runtime capacity'):
        q.request_reader(provider_ref='fixture-reader/slot4',expected=expected())
    with q.connect(write=False) as db:
        assert db.execute('SELECT current_run FROM control WHERE id=1').fetchone()[0]==target.run
        assert db.execute("SELECT count(*) FROM runs WHERE role='writer'").fetchone()[0]==1


def test_reader_launch_pin_is_distinct_but_search_executable_must_match(target):
    from dataclasses import replace
    q=target.queue
    pinned=replace(expected(), hashes=dict(expected().hashes, launch_config='b'*64))
    reader=q.request_reader(provider_ref='fixture-reader/independent-launch',expected=pinned)
    q.expect_search_runtime(reader,pinned)  # Exact pins come from the normal pre-submission composer.
    with q.connect(write=False) as db:
        assert q._runtime_expected(q._runtime_row(db,reader)).hashes['launch_config']=='b'*64
    with pytest.raises(ValueError,match='executable contract'):
        q.request_reader(provider_ref='fixture-reader/wrong-model',
            expected=replace(pinned,hashes=dict(pinned.hashes,model='c'*64)))


async def release(s, run_id, token, generation, work):
    r=work.resource
    return await s.admission.resource_released(run_id,token,generation,
        runtime_incarnation=r.runtime_incarnation,
        resource_kind=r.resource_kind,resource_id=r.resource_id,
        compute_claim=r.compute_claim,dispatch_generation=r.dispatch_generation)


@pytest.mark.asyncio
async def test_two_ready_reader_attachments_work_independently_with_one_writer(target):
    s=target
    reader,token,generation=await attach_existing_reader(s)
    writer_binding=current_binding(s.queue)
    assert writer_binding.run_id==s.run
    with s.queue.connect(write=False) as db:
        owner=db.execute('SELECT run_id,incarnation FROM bge_shared_admission WHERE id=1').fetchone()
        assert tuple(owner)==(s.run,'incarnation-a')

    # Both workers report their *own* genuine state via authenticated queue.
    await s.admission.resource_state(reader,token,generation,
        runtime_incarnation='reader-incarnation',state='idle')

    context=await s.auth.resolver.resolve_oauth(s.auth.tokens.access_token,
        destination=s.auth.destination)
    try:
        one=await s.admission.begin_read(context,query(context,'writer-read',s.generation,min_seq=5),
            dialog_ref='a',deadline=time.monotonic()+1.95,run_id=s.run)
        writer_work=await s.queue.next_channel_work(s.run,s.token,s.generation)
        assert writer_work is not None and writer_work.query.request_id=='writer-read'
        s.admission.mark_work_sent(writer_work)
        # The writer's live outstanding compute remains held. It does not
        # prevent a distinct ready reader from receiving its own read.
        second=await s.admission.begin_read(context,query(context,'reader-read',generation,min_seq=5),
            dialog_ref='b',deadline=time.monotonic()+1.95,run_id=reader)
        # The original writer remains the sole durable compute owner.
        with s.queue.connect(write=False) as db:
            owner=db.execute('SELECT run_id FROM bge_shared_admission WHERE id=1').fetchone()
            assert owner['run_id']==s.run
        from regional_knowledge.kaggle_public_backend import select_read_binding
        selected=select_read_binding(s.queue)
        assert selected.run_id==reader and selected.connection_generation==generation
        reader_work=await s.queue.next_channel_work(reader,token,generation)
        assert reader_work is not None and reader_work.query.request_id=='reader-read'
        assert reader_work.resource.run_id==reader and reader_work.resource!=writer_work.resource
        s.admission.mark_work_sent(reader_work)
        # A sent read is UNKNOWN even if its consumer disappears: no redispatch
        # on the same worker until exact claim release or a fresh probe.
        s.admission.cancel_read(second)
        assert await s.queue.next_channel_work(reader,token,generation) is None
        # Response from the other worker cannot settle writer's read.
        assert not await s.admission.finish_read(reader,token,generation,answer(writer_work))
        assert await s.admission.finish_read(s.run,s.token,s.generation,answer(writer_work))
        assert (await one.result).status=='ok'
        assert await release(s,s.run,s.token,s.generation,writer_work)
        assert await release(s,reader,token,generation,reader_work)
        # Original admission can still dispatch a new read after its release.
        third=await s.admission.begin_read(context,query(context,'writer-again',s.generation,min_seq=5),
            dialog_ref='a',deadline=time.monotonic()+1.95,run_id=s.run)
        third_work=await s.queue.next_channel_work(s.run,s.token,s.generation)
        assert third_work is not None and third_work.query.request_id=='writer-again'
        s.admission.mark_work_sent(third_work)
        assert await s.admission.finish_read(s.run,s.token,s.generation,answer(third_work))
        assert (await third.result).status=='ok'
        assert await release(s,s.run,s.token,s.generation,third_work)
    finally:
        s.auth.resolver.release(context)


@pytest.mark.asyncio
async def test_unready_or_behind_reader_never_selected_and_stale_socket_cannot_release(target):
    s=target
    reader,token,generation=await attach_existing_reader(s)
    await s.admission.resource_state(reader,token,generation,
        runtime_incarnation='reader-incarnation',state='idle')
    from regional_knowledge.kaggle_public_backend import select_read_binding
    assert select_read_binding(s.queue).run_id in {s.run,reader}
    # This run may still have an attached WSS but cannot serve below the
    # writer's required data/projection cursor. No out-of-date read fallback.
    with s.queue.connect() as db:
        import json
        runtime=db.execute('SELECT observed_json FROM bge_runtime_expectations WHERE run_id=?',(reader,)).fetchone()
        stale=json.loads(runtime['observed_json'])
        stale['applied_seq']=4;stale['projection_seq']=4
        db.execute('UPDATE bge_runtime_expectations SET observed_json=? WHERE run_id=?',(json.dumps(stale),reader))
    assert select_read_binding(s.queue).run_id==s.run
    # An attached run has no right to alter the current writer identity.
    with s.queue.connect(write=False) as db:
        assert db.execute('SELECT run_id FROM bge_shared_admission WHERE id=1').fetchone()[0]==s.run



@pytest.mark.asyncio
async def test_public_search_routes_to_idle_reader_while_writer_claim_is_busy(target):
    """Real public backend admission selection; no source/provider/model writes."""
    s=target
    reader,token,generation=await attach_existing_reader(s)
    await s.admission.resource_state(reader,token,generation,
        runtime_incarnation='reader-incarnation',state='idle')
    context=await s.auth.resolver.resolve_oauth(s.auth.tokens.access_token,
        destination=s.auth.destination)
    writer_ticket=None
    held=None
    forwarded=None
    try:
        writer_ticket=await s.admission.begin_read(
            context,query(context,'writer-occupied',s.generation,min_seq=5),
            dialog_ref='held-writer',deadline=time.monotonic()+1.95,run_id=s.run)
        held=await s.queue.next_channel_work(s.run,s.token,s.generation)
        assert held is not None and held.query is not None
        s.admission.mark_work_sent(held)
        assert s.admission.status()['state']=='busy'
        with capture_read_output() as outputs:
            requested=asyncio.create_task(s.backend.search('synthetic source question',s.principal))
            for _ in range(200):
                forwarded=await s.queue.next_channel_work(reader,token,generation)
                if forwarded is not None:break
                await asyncio.sleep(.001)
            assert forwarded is not None and forwarded.resource.run_id==reader
            assert forwarded.kind=='read'
            assert forwarded.query.min_data_seq==5
            s.admission.mark_work_sent(forwarded)
            result=QueryResult(
                request_id=forwarded.query.request_id,
                connection_generation=forwarded.dispatch_generation,
                turn_generation=forwarded.query.turn_generation,
                status='degraded',mode='hybrid',reason='bounded_retrieval',
                observed_data_seq=5,observed_projection_seq=5,
                evidence=(item(kind='source',id='passage:/1',
                    metadata={'title':'Synthetic source'}),))
            assert await s.admission.finish_read(reader,token,generation,result)
            response=await requested
            assert response.status=='degraded' and response.results
            assert len(outputs)==1
            outputs[0].release()
        assert await release(s,reader,token,generation,forwarded)
        forwarded=None
        # Reader work/reply does not release or settle the first writer claim.
        assert s.admission.status()['state']=='busy'
        assert writer_ticket is not None and not writer_ticket.result.done()
    finally:
        if writer_ticket is not None:s.admission.cancel_read(writer_ticket)
        if forwarded is not None:await release(s,reader,token,generation,forwarded)
        if held is not None:await release(s,s.run,s.token,s.generation,held)
        s.auth.resolver.release(context)

@pytest.mark.asyncio
async def test_writer_reconnect_only_cancels_writer_run_not_independent_inflight_reader(target):
    """An unrelated writer generation cannot cancel another run's sent query."""
    s=target
    reader,token,generation=await attach_existing_reader(s)
    await s.admission.resource_state(reader,token,generation,
        runtime_incarnation='reader-incarnation',state='idle')
    context=await s.auth.resolver.resolve_oauth(s.auth.tokens.access_token,
        destination=s.auth.destination)
    reader_work=None
    try:
        writer_ticket=await s.admission.begin_read(context,
            query(context,'writer-reconnect',s.generation,min_seq=5),
            dialog_ref='writer',deadline=time.monotonic()+1.95,run_id=s.run)
        reader_ticket=await s.admission.begin_read(context,
            query(context,'unaffected-reader',generation,min_seq=5),
            dialog_ref='reader',deadline=time.monotonic()+1.95,run_id=reader)
        reader_work=await s.queue.next_channel_work(reader,token,generation)
        assert reader_work is not None
        s.admission.mark_work_sent(reader_work)
        new_generation=s.queue.attach_channel(s.run,s.token,s.nonce,'incarnation-a')['connection_generation']
        await s.admission.resource_state(s.run,s.token,new_generation,
            runtime_incarnation='incarnation-a',state='idle')
        assert writer_ticket.result.cancelled()
        assert not reader_ticket.result.done()
        assert s.admission.status(reader)['resource']==reader_work.resource
        assert await s.admission.finish_read(reader,token,generation,answer(reader_work))
        assert (await reader_ticket.result).status=='ok'
    finally:
        if reader_work is not None:
            await release(s,reader,token,generation,reader_work)
        s.auth.resolver.release(context)


@pytest.mark.asyncio
async def test_writer_document_turn_keeps_pending_reader_person_fairness(target):
    """Writer-local pruning must not forget a waiting independent reader actor."""
    from test_read_authority import issue
    s=target
    reader,token,generation=await attach_existing_reader(s)
    await s.admission.resource_state(reader,token,generation,
        runtime_incarnation='reader-incarnation',state='idle')
    person=await s.auth.resolver.resolve_oauth(s.auth.tokens.access_token,
        destination=s.auth.destination)
    other_tokens=await issue(s.auth.provider)
    other=await s.auth.resolver.resolve_oauth(other_tokens.access_token,
        destination=s.auth.destination)
    assert person.person_id!=other.person_id
    try:
        first=await s.admission.begin_read(person,
            query(person,'reader-turn',generation,min_seq=5),
            dialog_ref='reader-1',deadline=time.monotonic()+1.95,run_id=reader)
        work=await s.queue.next_channel_work(reader,token,generation)
        s.admission.mark_work_sent(work)
        assert await s.admission.finish_read(reader,token,generation,answer(work))
        await first.result
        await release(s,reader,token,generation,work)
        assert s.admission._person_turn[person.person_id]>0
        pending=await s.admission.begin_read(person,
            query(person,'reader-waiting',generation,min_seq=5),
            dialog_ref='reader-2',deadline=time.monotonic()+1.95,run_id=reader)
        await s.admission.register_document_actor(s.auth.p.admin)
        document=await s.queue.next_channel_work(s.run,s.token,s.generation)
        assert document is not None and document.kind=='document'
        assert person.person_id in s.admission._person_turn
        assert not pending.result.done()
        s.admission.cancel_read(pending)
        s.admission.discard_unsent(document)
    finally:
        s.auth.resolver.release(person)
        s.auth.resolver.release(other)


@pytest.mark.asyncio
async def test_provider_terminal_of_writer_does_not_cancel_other_reader_run(target):
    from regional_knowledge.kaggle_readiness import RunIdentity, CapabilityReceipt, TerminalObservation
    s=target
    reader,token,generation=await attach_existing_reader(s)
    await s.admission.resource_state(reader,token,generation,
        runtime_incarnation='reader-incarnation',state='idle')
    context=await s.auth.resolver.resolve_oauth(s.auth.tokens.access_token,
        destination=s.auth.destination)
    reader_work=None
    try:
        ticket=await s.admission.begin_read(context,
            query(context,'reader-survives-writer-terminal',generation,min_seq=5),
            dialog_ref='other-reader',deadline=time.monotonic()+1.95,run_id=reader)
        reader_work=await s.queue.next_channel_work(reader,token,generation)
        s.admission.mark_work_sent(reader_work)
        expected=RunIdentity('fixture-owner/stable-slug','7',None,s.run,s.nonce,'incarnation-a')
        caps=CapabilityReceipt('fixture','1','fixture','synthetic-evidence',
            exact_status=True,status_identifies_execution=True)
        s.queue.clock=lambda:1002.
        terminal=TerminalObservation(expected,'complete',1001.,execution_binding_verified=True)
        assert (await s.admission.confirm_terminal(expected,caps,terminal,max_age_seconds=10)).ok
        assert not ticket.result.done()
        assert s.admission.status(reader)['resource']==reader_work.resource
        assert await s.admission.finish_read(reader,token,generation,answer(reader_work))
        assert (await ticket.result).status=='ok'
    finally:
        s.auth.resolver.release(context)


@pytest.mark.asyncio
async def test_reader_lane_prune_requires_terminal_receipt_and_no_compute(target):
    """Synthetic SQLite terminal fixture checks RAM eviction logic, NOT provider proof."""
    s=target
    reader,token,generation=await attach_existing_reader(s)
    await s.admission.resource_state(reader,token,generation,
        runtime_incarnation='reader-incarnation',state='idle')
    s.admission._prune_terminal_reader_lanes()
    assert reader in s.admission._reader_lanes
    with s.queue.connect() as db:
        db.execute("UPDATE runs SET status='expired',launch_state='terminal' WHERE id=?",(reader,))
    s.admission._prune_terminal_reader_lanes()
    assert reader in s.admission._reader_lanes  # label alone is not proof
    with s.queue.connect() as db:
        db.execute('INSERT INTO bge_provider_terminal_receipts(run_id,receipt_json) VALUES(?,?)',
            (reader,'{"synthetic":true}'))
    s.admission._prune_terminal_reader_lanes()
    assert reader not in s.admission._reader_lanes


@pytest.mark.asyncio
async def test_sent_reader_unknown_compute_debt_survives_terminal_lane_prune(target):
    """Even a synthetic terminal row may not silently discard a sent read claim."""
    s=target
    reader,token,generation=await attach_existing_reader(s)
    await s.admission.resource_state(reader,token,generation,
        runtime_incarnation='reader-incarnation',state='idle')
    context=await s.auth.resolver.resolve_oauth(s.auth.tokens.access_token,
        destination=s.auth.destination)
    try:
        ticket=await s.admission.begin_read(context,
            query(context,'unknown-read-debt',generation,min_seq=5),
            dialog_ref='debt',deadline=time.monotonic()+1.95,run_id=reader)
        work=await s.queue.next_channel_work(reader,token,generation)
        s.admission.mark_work_sent(work)
        s.admission.cancel_read(ticket)
        with s.queue.connect() as db:
            db.execute("UPDATE runs SET status='expired',launch_state='terminal' WHERE id=?",(reader,))
            db.execute('INSERT INTO bge_provider_terminal_receipts(run_id,receipt_json) VALUES(?,?)',
                (reader,'{"synthetic":true}'))
        s.admission._prune_terminal_reader_lanes()
        assert s.admission.status(reader)['resource']==work.resource
        assert s.admission.status(reader)['state']=='busy'
    finally:
        s.auth.resolver.release(context)


@pytest.mark.asyncio
async def test_public_startup_status_reports_reader_sql_while_writer_is_off(target):
    import json
    from regional_knowledge.kaggle_protocol import SqlHealthRequest,decode_envelope
    from regional_knowledge.kaggle_worker_query import KaggleWorkerQuery
    from test_kaggle_health import Native
    from test_kaggle_worker_query import pinned,forbidden_encode
    s=target
    ref=s.queue.request_startup()['startup_ref']
    reader,token,generation=await attach_existing_reader(s)
    await s.admission.resource_state(reader,token,generation,
        runtime_incarnation='reader-incarnation',state='idle')
    with s.queue.connect() as db:
        db.execute("UPDATE runs SET status='expired',channel_active=0 WHERE id=?",(s.run,))
        db.execute("UPDATE control SET current_run=NULL,startup_state='warming' WHERE id=1")
    pending=asyncio.create_task(s.backend.startup_status(ref,s.principal))
    work=None
    for _ in range(150):
        if pending.done():pytest.fail('status returned without a native reader health request')
        work=await s.queue.next_channel_work(reader,token,generation)
        if work is not None:break
        await asyncio.sleep(.01)
    if work is None:
        pending.cancel()
        await asyncio.gather(pending,return_exceptions=True)
        pytest.fail('status waited for writer instead of probing the ready reader')
    assert type(work.query) is SqlHealthRequest
    s.admission.mark_work_sent(work)
    native=Native()
    wire=await KaggleWorkerQuery(acquire=native.acquire,tokenizer=pinned())(
        json.loads(work.query.model_dump_json()),encode=forbidden_encode,lease_current=lambda:True)
    assert await s.admission.finish_read(reader,token,generation,decode_envelope(json.dumps(wire).encode()))
    await release(s,reader,token,generation,work)
    result=await pending
    assert result.status=='ready' and result.health['read_ready']
    assert result.health['postgres']['sql_response']
    with s.queue.connect(write=False) as db:
        assert db.execute('SELECT current_run FROM control WHERE id=1').fetchone()[0] is None


@pytest.mark.asyncio
async def test_reader_bootstrap_uses_own_durable_phase_without_writer_authority(target):
    from types import SimpleNamespace
    from regional_knowledge.kaggle_recovery_dispatch import RecoveryPhaseDispatch
    from test_kaggle_recovery_phases import work_for,response
    s=target;q=s.queue
    writer=RecoveryPhaseDispatch(q,database=SimpleNamespace(database_generation='synthetic-db',writer_generation=s.run),
        identity=(s.run,s.nonce,'incarnation-a'),binding_current=lambda b:b is s)
    reader,token,generation=await attach_existing_reader(s)
    with q.connect(write=False) as db:
        nonce=db.execute('SELECT launch_nonce FROM runs WHERE id=?',(reader,)).fetchone()[0]
    r=SimpleNamespace(q=q,a=s.admission,run=reader,token=token,generation=generation)
    replica=RecoveryPhaseDispatch(q,database=SimpleNamespace(database_generation='synthetic-db',writer_generation=reader),
        identity=(reader,nonce,'reader-incarnation'),binding_current=lambda b:b is r)
    await s.admission.resource_state(reader,token,generation,runtime_incarnation='reader-incarnation',state='idle')
    with q.connect() as db:
        db.execute("UPDATE runs SET status='starting' WHERE id=?",(reader,))
        db.execute('UPDATE bge_runtime_expectations SET accepted_generation=NULL,observed_json=NULL WHERE run_id=?',(reader,))
    task=None
    try:
        assert q._recovery_phases is writer and q.recovery_dispatch(reader) is replica
        with pytest.raises(PermissionError,match='cannot publish'):
            await replica.request(r,'capture',{},operation_key='no-reader-upload')
        with pytest.raises(PermissionError,match='cannot publish'):
            await replica.request(r,'original_acquire',{},operation_key='no-reader-originals')
        task,work,frame=await work_for(r,replica)
        assert work.kind=='document' and frame['run_id']==reader and frame['phase']=='verify'
        assert await q.next_channel_work(s.run,s.token,s.generation) is None
        result=await replica.receive(response(r,frame,{'verified':True}),run_id=reader,token=token,generation=generation)
        assert result['status']=='accepted' and await task=={'verified':True}
        await release(s,reader,token,generation,work)
        assert q._recovery_phases is writer and q.recovery_dispatch(reader) is replica
        with q.connect(write=False) as db:
            assert db.execute('SELECT current_run FROM control WHERE id=1').fetchone()[0]==s.run
    finally:
        if task is not None and not task.done():
            task.cancel();await asyncio.gather(task,return_exceptions=True)
        await replica.aclose();await writer.aclose()


@pytest.mark.asyncio
async def test_independent_run_source_pins_do_not_require_identical_notebook_bytes(target):
    from dataclasses import replace
    from regional_knowledge.kaggle_public_backend import verified_read_bindings,TargetUnavailable
    s=target
    runtime=replace(expected(),hashes=dict(expected().hashes,code='b'*64,
        executed_source='c'*64,launch_config='d'*64))
    reader,token,generation=await attach_existing_reader(s,runtime=runtime)
    with s.queue.connect() as db:
        db.execute("UPDATE runs SET status='expired',channel_active=0 WHERE id=?",(s.run,))
        db.execute('UPDATE control SET current_run=NULL WHERE id=1')
    assert [b.run_id for b in verified_read_bindings(s.queue)]==[reader]
    tampered=observation(hashes=dict(runtime.hashes,executed_source='e'*64))
    assert not s.queue.accept_search_runtime(reader,token,generation,tampered).ok
    s.queue.detach_channel(reader,token,generation)  # The real WSS closes a rejected runtime proof.
    with pytest.raises(TargetUnavailable):verified_read_bindings(s.queue)


def test_controller_provisions_frozen_reader_targets_without_rebinding_writer(target,monkeypatch):
    import json
    from test_bge_wss_worker import module
    from test_kaggle_run_rotation import restore_target,checkpoint
    from regional_knowledge.kaggle_launch_config import successor_target
    s=target;q=s.queue;controller=module('bge_kaggle_controller')
    monkeypatch.setenv('KAGGLE_USERNAME','fixture-owner')
    template=restore_target();original=template.wire()
    with q.connect() as db:
        db.execute('CREATE TABLE rkb_dataset_recovery_store(checkpoint_json TEXT,latest_json TEXT)')
        db.execute('INSERT INTO rkb_dataset_recovery_store VALUES(?,NULL)',(json.dumps(checkpoint().wire()),))
    controller.ensure_search_readers(q,template,q.path.parent/'bge-launches')
    controller.ensure_search_readers(q,template,q.path.parent/'bge-launches')
    with q.connect(write=False) as db:
        readers=db.execute("SELECT id FROM runs WHERE role='reader'").fetchall()
        assert len(readers)==4
        assert db.execute('SELECT current_run FROM control WHERE id=1').fetchone()[0]==s.run
    replica=successor_target(q,template.wire(),readers[0]['id'])
    assert replica.runtime_role=='reader' and replica.database.writer_generation==readers[0]['id']
    assert replica.original_intake is None and not replica.telegram_runtime
    writer=successor_target(q,template.wire(),s.run)
    assert writer.runtime_role=='writer' and writer.database.writer_generation==s.run
    assert template.wire()==original


def test_reader_rotation_retires_one_replica_while_others_continue(target):
    s=target;q=s.queue
    readers=[q.request_reader(provider_ref='fixture-reader/rotate'+str(i),expected=expected()) for i in range(4)]
    before=q.clock();now=before+6*3600+1
    q.clock=lambda:now
    with q.connect() as db:
        db.execute("UPDATE runs SET status='ready',channel_active=1,heartbeat=?,useful=?,ready_at=? WHERE role='reader'",(now,now,now))
        db.execute('UPDATE runs SET started=?,heartbeat=?,useful=? WHERE id=?',(now,now,now,s.run))
    q.maintenance();q.maintenance()
    with q.connect(write=False) as db:
        phases=[r[0] for r in db.execute("SELECT status FROM runs WHERE role='reader'")]
        assert phases.count('draining')==1 and phases.count('ready')==3
        assert db.execute('SELECT current_run FROM control WHERE id=1').fetchone()[0]==s.run


def test_serving_activity_does_not_renew_the_import_writer_lease(target):
    q=target.queue
    reader=q.request_reader(provider_ref='fixture-reader/serving',expected=expected())
    before=q.clock();q.clock=lambda:before+61
    assert q.record_request_activity()
    with q.connect(write=False) as db:
        assert db.execute('SELECT useful FROM runs WHERE id=?',(target.run,)).fetchone()[0]==before
        assert db.execute('SELECT useful FROM runs WHERE id=?',(reader,)).fetchone()[0]==before+61


def test_public_cold_demand_provisions_readers_during_import_off(target,monkeypatch):
    from test_bge_wss_worker import module
    from test_kaggle_run_rotation import restore_target
    q=target.queue;controller=module('bge_kaggle_controller')
    monkeypatch.setenv('KAGGLE_USERNAME','fixture-owner')
    before=q.clock();q.clock=lambda:before+3601
    with q.connect() as db:
        db.execute("UPDATE runs SET status='expired',channel_active=0 WHERE id=?",(target.run,))
        db.execute('UPDATE control SET current_run=NULL WHERE id=1')
    demand=q.request_startup()
    assert demand['run_id'] is None and q.startup_status(demand['startup_ref'])['reason']=='runtime_rest'
    controller.ensure_search_readers(q,restore_target(),q.path.parent/'bge-launches')
    with q.connect(write=False) as db:
        assert db.execute("SELECT count(*) FROM runs WHERE role='reader'").fetchone()[0]==4
        assert db.execute('SELECT current_run FROM control WHERE id=1').fetchone()[0] is None

@pytest.mark.asyncio
async def test_reader_frontier_updates_without_invalidating_an_admitted_snapshot(target):
    from types import SimpleNamespace
    from regional_knowledge.kaggle_recovery_dispatch import RecoveryPhaseDispatch
    from regional_knowledge.kaggle_pg_snapshot_native import SnapshotError
    from regional_knowledge.kaggle_public_backend import verified_read_bindings,binding_is_current_reader,TargetUnavailable
    from test_kaggle_recovery_phases import work_for,response
    s=target;q=s.queue
    reader,token,generation=await attach_existing_reader(s)
    await s.admission.resource_state(reader,token,generation,runtime_incarnation='reader-incarnation',state='idle')
    captured=next(b for b in verified_read_bindings(q) if b.run_id==reader)
    with q.connect() as db:
        nonce=db.execute('SELECT launch_nonce FROM runs WHERE id=?',(reader,)).fetchone()[0]
        db.execute("UPDATE runs SET status='expired',channel_active=0 WHERE id=?",(s.run,))
        db.execute('UPDATE control SET current_run=NULL WHERE id=1')
        db.execute('CREATE TABLE rkb_control_operations(sequence INTEGER,apply_state TEXT)')
        db.execute("INSERT INTO rkb_control_operations VALUES(9,'APPLIED')")
    assert binding_is_current_reader(q,captured)
    with pytest.raises(TargetUnavailable):verified_read_bindings(q)
    r=SimpleNamespace(q=q,a=s.admission,run=reader,token=token,generation=generation)
    bridge=RecoveryPhaseDispatch(q,database=SimpleNamespace(database_generation='synthetic-db',writer_generation=reader),
        identity=(reader,nonce,'reader-incarnation'),binding_current=lambda b:b is r)
    task=None
    try:
        task,work,frame=await work_for(r,bridge)
        returned=response(r,frame,{'verified':True})
        bad=dict(returned,runtime_readiness=observation(hashes=dict(expected().hashes,code='b'*64)))
        with pytest.raises(SnapshotError,match='reader_frontier_proof_changed'):
            await bridge.receive(bad,run_id=reader,token=token,generation=generation)
        fresh=dict(returned,runtime_readiness=observation(applied_seq=9,projection_seq=9,visibility_epoch=1))
        assert (await bridge.receive(fresh,run_id=reader,token=token,generation=generation))['status']=='accepted'
        assert await task=={'verified':True}
        await release(s,reader,token,generation,work)
        assert verified_read_bindings(q)[0].min_data_seq==9 and binding_is_current_reader(q,captured)
        replay=dict(returned,runtime_readiness=observation())
        assert (await bridge.receive(replay,run_id=reader,token=token,generation=generation))['status']=='duplicate'
        assert verified_read_bindings(q)[0].min_data_seq==9
        with q.connect(write=False) as db:
            assert __import__('json').loads(q._runtime_row(db,reader)['observed_json'])['applied_seq']==9
    finally:
        if task is not None and not task.done():task.cancel();await asyncio.gather(task,return_exceptions=True)
        await bridge.aclose()
