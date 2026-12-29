"""Actual OAuth/SQLite/ControlSpool14; synthetic originals and native receipts only.

No SQL, provider, model or image-renderer effects. These tests exercise the
public importer and real ordered journal rather than replacing the spool API.
"""
import asyncio
import base64
import copy
import json
import threading
from types import MethodType, SimpleNamespace
from uuid import UUID, uuid5

import pytest
import pytest_asyncio
from mcp.server.mcpserver.exceptions import ToolError

from regional_knowledge.contracts import ChatFile, Principal, StageChunkInput, StagePageInput
from regional_knowledge.control_spool import ControlSpool
from regional_knowledge.kaggle_apply import ApplyReceipt, HandlerRegistry
from regional_knowledge.kaggle_import_tokenizer import HfImportTokenCounter
from regional_knowledge.kaggle_native_source_bindings import native_source_handler
from regional_knowledge.kaggle_public_backend import current_binding
from regional_knowledge.kaggle_service_startup import TargetServiceConfig, TargetServiceStartup
from regional_knowledge.original_intake import OriginalIntakeError, OriginalIntakeStatus, VerifiedOriginalReceipt, issued_image_receipt
from regional_knowledge.original_intake_controller import OriginalIntakeController
from regional_knowledge.read_issuance import capture_read_output
from regional_knowledge.recovery_journal import RecoveryJournal
from regional_knowledge.source_activation import ACTIVATION_REVISIONS, ACTIVATE_ROUTE, MATERIALIZE_ROUTE
from regional_knowledge.source_stage import STAGE_ROUTE, SEAL_ROUTE, ZERO_HASH, canonical, digest, validate_stage_payload, MAX_BATCH_PAGES
from test_kaggle_public_backend import target
from test_kaggle_service_startup import HistoryAdapter
from test_kaggle_source_importer import options
from test_participants import people
from test_read_authority import auth, issue
from test_recovery_journal import ConditionalMemoryStore
from test_kaggle_original_intake import native, frame as native_frame


@pytest_asyncio.fixture
async def native_intake(target, tmp_path):
    """Own schema14 fixture: the old parametrized 7/8/9/11 fixture is unchanged."""
    t = target
    with t.queue.connect() as db:
        db.execute('DELETE FROM jobs')
        row = db.execute('SELECT expected_json,observed_json FROM bge_runtime_expectations WHERE run_id=?',
                         (t.run,)).fetchone()
        values = []
        for raw in row:
            value = json.loads(raw)
            value.update(schema_version=14)
            values.append(json.dumps(value))
        db.execute('UPDATE bge_runtime_expectations SET expected_json=?,observed_json=? WHERE run_id=?',
                   (*values,t.run))
    store = ConditionalMemoryStore()
    registry = HandlerRegistry([native_source_handler(route,check_sha256='a'*64,apply_sha256='b'*64)
                                for route in (STAGE_ROUTE,SEAL_ROUTE,MATERIALIZE_ROUTE,ACTIVATE_ROUTE,'source.batch.v1','source.finish.v1')])
    spool = ControlSpool(t.queue,t.auth.p.registry,RecoveryJournal(store,stream='native-intake-14'),registry)
    originals = object.__new__(OriginalIntakeController)
    originals.queue, originals.spool, originals.participants = t.queue, spool, t.auth.p.registry
    originals.calls, originals.receipts, originals.issued, originals.selections = [], {}, {}, []
    originals.captions, originals.caption_failure = [], False

    async def begin(self, context, *, operation_id, source_id, ingestion_id, file, max_bytes):
        assert context.route == 'owner' and context.principal.subject == t.auth.p.owner.subject
        self.calls.append((ingestion_id,file.file_id))
        if ingestion_id not in self.receipts:
            self.receipts[ingestion_id] = VerifiedOriginalReceipt(source_id,ingestion_id,
                str(uuid5(UUID(ingestion_id),'original:'+operation_id)),1,'1'*64,174000,
                'originals/synthetic/'+source_id,'synthetic-version','djvu',174,'2'*64,'3'*64,'4'*64)
        return OriginalIntakeStatus(ingestion_id,'verified',self.receipts[ingestion_id])

    async def verified(self, context, ingestion_id):
        return self.receipts.get(ingestion_id)

    async def status(self, context, ingestion_id):
        return OriginalIntakeStatus(ingestion_id,'verified',self.receipts[ingestion_id])

    async def caption(self,context,ingestion_id,*,caption=None):
        if self.caption_failure:raise OriginalIntakeError('synthetic caption unavailable')
        self.captions.append(caption)
        return dict(owned=True,updated=True)

    async def selected_image_receipts(self, context, ingestion_id, selections):
        assert context.route == 'owner' and context.principal.subject == t.auth.p.owner.subject
        assert 1 <= len(selections) <= MAX_BATCH_PAGES
        self.selections.append((ingestion_id,selections))
        values=[]
        for index,expected in selections:
            matches=[value for (owner,position,hash_),value in self.issued.items()
                     if owner==ingestion_id and position==index and (expected is None or hash_==expected)]
            if len(matches)!=1: raise OriginalIntakeError('original_source_image_not_issued')
            values.append(matches[0])
        return tuple(values)

    async def native_pages(self, *args, **kwargs):
        pytest.fail('native14 must not auto-fetch the whole original/native-text proof')

    for function in (begin,verified,status,caption,selected_image_receipts,native_pages):
        setattr(originals,function.__name__,MethodType(function,originals))
    tokenizer = HfImportTokenCounter(tmp_path/'unloaded-tokenizer')
    token_calls = []

    async def counts(texts):
        token_calls.append(tuple(texts))
        pytest.fail('native14 model/tokenizer work must not run on Dev')

    tokenizer.counts = counts
    startup = TargetServiceStartup(TargetServiceConfig(t.auth.provider,t.auth.p.registry,t.queue,spool,
        HistoryAdapter(),'writer-1',lambda **binding:binding['database_generation']=='synthetic-db',
        import_originals=originals,import_tokenizer=tokenizer,import_parser_sha256='2'*64,
        import_launch_config_sha256='a'*64))
    startup.running = True
    startup.binding = current_binding(t.queue)
    startup.history.available = True
    startup.coverage = await startup.history.restore(startup.binding)
    # Synthetic native-history/GEO proof seam, as in the existing fresh11
    # importer fixture. Real read_facts, auth, spool, journal and queue remain.
    geo_state = {'current':True}
    startup.imports_current = lambda:startup.reads_current() and geo_state['current']
    tokens = await issue(t.auth.provider)
    principal = Principal(subject=t.auth.p.owner.subject,client_id=t.auth.provider.client.client_id,
        issuer=t.auth.provider.issuer,access_token=tokens.access_token)
    value = SimpleNamespace(t=t,startup=startup,spool=spool,store=store,originals=originals,
        importer=startup.importer,principal=principal,token_calls=token_calls,geo_state=geo_state)
    yield value
    await startup.source_dispatch.aclose()
    spool.close()


async def start(s, *, file_id='synthetic-174-djvu',mime_type='image/vnd.djvu',page_count=174):
    result = await s.importer.book_ingest(command='start',principal=s.principal,
        file=ChatFile(file_id=file_id,download_url='https://files.example.test/174.djvu?private=fixture',
            mime_type=mime_type,file_name='synthetic-174.djvu'),
        payload=dict(title='Synthetic 174-page scanned source',authors=['Synthetic author'],
            publication_year=1901,language='de',catalog={'kind':'book','publisher':'Synthetic publisher'}),
        source_import=options())
    if page_count != 174:
        from dataclasses import replace
        s.originals.receipts[result.ingestion_id]=replace(s.originals.receipts[result.ingestion_id],page_count=page_count)
    return result


@pytest.mark.asyncio
@pytest.mark.parametrize('cold_state',['starting','expired'])
async def test_public_owner_status_cold_warms_once_then_resumes_same_ingestion(native_intake,monkeypatch,cold_state):
    """Real public MCP → importer/auth/queue on synthetic expired target; no native calls."""
    from starlette.requests import Request
    from regional_knowledge.server import build_server
    from regional_knowledge.read_issuance import _SCOPE_KEY
    s=native_intake;book=await start(s)
    monkeypatch.setattr('regional_knowledge.server._principal',lambda:s.principal)
    server=build_server(target_startup=s.startup)
    demand=s.t.queue.request_startup
    refs=[]
    def requested():
        result=demand();refs.append(result['startup_ref']);return result
    monkeypatch.setattr(s.t.queue,'request_startup',requested)
    async def public_status(ingestion_id=book.ingestion_id):
        request=Request({'type':'http','method':'POST','path':'/mcp','headers':[],
            'app':SimpleNamespace(state=SimpleNamespace()),'state':{}})
        context=SimpleNamespace(request_context=SimpleNamespace(
            request=request,request_id='synthetic-native-cold-status'))
        try:
            result=await server.call_tool('book_ingest',
                {'command':'status','ingestion_id':ingestion_id},context)
            return result.structured_content
        finally:
            retained=request.scope.pop(_SCOPE_KEY,None)
            if retained:retained[1].release()
    before=operation_count(s)
    with s.t.queue.connect() as db:
        db.execute('UPDATE runs SET status=? WHERE id=?',(cold_state,s.t.run,))
    for _ in range(2):
        pending=await public_status()
        assert (pending['state'],pending['next_action'])==('processing','wait')
        assert (pending['ingestion_id'],pending['document_id'])==(book.ingestion_id,book.document_id)
        assert pending['source_archive_status'] is None
    assert len(refs)==2 and len(set(refs))==1
    assert s.t.queue.startup_status(refs[0])['status']=='pending'
    assert operation_count(s)==before
    with pytest.raises(ToolError,match='owned_ingestion_required'):
        await public_status(str(uuid5(UUID(book.ingestion_id),'foreign')))
    assert len(refs)==2  # Unauthorized source cannot request startup.
    with monkeypatch.context() as patch:
        def genuinely_unavailable():
            raise ToolError('{"status":"unavailable","reason":"startup_retry_exhausted"}')
        patch.setattr(s.t.queue,'request_startup',genuinely_unavailable)
        with pytest.raises(ToolError,match='startup_retry_exhausted'):
            await public_status()
    with monkeypatch.context() as patch:
        require=s.startup.config.participants.require
        revoked=[False]
        def scoped(*args,**kwargs):
            if revoked[0]:raise PermissionError('synthetic grant withdrawn')
            return require(*args,**kwargs)
        def revoke_during_demand():
            value=demand();revoked[0]=True;return value
        patch.setattr(s.startup.config.participants,'require',scoped)
        patch.setattr(s.t.queue,'request_startup',revoke_during_demand)
        with pytest.raises(ToolError,match='access_denied'):
            await public_status()
    if cold_state=='expired':return  # New run needs native HELLO; no fixture for that.
    with s.t.queue.connect() as db:
        db.execute("UPDATE runs SET status='ready' WHERE id=?",(s.t.run,))
    resumed=await public_status()
    assert (resumed['state'],resumed['next_action'],resumed['ingestion_id'])==(
        'staged','continue_pages',book.ingestion_id)
    assert operation_count(s)==before
    with monkeypatch.context() as patch:
        patch.setattr(s.importer,'_binding_current',lambda _binding:False)
        with pytest.raises(ToolError,match='target_runtime_changed'):
            await public_status()


@pytest.mark.asyncio
async def test_start_updates_caption_without_blocking_verified_import(native_intake):
    s=native_intake
    book=await start(s)
    assert book.state=='staged' and book.source_archive_status=='verified'
    assert s.originals.captions==[
        ('РКБ: ⏳ Импортируется\nSynthetic author — Synthetic 174-page scanned source (1901)\nRKB-original '+book.ingestion_id)]
    s.originals.caption_failure=True
    replay=await start(s)
    assert replay.ingestion_id==book.ingestion_id and replay.source_archive_status=='verified'
    assert replay.state=='staged'
    s.originals.caption_failure=False
    no_author=await s.importer.book_ingest(command='start',principal=s.principal,
        file=ChatFile(file_id='another-book',download_url='https://files.example.test/other.djvu',
            mime_type='image/vnd.djvu',file_name='other.djvu'),
        payload=dict(title='Book without credited author',authors=[],language='de',catalog={'kind':'book'}),
        source_import=options())
    assert no_author.state=='staged'
    assert s.originals.captions[-1]==('РКБ: ⏳ Импортируется\nBook without credited author\nRKB-original '+no_author.ingestion_id)


@pytest.mark.asyncio
async def test_delayed_original_sets_caption_when_status_finishes_start(native_intake,monkeypatch):
    s=native_intake;verified=s.originals.verified;ready=False
    async def delayed(*args,**kwargs):return await verified(*args,**kwargs) if ready else None
    monkeypatch.setattr(s.originals,'verified',delayed)
    book=await start(s)
    assert book.state=='processing' and not s.originals.captions
    ready=True
    assert (await call(s,book,'status')).state=='staged'
    assert len(s.originals.captions)==1
    assert s.originals.captions[0].startswith('РКБ: ⏳ Импортируется\n')
    await call(s,book,'status')
    assert len(s.originals.captions)==1


@pytest.mark.asyncio
async def test_optional_caption_wait_cannot_block_verified_start(native_intake,monkeypatch):
    s=native_intake
    async def pending(*args,**kwargs):await asyncio.Event().wait()
    monkeypatch.setattr(s.originals,'caption',pending)
    result=await asyncio.wait_for(start(s),3)
    assert result.state=='staged' and result.source_archive_status=='verified'

def batch(s, result, *, first=0, count=4):
    """Model-authored typed selected pages, not text certified by native OCR."""
    receipt = s.originals.receipts[result.ingestion_id]
    pages, chunks = [], []
    for index in range(first,min(first+count,receipt.page_count)):
        page_id = str(uuid5(UUID(result.document_id),f'page:1:{index}'))
        image = issued_image_receipt(receipt,dict(page_id=page_id,physical_page_index=index,
            original_sha256=receipt.sha256,parser_sha256=receipt.parser_sha256,width=595.,height=842.,
            image_sha256=digest(f'synthetic-issued-pixels-{index}'.encode()),mime_type='image/jpeg',
            preview_render=dict(width=724,height=1024,preview_only=True)))
        s.originals.issued[(result.ingestion_id,index,image['source_image_receipt_sha256'])] = image
        pages.append(StagePageInput.model_validate(dict(page_id=page_id,physical_page_index=index,
            source_image_receipt_sha256=image['source_image_receipt_sha256'],source_material='visual_reviewed',
            source_review_note='Synthetic model reading of this exact issued image.',
            knowledge_reviewed=True,story_candidates_reviewed=True,regions=[dict(region_key='body',kind='body',
                reading_order=0,bbox=dict(left=100,top=100,right=900,bottom=900),
                source_text=f'Explicit model transcription on synthetic scanned page {index}.')])).model_dump(mode='json'))
        chunks.append(StageChunkInput.model_validate(dict(chunk_key=f'page-{index}',title='Synthetic source passage',
            region_refs=[dict(page_id=page_id,region_key='body')])).model_dump(mode='json'))
    return dict(pages=pages,chunks=chunks,story_candidates=[])


@pytest.mark.asyncio
@pytest.mark.parametrize('count', [8, 10, 11])
async def test_stage_reuses_native_ten_page_envelope_bound(native_intake, count):
    s = native_intake
    book = await start(s)
    payload = batch(s, book, count=count)
    if count == 11:
        with pytest.raises(ToolError, match='bounded_model_authored_selected_pages_required'):
            await stage(s, book, payload)
        assert operation_count(s) == 0
        return
    assert (await stage(s, book, payload)).state == 'processing'
    entry = await pending(s, book)
    doc = validate_stage_payload(entry.command.payload, source_id=book.document_id)
    expected = copy.deepcopy(payload)
    for page in expected['pages']:
        page['source_unit_version'] = 1
    assert doc['model_payload'] == expected
    assert len(doc['issued_images_b64']) == count
    assert len(entry.command.payload) < 700 * 1024
    with pytest.raises(ValueError, match='bounded exact source stage bytes required'):
        validate_stage_payload(b'x' * (700 * 1024 + 1), source_id=book.document_id)


async def call(s, result, command, **kwargs):
    return await s.importer.book_ingest(command=command,principal=s.principal,
        ingestion_id=result.ingestion_id,**kwargs)


@pytest.mark.asyncio
@pytest.mark.parametrize('archive_failure',[False,True])
async def test_mcp_normal_status_archives_once_with_current_owner(native_intake,monkeypatch,caplog,archive_failure):
    from regional_knowledge.server import build_server
    from regional_knowledge.read_issuance import _SCOPE_KEY
    from starlette.requests import Request
    s=native_intake;book=await start(s);calls=[];sidecars=[];status_calls=[]
    async def authorize(context):
        assert context.route=='owner' and context.principal.subject==s.principal.subject
        return s.principal.subject,s.startup.binding
    async def archive(context,ingestion_id):
        calls.append(ingestion_id)
        if archive_failure and len(calls)==1:raise TimeoutError('private archive provider detail')
        sidecars.append('registered')
    monkeypatch.setattr(s.originals,'_authorize',authorize)
    monkeypatch.setattr(s.originals,'_row',lambda actor,ingestion:dict(failure_code=None,
        telegram_locator_json=sidecars[0] if sidecars else None))
    monkeypatch.setattr(s.originals,'_archive_verified_original',archive)
    async def original_status(context,ingestion_id):
        status_calls.append(ingestion_id)
        return await OriginalIntakeController.status(s.originals,context,ingestion_id)
    monkeypatch.setattr(s.originals,'status',original_status)
    monkeypatch.setattr('regional_knowledge.server._principal',lambda:s.principal)
    server=build_server(target_startup=s.startup)
    async def invoke():
        request=Request({'type':'http','method':'POST','path':'/mcp','headers':[],
            'app':SimpleNamespace(state=SimpleNamespace()),'state':{}})
        context=SimpleNamespace(request_context=SimpleNamespace(request=request,request_id='normal-status'))
        try:
            return await server.call_tool('book_ingest',dict(command='status',ingestion_id=book.ingestion_id),context)
        finally:
            retained=request.scope.pop(_SCOPE_KEY,None)
            if retained:retained[1].release()
    output=await invoke()
    assert calls==[book.ingestion_id] and output.structured_content['source_archive_status']=='verified'
    if archive_failure:
        assert not sidecars and 'error_class=TimeoutError' in caplog.text
        assert 'private archive provider detail' not in caplog.text
    row=s.importer._row(s.principal.subject,book.ingestion_id)
    s.importer.native_intake._state(row,create=True)  # Existing-stage status branch also checks original progress.
    assert (await invoke()).structured_content['source_archive_status']=='verified'
    assert calls==[book.ingestion_id]*(2 if archive_failure else 1) and status_calls==[book.ingestion_id]*2
    other=Principal(subject=s.t.auth.p.other.subject,client_id=s.principal.client_id,
        issuer=s.principal.issuer,access_token=s.t.auth.tokens.access_token)
    monkeypatch.setattr('regional_knowledge.server._principal',lambda:other)
    with pytest.raises(ToolError,match='access_denied'):await invoke()
    assert calls==[book.ingestion_id]*(2 if archive_failure else 1)
    assert not s.token_calls and operation_count(s)==0
    # A verified() failure is not an archive failure and must remain pending.
    context=SimpleNamespace(route='owner',principal=s.principal)
    original_verified=s.originals.verified
    async def failed_verification(*args):raise TimeoutError('private receipt verification detail')
    monkeypatch.setattr(s.originals,'verified',failed_verification)
    assert not (await s.originals.status(context,book.ingestion_id)).verified
    monkeypatch.setattr(s.originals,'verified',original_verified)
    sidecars.clear()
    async def cancelled_archive(*args):raise asyncio.CancelledError()
    monkeypatch.setattr(s.originals,'_archive_verified_original',cancelled_archive)
    with pytest.raises(asyncio.CancelledError):await s.originals.status(context,book.ingestion_id)


async def stage(s, result, payload):
    return await call(s,result,'stage',payload=payload,
        source_import=options(research=True,ingestion_id=result.ingestion_id,state='pending'))


@pytest.mark.asyncio
@pytest.mark.parametrize('mime_type', ['image/x-djvu', 'application/djvu', ''])
async def test_original_mime_metadata_does_not_preempt_verified_intake(native_intake, mime_type):
    result=await start(native_intake,mime_type=mime_type)
    assert result.source_archive_status=='verified' and result.next_action=='continue_pages'


@pytest.mark.asyncio
@pytest.mark.parametrize('reason',['original_format_unsupported','original_telegram_document_changed'])
async def test_empty_mime_unsupported_bytes_reject_without_stranding_importer(native_intake, native,reason):
    s=native_intake
    s.store.client=SimpleNamespace(meta=SimpleNamespace(endpoint_url='https://archive.invalid'))
    s.store.bucket='synthetic-originals'
    binding=s.startup.binding
    controller=OriginalIntakeController(queue=s.t.queue,spool=s.spool,participants=s.t.auth.p.registry,
        object_store=SimpleNamespace(client=s.store.client,bucket=s.store.bucket),
        binding_current=lambda b:b==binding,current_binding=lambda:binding,
        allowed_origins=frozenset({'https://archive.invalid'}))
    phases=[]
    async def transport(bound,phase,args,*,operation_key):
        assert bound==binding and phase=='original_acquire'
        phases.append(phase)
        if reason=='original_telegram_document_changed':return {'error':reason}
        reply=await native.handler(native_frame(phase,args,key=operation_key,
            private=controller._private[operation_key]))
        return reply['value']
    controller._bridge=lambda b:SimpleNamespace(request=transport)
    async def download(url,folder,*,max_bytes):
        from regional_knowledge.original_intake import digest
        data=b'<html>not an original book</html>'
        path=folder/'attachment';path.write_bytes(data)
        return SimpleNamespace(path=path,sha256=digest(data),size_bytes=len(data))
    native.handler.downloader.download=download
    s.importer.originals=controller
    try:
        for file_id in ('unsupported-first','unsupported-next'):
            result=await start(s,file_id=file_id,mime_type='')
            assert result.state=='failed' and result.warnings==[reason]
            assert s.importer._row(s.principal.subject,result.ingestion_id)['phase']=='failed'
            row=controller._row(s.t.auth.p.owner.subject,result.ingestion_id)
            assert row['failure_code']==reason
            assert row['acquisition_json'] is None and row['receipt_json'] is None
        assert phases==['original_acquire','original_acquire']
        assert not native.parser and not native.transfer.calls
    finally:
        await native.handler.aclose()


def state(s, result):
    row = s.importer._row(s.principal.subject,result.ingestion_id)
    return s.importer.native_intake._state(row)


async def pending(s, result):
    return await s.spool.get(state(s,result)['pending_operation_key'])


def operation_count(s):
    with s.t.queue.connect(write=False) as db:
        return db.execute('SELECT count(*) FROM rkb_control_operations').fetchone()[0]


async def finish(s, result, *, publish=True, total_inputs=2, status='applied', reason=None, diagnostic=None):
    """Synthetic worker result; actual ControlSpool/RecoveryJournal durability."""
    entry = await pending(s,result)
    command = entry.command
    doc = json.loads(command.payload)
    output = dict(source_id=result.document_id,ingestion_id=result.ingestion_id)
    if command.route == STAGE_ROUTE:
        output.update(batch_index=doc['batch_index'],batch_sha256=digest(command.payload),
                      candidate_state='staged_inactive')
    elif command.route == SEAL_ROUTE:
        output.update(batch_count=doc['batch_count'],last_batch_sha256=doc['last_batch_sha256'],
                      seal_sha256=digest(command.payload),candidate_state='sealed_inactive')
    elif command.route == MATERIALIZE_ROUTE:
        output = dict(source_id=result.document_id,ordinal=doc['ordinal'],total_inputs=total_inputs,
            knowledge_sha256='e'*64,input_sha256='f'*64,input_id='synthetic-native-input')
    elif command.route == 'source.batch.v1':
        output.update(batch_index=doc['batch_index'],component=doc['component'],candidate_state='published',accepted=True,knowledge_sha256='e'*64)
    elif command.route == 'source.finish.v1':
        output.update(read_complete=True)
    else:
        assert command.route == ACTIVATE_ROUTE
        output = dict(source_id=result.document_id,accepted=True,knowledge_sha256='e'*64)
    if reason is not None: output['reason']=reason
    if diagnostic: output.update(diagnostic)
    raw = canonical(output)
    outcome = canonical(dict(codec='rkb.applied-outcome.v1',operation_key=command.operation_key,
        command_sha256=entry.command_sha256,cursor=command.sequence,status=status,ids=dict(command.ids),
        request_id=command.request_id,person_id=command.person_id,route=command.route,logical_time=command.logical_time,
        before=list(ACTIVATION_REVISIONS.wire()),after=list(ACTIVATION_REVISIONS.wire()),
        handler_sha256=entry.handler_sha256,result_b64=base64.b64encode(raw).decode(),result_sha256=digest(raw)))
    receipt = ApplyReceipt('synthetic-db',command.operation_key,command.sequence,entry.command_sha256,
                          status,outcome,digest(outcome),False)
    await s.spool.record_apply(command.operation_key,receipt)
    if publish:
        await s.spool.publish_outcome(command.operation_key,writer_generation='writer-1')
    return entry


@pytest.mark.asyncio
async def test_journal_budget_counts_unsaved_tail_and_retains_import_progress(native_intake):
    from dataclasses import replace
    from regional_knowledge.control_spool import SpoolFull
    s = native_intake
    book = await start(s)
    accepted = await stage(s, book, batch(s, book, count=4))
    assert (accepted.state, accepted.next_action, accepted.next_cursor) == ('processing', 'continue_pages', '4')
    for component in range(3):
        entry = await finish(s, book)
        if component < 2:
            await call(s, book, 'status')
    old_key = state(s, book)['pending_operation_key']
    with s.t.queue.connect(write=False) as db:
        retained = db.execute('SELECT operation_key,command_bytes,outcome_bytes,outcome_state,reserved_bytes '
                              'FROM rkb_control_operations ORDER BY sequence').fetchall()
        heads = db.execute('SELECT coalesce(sum(reserved_bytes),0) FROM rkb_control_source_heads').fetchone()[0]
        used = s.spool._used_bytes(db)
    assert len(retained) == 3
    assert {r['outcome_state'] for r in retained} == {'DURABLE'}
    assert used == heads
    # Fit one new reservation, but not that reservation plus the three retained outcomes.
    s.spool.max_bytes = heads + max(r['reserved_bytes'] for r in retained) + 16384
    assert s.spool.max_bytes < 4 * 1024**2
    # Exercise the same real SQLite records as an unsaved budget fixture,
    # without changing command bytes, apply receipts or the importer pointer.
    candidate = replace(entry.command, sequence=entry.command.sequence + 1,
                        operation_key='unsaved-budget-probe')
    frozen, data, handler = s.spool._validate(candidate, 'synthetic-db')
    with s.t.queue.connect() as db:
        db.execute("UPDATE rkb_control_operations SET outcome_state='NOT_SENT'")
        assert s.spool._used_bytes(db) > heads + 3 * 32768
    with pytest.raises(SpoolFull, match='budget exhausted'):
        await s.spool._write(s.spool._stage, frozen, data, handler, 'synthetic-db')
    assert operation_count(s) == 3
    with s.t.queue.connect() as db:
        db.execute("UPDATE rkb_control_operations SET outcome_state='DURABLE'")
    assert (await s.spool.get(old_key)).command.operation_key == old_key
    status = await call(s, book, 'status')
    assert status.next_action == 'continue_pages' and status.next_cursor == '4'
    accepted = await stage(s, book, batch(s, book, first=4, count=4))
    assert (accepted.state, accepted.next_action, accepted.next_cursor) == ('processing', 'continue_pages', '8')
    assert operation_count(s) == 4
    with s.t.queue.connect(write=False) as db:
        after = db.execute('SELECT operation_key,command_bytes,outcome_bytes,outcome_state,reserved_bytes '
                           'FROM rkb_control_operations ORDER BY sequence LIMIT 3').fetchall()
    assert [tuple(r) for r in after] == [tuple(r) for r in retained]


@pytest.mark.asyncio
@pytest.mark.parametrize('mixed',[False,True])
async def test_optional_semantic_rejection_allows_the_reported_next_new_page(native_intake,mixed):
    s=native_intake;book=await start(s)
    await stage(s,book,batch(s,book,first=0,count=4))
    await finish(s,book);await call(s,book,'status')
    await finish(s,book);await call(s,book,'status')
    rejected=await finish(s,book,status='rejected_precondition')
    status=await call(s,book,'status')
    assert status.next_cursor=='4'
    before=operation_count(s)
    if mixed:
        with pytest.raises(ToolError,match='native_stage_mixed_published_pages'):
            await stage(s,book,batch(s,book,first=3,count=2))
    assert operation_count(s)==before
    assert (await stage(s,book,batch(s,book,first=4,count=1))).state=='processing'
    command=await pending(s,book)
    assert command.command.route==STAGE_ROUTE
    assert json.loads(command.command.payload)['model_payload']['pages'][0]['physical_page_index']==4
    assert (await s.spool.get(rejected.command.operation_key)).apply_state=='REJECTED_PRECONDITION'


@pytest.mark.asyncio
async def test_status_surfaces_semantic_gaps_after_physical_eof_with_rejected_semantic_packet(native_intake,monkeypatch):
    import regional_knowledge.source_page_progress as progress

    s=native_intake;book=await start(s)
    await stage(s,book,batch(s,book,first=0,count=1))
    await finish(s,book);await call(s,book,'status')  # stage
    await finish(s,book);await call(s,book,'status')  # TEXT
    pending_semantic=await pending(s,book)
    batch_index=json.loads(pending_semantic.command.payload)['batch_index']
    await finish(s,book,status='rejected_precondition')

    page_count=s.originals.receipts[book.ingestion_id].page_count
    monkeypatch.setattr(progress,'read_publication_progress',
        lambda db,row:(set(range(page_count)),{batch_index}))
    monkeypatch.setattr(progress,'read_enrichment_gaps',lambda db,row:{0})

    before=operation_count(s)
    result=await call(s,book,'status')
    assert result.state=='needs_review'
    assert result.next_action=='continue_pages' and result.next_cursor=='0'
    assert operation_count(s)==before


@pytest.mark.asyncio
@pytest.mark.parametrize('authored_cursor',[None,'4'])
async def test_status_after_pause_returns_next_unaccepted_physical_page(native_intake,authored_cursor):
    s=native_intake
    book=await start(s)
    payload=batch(s,book,first=0,count=4)
    if authored_cursor is None:
        accepted=await stage(s,book,payload)
    else:
        from regional_knowledge.kaggle_import_contracts import TargetSourceImportInput
        research=TargetSourceImportInput.model_validate({'research':dict(state='pending',
            continuation=dict(tool='book_pages',arguments=dict(
                ingestion_id=book.ingestion_id,cursor=authored_cursor,batch_size=1)))})
        accepted=await call(s,book,'stage',payload=payload,source_import=research)
    assert (accepted.state,accepted.next_action,accepted.next_cursor)==('processing','continue_pages','4')
    for component in ('stage','text','semantic'):
        await finish(s,book)
        status=await call(s,book,'status')
    assert status.state=='staged' and status.next_action=='continue_pages'
    assert status.next_cursor=='4'  # APPLIED physical 0–3; resumed book_pages starts at 4
    count=operation_count(s)
    # A later fresh status must recover the same continuation from durable
    # stage/research data without stage replay or a new import.
    resumed=await call(s,book,'status')
    assert resumed.next_cursor=='4' and resumed.next_action=='continue_pages'
    assert operation_count(s)==count
    row=s.importer._row(s.principal.subject,book.ingestion_id)
    assert row['stage_json'] is None  # no second model payload table


@pytest.mark.asyncio
@pytest.mark.parametrize('operation', ['stage', 'duplicate', 'status'])
@pytest.mark.parametrize('revoked', [False, True])
async def test_publication_scan_keeps_other_api_work_running(native_intake, monkeypatch, operation, revoked):
    import regional_knowledge.source_page_progress as progress
    s = native_intake
    book = await start(s)
    payload = batch(s, book, count=1)
    await stage(s, book, payload)
    for _ in range(3):
        await finish(s, book)
        await call(s, book, 'status')
    before = operation_count(s)
    original = progress.publication_progress
    loop = asyncio.get_running_loop()
    observed = []

    async def revoke():
        token = await s.t.auth.provider.load_access_token(s.principal.access_token)
        await s.t.auth.provider.revoke_token(token)

    def scan(db, row, component="text"):
        # Model slow SQLite/JSON work while another API callback needs the loop.
        # An event handshake avoids relying on machine-speed timing thresholds.
        other_request = threading.Event()
        loop.call_soon_threadsafe(other_request.set)
        assert other_request.wait(1), 'publication scan blocked other API callbacks'
        observed.append(True)
        if revoked and len(observed) == 1:
            asyncio.run_coroutine_threadsafe(revoke(), loop).result(3)
        return original(db, row, component)

    monkeypatch.setattr(progress, 'publication_progress', scan)
    async def request():
        if operation == 'status':
            return await call(s, book, 'status')
        return await stage(s, book, payload if operation == 'duplicate' else batch(s, book, first=1, count=1))

    if revoked:
        with pytest.raises(ToolError) as error:
            await request()
        assert json.loads(str(error.value))['reason'] == 'access_denied'
        assert operation_count(s) == before and observed
        return
    result = await request()
    assert observed
    if operation == 'stage':
        assert result.state == 'processing' and operation_count(s) == before + 1
    else:
        assert result.state == 'staged' and result.next_cursor == '1'
        assert operation_count(s) == before

@pytest.mark.asyncio
async def test_published_text_overrules_stale_authored_cursor_and_rejects_changed_duplicate(native_intake):
    """The model once wrote cursor=0 even though pages 0–3 were TEXT APPLIED."""
    from regional_knowledge.kaggle_import_contracts import TargetSourceImportInput
    s=native_intake;book=await start(s);payload=batch(s,book,first=0,count=4)
    research=TargetSourceImportInput.model_validate({"research":dict(state="pending",
        continuation=dict(tool="book_pages",arguments=dict(
            ingestion_id=book.ingestion_id,cursor="0",batch_size=1)))})
    assert (await call(s,book,"stage",payload=payload,source_import=research)).state=="processing"
    for _ in range(3):
        await finish(s,book)
        await call(s,book,"status")
    resumed=await call(s,book,"status")
    assert resumed.next_cursor=="4", "the last authored 0 is already TEXT APPLIED"
    before=operation_count(s)
    changed=copy.deepcopy(payload)
    changed["pages"][0]["regions"][0]["source_text"]="Changed published synthetic page"
    changed["chunks"][0]["title"]="Changed published synthetic chunk"
    duplicate=await call(s,book,"stage",payload=changed,source_import=research)
    assert duplicate.state=="staged" and duplicate.next_cursor=="4"
    assert operation_count(s)==before
    assert state(s,book)["batch_count"]==1
    assert (await call(s,book,"status")).next_cursor=="4"
    assert operation_count(s)==before


@pytest.mark.asyncio
async def test_legacy_rejected_duplicate_of_published_pages_unblocks_fresh_page(native_intake,monkeypatch):
    """A historical stage APPLIED / TEXT REJECTED duplicate must not trap p4."""
    import regional_knowledge.source_page_progress as progress
    s=native_intake;book=await start(s)
    duplicate=batch(s,book,first=0,count=4)
    await stage(s,book,duplicate)
    for _ in range(3):
        await finish(s,book)
        await call(s,book,'status')
    assert (await call(s,book,'status')).next_cursor=='4'
    # Construct only the legacy duplicate via the actual journal, with the
    # prior guard disabled at this synthetic test seam (not production).
    original=progress.publication_progress
    legacy=copy.deepcopy(duplicate)
    legacy['pages'][0]['regions'][0]['source_text']='Historical duplicated page changed by a resumed model'
    monkeypatch.setattr(progress,'publication_progress',lambda *_:(set(),set()))
    try:
        assert (await stage(s,book,legacy)).state=='processing'
    finally:
        monkeypatch.setattr(progress,'publication_progress',original)
    await finish(s,book)                    # duplicate STAGE APPLIED
    await call(s,book,'status')
    rejected=await finish(s,book,status='rejected_precondition',
                          reason='native_source_packet_requires_review')
    old=await s.spool.get(rejected.command.operation_key)
    assert old.apply_state=='REJECTED_PRECONDITION'
    status=await call(s,book,'status')
    assert state(s,book)['rejected_batch_index']==1
    assert status.next_cursor=='4'       # not the rejected page 0
    before=operation_count(s)
    fresh=await stage(s,book,batch(s,book,first=4,count=1))
    assert fresh.state=='processing' and fresh.next_action=='wait'
    assert operation_count(s)==before+1
    new_stage=await pending(s,book)
    assert json.loads(new_stage.command.payload)['model_payload']['pages'][0]['physical_page_index']==4
    await finish(s,book)
    await call(s,book,'status')
    assert state(s,book)['rejected_batch_index'] is None
    assert (await s.spool.get(old.command.operation_key)).apply_state=='REJECTED_PRECONDITION'


@pytest.mark.asyncio
async def test_mixed_published_and_new_pages_require_explicit_new_packet(native_intake):
    s=native_intake;book=await start(s)
    await stage(s,book,batch(s,book,first=0,count=4))
    for _ in range(3):
        await finish(s,book)
        await call(s,book,'status')
    before=operation_count(s)
    with pytest.raises(ToolError,match='native_stage_mixed_published_pages'):
        await stage(s,book,batch(s,book,first=3,count=2))
    assert operation_count(s)==before
    assert (await stage(s,book,batch(s,book,first=4,count=1))).state=='processing'
    assert operation_count(s)==before+1


@pytest.mark.asyncio
async def test_applied_page_status_needs_no_second_original_head(native_intake, monkeypatch, caplog):
    s=native_intake
    book=await start(s)
    accepted=await stage(s,book,batch(s,book,first=0,count=4))
    assert (accepted.state,accepted.next_action,accepted.next_cursor)==('processing','continue_pages','4')
    for _ in range(3):
        await finish(s,book)
        await call(s,book,'status')

    verified_calls=[]
    async def unavailable_original_head(context, ingestion_id):
        verified_calls.append(ingestion_id)
        raise OriginalIntakeError('object_storage_head_unavailable')
    monkeypatch.setattr(s.originals,'verified',unavailable_original_head)
    before=operation_count(s)
    resumed=await call(s,book,'status')
    assert resumed.state=='staged' and resumed.next_action=='continue_pages'
    assert resumed.next_cursor=='4' and verified_calls==[]
    assert operation_count(s)==before
    # The actual page read must still prove the archived original.
    with pytest.raises(ToolError,match='native_original_page_unavailable'):
        await s.importer.book_pages(principal=s.principal,ingestion_id=book.ingestion_id,cursor='4')
    assert verified_calls==[book.ingestion_id]
    assert 'book_pages_original state=unavailable' in caplog.text
    assert 'reason=object_storage_head_unavailable' in caplog.text


@pytest.mark.asyncio
async def test_book_pages_returns_exact_verified_eof_and_rejects_larger_cursor(native_intake):
    import json
    from regional_knowledge.server import _book_page_tool_result

    s=native_intake;book=await start(s)
    page_count=s.originals.receipts[book.ingestion_id].page_count
    async def exact_eof(self,context,ingestion_id,cursor=None,batch_size=1,**kwargs):
        assert ingestion_id==book.ingestion_id and batch_size==1
        if cursor==str(page_count):
            return SimpleNamespace(pages=(),next_cursor=None)
        raise OriginalIntakeError('original_page_cursor_invalid')
    s.originals.pages=MethodType(exact_eof,s.originals)

    result=await s.importer.book_pages(principal=s.principal,ingestion_id=book.ingestion_id,
        cursor=str(page_count))
    assert result.pages==() and result.next_cursor is None
    wire=_book_page_tool_result(book.ingestion_id,result)
    manifest=json.loads(wire.content[0].text)
    assert manifest['source_eof'] is True and manifest['pages']==[] and manifest['next_cursor'] is None

    with pytest.raises(ToolError,match='invalid_original_page_request'):
        await s.importer.book_pages(principal=s.principal,ingestion_id=book.ingestion_id,
            cursor=str(page_count+1))


@pytest.mark.asyncio
async def test_resume_cursor_ignores_newer_stage_not_yet_applied(native_intake):
    s=native_intake
    book=await start(s)
    assert (await stage(s,book,batch(s,book,first=0,count=4))).state=='processing'
    for _ in range(3):
        await finish(s,book)
        await call(s,book,'status')
    assert (await call(s,book,'status')).next_cursor=='4'
    assert (await stage(s,book,batch(s,book,first=4,count=2))).state=='processing'
    row=s.importer._row(s.principal.subject,book.ingestion_id)
    async with s.importer._access(s.principal) as access:
        assert await s.importer.native_intake.applied_page_cursor(access,row)=='4'
    assert (await call(s,book,'status')).next_action=='wait'


@pytest.mark.asyncio
async def test_174_page_original_resumes_44_small_packets_without_dev_graph_or_vectors(native_intake):
    s = native_intake
    result = await start(s)
    assert s.originals.receipts[result.ingestion_id].page_count == 174
    previous, seen = ZERO_HASH, []
    for ordinal, first in enumerate(range(0,174,4)):
        payload = batch(s,result,first=first)
        assert 1 <= len(payload['pages']) <= 4
        assert (await stage(s,result,payload)).state == 'processing'
        entry = await pending(s,result)
        doc = json.loads(entry.command.payload)
        assert entry.command.route == STAGE_ROUTE
        assert (entry.command.schema_revision,entry.command.function_revision,entry.command.executor_revision) == ACTIVATION_REVISIONS.wire()
        assert doc['batch_index'] == ordinal and doc['previous_batch_sha256'] == previous
        assert doc['source']['metadata']['publication_year'] == 1901
        expected = copy.deepcopy(payload)
        for page in expected['pages']: page['source_unit_version'] = 1
        assert doc['model_payload'] == expected and doc['research']['state'] == 'pending'
        assert 'download_url' not in entry.command_bytes.decode() and 'private=fixture' not in entry.command_bytes.decode()
        previous = digest(entry.command.payload)
        seen.extend(p['physical_page_index'] for p in doc['model_payload']['pages'])
        await finish(s,result)
        assert (await call(s,result,'status')).state == 'processing'
        assert (await pending(s,result)).command.route=='source.batch.v1'
        await finish(s,result)
        assert (await call(s,result,'status')).state=='processing'
        assert json.loads((await pending(s,result)).command.payload)['component']=='semantic'
        await finish(s,result)
        assert (await call(s,result,'status')).state == 'staged'
        # An exact post-durability retry must not allocate batch ordinal+1.
        assert (await stage(s,result,payload)).state == 'staged'
        assert operation_count(s) == (ordinal+1)*3
        row = s.importer._row(s.principal.subject,result.ingestion_id)
        assert row['stage_json'] is None and row['semantic_json'] is None and row['native_proof_sha256'] is None
    assert seen == list(range(174)) and state(s,result)['batch_count'] == 44
    assert state(s,result)['last_batch_sha256'] == previous and not s.token_calls
    with s.t.queue.connect(write=False) as db:
        assert db.execute("SELECT count(*) FROM jobs WHERE kind<>'source_command'").fetchone()[0] == 0
        columns = {row[1] for row in db.execute('PRAGMA table_info(rkb_native_source_intake_state)')}
        assert not columns.intersection({'stage_json','semantic_json','model_payload','embedding','body'})
    assert len(s.originals.calls) == 1


@pytest.mark.asyncio
async def test_issued_native_page_without_model_sha_and_exact_replay(native_intake):
    s=native_intake; result=await start(s); payload=batch(s,result,count=1)
    issued_hash=payload['pages'][0].pop('source_image_receipt_sha256')
    assert (await stage(s,result,payload)).state=='processing'
    entry=await pending(s,result)
    frozen=entry.command_bytes; doc=json.loads(entry.command.payload)
    assert doc['model_payload']['pages'][0]['source_image_receipt_sha256']==issued_hash
    assert len(doc['issued_images_b64'])==1 and operation_count(s)==1
    assert (await stage(s,result,payload)).state=='processing'
    assert (await pending(s,result)).command_bytes==frozen
    guessed=copy.deepcopy(payload);guessed['pages'][0]['source_image_receipt_sha256']='0'*64
    assert (await stage(s,result,guessed)).state=='processing'
    assert (await pending(s,result)).command_bytes==frozen
    assert operation_count(s)==1
    await finish(s,result)
    assert (await call(s,result,'status')).state=='processing'
    assert (await s.spool.get(entry.command.operation_key)).command_bytes==frozen


@pytest.mark.asyncio
@pytest.mark.parametrize('case',['unissued','foreign_ingestion','forged_page_id'])
async def test_native_unissued_foreign_or_forged_page_denied_without_model_sha(native_intake,case):
    s=native_intake; result=await start(s); payload=batch(s,result,count=1)
    payload['pages'][0].pop('source_image_receipt_sha256')
    if case=='unissued':
        s.originals.issued.clear()
    elif case=='foreign_ingestion':
        (ingest,index,image_hash),value=s.originals.issued.popitem()
        s.originals.issued[('00000000-0000-0000-0000-000000000099',index,image_hash)]=value
    else:
        payload['pages'][0]['page_id']='00000000-0000-0000-0000-000000000099'
    with pytest.raises(ToolError):
        await stage(s,result,payload)
    assert operation_count(s)==0 and state(s,result)['pending_operation_key'] is None


@pytest.mark.asyncio
async def test_exact_pending_retry_preserves_request_and_rejects_changed_text(native_intake):
    s = native_intake; result = await start(s); payload = batch(s,result,count=1)
    await stage(s,result,payload)
    entry = await pending(s,result); exact = entry.command_bytes; request = entry.command.request_id
    for _ in range(2):
        assert (await stage(s,result,payload)).state == 'processing'
        assert (await pending(s,result)).command_bytes == exact
    changed = copy.deepcopy(payload)
    changed['pages'][0]['regions'][0]['source_text'] = 'Different model reading must be a later explicit batch.'
    with pytest.raises(ToolError,match='native_pending_payload_changed'):
        await stage(s,result,changed)
    assert operation_count(s) == 1 and (await pending(s,result)).command.request_id == request
    await finish(s,result); await call(s,result,'status')
    assert (await pending(s,result)).command.route=='source.batch.v1'
    await finish(s,result);await call(s,result,'status')
    await finish(s,result);await call(s,result,'status')
    before=operation_count(s)
    duplicate=await stage(s,result,changed)
    assert duplicate.state=='staged' and duplicate.next_cursor=='1'
    assert operation_count(s)==before  # Published page cannot be overwritten.
    await stage(s,result,batch(s,result,first=1,count=1))
    second = await pending(s,result)
    assert second.command.sequence == entry.command.sequence+3
    assert json.loads(second.command.payload)['previous_batch_sha256'] == digest(entry.command.payload)
    assert (await s.spool.get(entry.command.operation_key)).command_bytes == exact


@pytest.mark.asyncio
async def test_real_lost_acceptance_ack_keeps_unknown_key_then_read_only_reconciles(native_intake):
    s = native_intake; result = await start(s); payload = batch(s,result,count=1)
    s.store.fail_head_read_after_cas = True
    assert (await stage(s,result,payload)).state == 'processing'
    entry = await pending(s,result); exact = entry.command_bytes
    assert entry.seal_state == 'SENT_UNKNOWN' and entry.accepted is None
    assert (await call(s,result,'status')).state == 'processing'
    assert operation_count(s) == 1 and state(s,result)['batch_count'] == 0
    s.store.fail_head_read_after_cas = False
    s.store.read_failures.clear()
    writes = s.store.version
    assert (await call(s,result,'status')).state == 'processing'
    reconciled = await pending(s,result)
    assert reconciled.accepted is not None and reconciled.command_bytes == exact
    assert s.store.version == writes  # Locate existing head, not a new remote seal.
    assert operation_count(s) == 1 and state(s,result)['batch_count'] == 0
    with s.t.queue.connect(write=False) as db:
        assert db.execute("SELECT count(*) FROM jobs WHERE kind='source_command'").fetchone()[0] == 1


@pytest.mark.asyncio
async def test_packet_progress_and_reading_completion_keep_exact_durability_receipts(native_intake):
    s = native_intake; result = await start(s,page_count=1)
    await stage(s,result,batch(s,result,count=1))
    staged = await finish(s,result,publish=False)
    assert (await call(s,result,'status')).state == 'processing'
    assert state(s,result)['batch_count'] == 1 and operation_count(s) == 1
    assert (await s.spool.get(staged.command.operation_key)).outcome_state == 'NOT_SENT'
    await s.spool.publish_outcome(staged.command.operation_key,writer_generation='writer-1')
    assert (await call(s,result,'status')).state == 'processing'
    packet=await pending(s,result)
    assert packet.command.route=='source.batch.v1' and operation_count(s)==2
    await finish(s,result)
    assert (await call(s,result,'status')).state=='processing'
    assert json.loads((await pending(s,result)).command.payload)['component']=='semantic'
    await finish(s,result)
    assert (await call(s,result,'status')).state=='staged'
    assert state(s,result)['published_batch_count']==1
    research=s.importer._row(s.principal.subject,result.ingestion_id)['research_json']
    assert json.loads(research)['state']=='pending'
    assert (await call(s,result,'finalize')).state=='processing'
    completion=await pending(s,result)
    assert completion.command.route=='source.finish.v1'
    await finish(s,result,publish=False)
    # A native APPLIED reading completion is immediately usable; the cloud
    # Dataset receipt remains separately pending and never becomes fake Saved.
    completed=await call(s,result,'status')
    assert (completed.state,completed.next_action)==('finalized','done')
    assert s.importer._row(s.principal.subject,result.ingestion_id)['research_json']==research
    unpersisted=await s.spool.get(completion.command.operation_key)
    assert unpersisted.outcome_state == 'NOT_SENT' and unpersisted.remote_outcome is None
    await s.spool.publish_outcome(completion.command.operation_key,writer_generation='writer-1')
    durable=await s.spool.get(completion.command.operation_key)
    assert durable.outcome_state == 'DURABLE' and durable.remote_outcome is not None
    assert (await call(s,result,'status')).state == 'finalized'
    assert (await call(s,result,'finalize')).state == 'finalized'
    assert operation_count(s) == 4 and not s.token_calls


@pytest.mark.asyncio
async def test_start_same_file_retry_reuses_existing_acquisition(native_intake):
    s = native_intake
    async def acquiring(self, context, *, operation_id, source_id, ingestion_id, file, max_bytes):
        self.calls.append((ingestion_id,file.file_id))
        return OriginalIntakeStatus(ingestion_id,'pending',reason='original_acquisition_pending')
    s.originals.begin=MethodType(acquiring,s.originals)
    first = await start(s)
    assert first.state=='processing'
    assert (await start(s)).ingestion_id == first.ingestion_id
    assert len(s.originals.calls) == 2


@pytest.mark.asyncio
async def test_legacy_intake_status_requires_reimport_without_changing_accepted_command(native_intake):
    s = native_intake
    original = await start(s)
    await stage(s, original, batch(s, original, count=1))
    entry = await pending(s, original)
    frozen = entry.command_bytes
    count = operation_count(s)
    with s.t.queue.connect() as db:
        db.execute('UPDATE rkb_native_source_intake_state SET packet_mode=0 WHERE ingestion_id=?',
            (original.ingestion_id,))
        jobs = [dict(row) for row in db.execute('SELECT * FROM jobs ORDER BY id')]
    from regional_knowledge.kaggle_importer import KaggleSourceImporter
    s.importer = KaggleSourceImporter(s.startup, originals=s.originals, tokenizer=s.importer.tokenizer)
    s.startup.importer = s.importer
    replacement = await s.importer.book_ingest(command='start', principal=s.principal,
        file=ChatFile(file_id='synthetic-174-djvu', download_url='https://files.example.test/174.djvu',
            mime_type='image/vnd.djvu', file_name='synthetic-174.djvu'),
        payload=dict(title='Replacement title after retiring legacy intake'), source_import=options())
    assert replacement.ingestion_id != original.ingestion_id
    for _ in range(2):
        failed = await call(s, original, 'status')
        assert failed.state == 'failed' and failed.message == 'legacy_import_reimport_required'
        assert state(s, original)['rejected_reason'] == 'legacy_import_reimport_required'
        assert operation_count(s) == count
        retained = await s.spool.get(entry.command.operation_key)
        assert retained.command_bytes == frozen and retained.accepted == entry.accepted
        assert retained.apply_receipt == entry.apply_receipt
    with s.t.queue.connect(write=False) as db:
        assert [dict(row) for row in db.execute('SELECT * FROM jobs ORDER BY id')] == jobs
    assert s.importer._row(s.principal.subject, original.ingestion_id)['phase'] == 'failed'


@pytest.mark.asyncio
async def test_revocation_during_selected_image_read_prevents_spool_acceptance(native_intake):
    s = native_intake; result = await start(s); payload = batch(s,result,count=1)
    payload['pages'][0].pop('source_image_receipt_sha256')
    selected = s.originals.selected_image_receipts
    async def revoke(*args):
        values = await selected(*args)
        await s.t.auth.provider.revoke_token(await s.t.auth.provider.load_access_token(s.principal.access_token))
        return values
    s.originals.selected_image_receipts = revoke
    with pytest.raises(ToolError,match='access_denied'):
        await stage(s,result,payload)
    assert operation_count(s) == 0 and not s.store.objects
    assert state(s,result)['pending_operation_key'] is None


@pytest.mark.asyncio
async def test_unknown_status_retains_current_owner_output_fence(native_intake):
    s = native_intake; result = await start(s)
    await stage(s,result,batch(s,result,count=1))
    entry = await pending(s,result)
    await s.spool.mark_apply_sent(entry.command.operation_key)
    with capture_read_output() as outputs:
        value = await call(s,result,'status')
        assert value.state == 'processing' and len(outputs) == 1
    retained = outputs[0]
    assert retained.gate.issuance_current(retained.gated.ticket)
    await s.t.auth.provider.revoke_token(await s.t.auth.provider.load_access_token(s.principal.access_token))
    assert not retained.gate.issuance_current(retained.gated.ticket)
    with pytest.raises(PermissionError):
        await retained.gate.refresh(retained.gated)
    retained.release()
    with pytest.raises(ToolError,match='access_denied'):
        await call(s,result,'status')
    assert operation_count(s) == 1 and (await pending(s,result)).command_bytes == entry.command_bytes


@pytest.mark.asyncio
@pytest.mark.parametrize('domain',['case','story_access','source_import','geo_manifest','native_stage'])
@pytest.mark.parametrize('phase',['accepted','applied','rejected_precondition','apply_unknown','outcome_unknown','unaccepted'])
async def test_verified_foreign_terminal_domain_does_not_hold_ordinary_book_stage(native_intake,domain,phase):
    """Real exact receipt/seal/owner/history gate, never a synthetic success flag."""
    s=native_intake;book=await start(s);pages=batch(s,book,count=1)
    actor=s.t.auth.p.owner.subject
    foreign_source='00000000-0000-0000-0000-000000000005'
    if domain=='case':
        from regional_knowledge.disagreement_native import CASE_EDIT,case_handler,resolved_case_command
        from test_disagreement_native import CASE,create
        handler=case_handler(CASE_EDIT,check_sha256='c'*64,apply_sha256='d'*64)
        command=resolved_case_command(sequence=1,operation_key='foreign-case-before-book-stage',
            request_id='foreign-case-request',person_id=actor,logical_time='2026-10-24T00:00:00Z',
            case_id=CASE,object_id=CASE,action='create',command=create(),
            source_dependencies=[],attribution=dict(person_id=actor,recorded_by=actor,
                route='owner',link_id=None,link_revision=None,human_reading_confirmed=False))
    elif domain=='story_access':
        from regional_knowledge.story_editorial import STORY_ACCESS,editorial_handler,resolved_story_access_command
        handler=editorial_handler(route=STORY_ACCESS,check_sha256='c'*64,apply_sha256='d'*64)
        command=resolved_story_access_command(sequence=1,operation_key='foreign-story-access-before-book-stage',
            request_id='foreign-story-access-request',person_id=actor,logical_time='2026-10-24T00:00:00Z',
            source_id=foreign_source,story_id='00000000-0000-0000-0000-000000000006',
            expected_revision=1,source_revision=1,eligibility_revision=1,
            grantee_user_id=actor,capability='viewer')
    elif domain=='source_import':
        from regional_knowledge.source_import import source_import_handler
        from test_source_import import VERSIONS,resolved
        handler=source_import_handler(revisions=VERSIONS,check_sha256='c'*64,apply_sha256='d'*64)
        command=resolved(sequence=1,operation_key='foreign-import-before-book-stage',
            request_id='foreign-import-request',person_id=actor,source_id=foreign_source)
    elif domain=='native_stage':
        from test_native_intake_history import commands
        command=commands(actor)[0]
        handler=s.spool.registry.resolve(command)
        assert json.loads(command.payload)['ingestion_id']!=book.ingestion_id
    else:
        from regional_knowledge.geo_manifest_commands import GEO_REVISIONS,GEO_MANIFEST_INSTALL,geo_manifest_handler
        from regional_knowledge.recovery_journal import ExactCommand
        handler=geo_manifest_handler(revisions=GEO_REVISIONS,check_sha256='c'*64,apply_sha256='d'*64)
        command=ExactCommand(sequence=1,operation_key='foreign-geo-before-book-stage',
            request_id='foreign-geo-request',person_id=actor,route=GEO_MANIFEST_INSTALL,
            logical_time='2026-10-24T00:00:00Z',
            schema_revision=GEO_REVISIONS.schema,function_revision=GEO_REVISIONS.function,
            executor_revision=GEO_REVISIONS.executor,
            ids={'manifest_id':'a'*64},
            expected_revisions=dict(manifest_state='staging',manifest_index_sha256='b'*64,
                installer_person_id=actor),
            payload=canonical(dict(codec='rkb.geo-manifest-command.v1',action='activate')))

    if domain!='native_stage':
        s.spool.registry=HandlerRegistry([*s.spool.registry.handlers.values(),handler])
    frozen,data,handler=s.spool._validate(command,'synthetic-db')
    assert s.spool._resource_key(command,handler.dependency)!=book.document_id
    await s.spool._write(s.spool._stage,frozen,data,handler,'synthetic-db')
    if phase!='unaccepted':
        await s.spool.seal(s.t.auth.p.admin,command.operation_key,
            predecessor=None,writer_generation='writer-1')
    if phase in ('applied','rejected_precondition','outcome_unknown'):
        raw=canonical(dict(verified_domain=domain))
        status='applied' if phase=='outcome_unknown' else phase
        receipt=ApplyReceipt('synthetic-db',command.operation_key,command.sequence,
            digest(data),status,raw,digest(raw),False)
        await s.spool.record_apply(command.operation_key,receipt)
    elif phase=='apply_unknown':
        await s.spool.mark_apply_sent(command.operation_key)
    if phase=='outcome_unknown':
        await s.spool._write(s.spool._outcome_sent,command.operation_key)

    binding=s.startup.binding
    s.startup.coverage=await s.spool.dataset_cursor(binding,control=dict(sequence=0,heads=[]),
        current=lambda candidate:candidate==binding)
    scope=await s.spool.scope_state()
    old=await s.spool.get(command.operation_key)
    assert scope['pending'] and old.outcome_state!='DURABLE' and old.remote_outcome is None
    if phase!='unaccepted':
        assert scope['accepted_sequence']==1
        assert s.startup.coverage.applied_sequence==(1 if phase in ('applied','rejected_precondition','outcome_unknown') else 0)
        assert old.accepted is not None
        assert (old.apply_receipt is None)==(phase in ('accepted','apply_unknown'))
        assert old.command_bytes==command.encode()
        result=await stage(s,book,pages)
        assert result.state=='processing'
        next_entry=await pending(s,book)
        assert next_entry.command.sequence==2 and next_entry.command.route==STAGE_ROUTE
        assert (await s.spool.get(command.operation_key)).command_bytes==command.encode()
        assert (await s.spool.get(command.operation_key)).outcome_state==('SENT_UNKNOWN' if phase=='outcome_unknown' else 'NOT_SENT')
    else:
        with pytest.raises(ToolError,match='prior_write_pending'):
            await stage(s,book,pages)
        assert operation_count(s)==1


@pytest.mark.asyncio
async def test_own_terminal_source_never_borrows_another_actor_or_ingestion(native_intake):
    s=native_intake;book=await start(s);payload=batch(s,book,count=1)
    assert (await stage(s,book,payload)).state=='processing'
    own=await pending(s,book)
    binding=s.startup.binding
    access=SimpleNamespace(binding=binding)
    native=s.importer.native_intake
    row=s.importer._row(s.principal.subject,book.ingestion_id)
    s.startup.coverage=await s.spool.dataset_cursor(binding,control=dict(sequence=0,heads=[]),
        current=lambda candidate:candidate==binding)
    scope=await s.spool.scope_state()
    assert not native._inactive_prefix_current(access,row,scope)  # unapplied, not a safe terminal
    await finish(s,book,publish=False)
    s.startup.coverage=await s.spool.dataset_cursor(binding,control=dict(sequence=0,heads=[]),
        current=lambda candidate:candidate==binding)
    scope=await s.spool.scope_state()
    assert scope['accepted_sequence']==scope['sequence']==s.startup.coverage.applied_sequence==1
    assert native._inactive_prefix_current(access,row,scope)  # unchanged owned ingestion
    foreign_actor=dict(row,person_id='00000000-0000-0000-0000-000000000099')
    other_ingestion=dict(row,ingestion_id='00000000-0000-0000-0000-000000000098')
    assert not native._inactive_prefix_current(access,foreign_actor,scope)
    assert not native._inactive_prefix_current(access,other_ingestion,scope)
    assert (await s.spool.get(own.command.operation_key)).command_bytes==own.command_bytes
    assert (await s.spool.get(own.command.operation_key)).outcome_state=='NOT_SENT'


@pytest.mark.asyncio
async def test_history_or_geo_loss_prevents_new_batch_without_rewriting_pending(native_intake):
    s = native_intake; result = await start(s); payload = batch(s,result,count=1)
    s.geo_state['current'] = False
    with pytest.raises(ToolError,match='source_history_unavailable'):
        await stage(s,result,payload)
    assert operation_count(s) == 0
    s.geo_state['current'] = True
    await stage(s,result,payload)
    entry = await pending(s,result)
    s.geo_state['current'] = False
    assert (await call(s,result,'status')).state == 'processing'
    assert (await pending(s,result)).command_bytes == entry.command_bytes and operation_count(s) == 1


@pytest.mark.asyncio
async def test_registered_book_tool_explains_source_global_graph_identity(native_intake):
    from regional_knowledge.server import build_server
    server=build_server(target_startup=native_intake.startup)
    declarations={tool.name:tool for tool in await server.list_tools()}
    description=declarations['book_ingest'].description
    assert 'source-global identities' in description
    assert 'same-kind identity' in description


@pytest.mark.asyncio
async def test_mcp_inline_stage_omits_absent_graph_and_rejects_malformed_graph(native_intake, monkeypatch):
    """MCP serialization must preserve the native schema14 optional-graph contract."""
    from starlette.requests import Request
    from pydantic import ValidationError

    from regional_knowledge.server import build_server
    from regional_knowledge.read_issuance import _SCOPE_KEY
    from regional_knowledge.source_stage import validate_stage_payload

    s = native_intake
    result = await start(s)
    payload = batch(s, result, count=1)
    monkeypatch.setattr("regional_knowledge.server._principal", lambda: s.principal)
    server = build_server(target_startup=s.startup)

    async def mcp_stage(**fields):
        request = Request({
            "type": "http", "method": "POST", "path": "/mcp", "headers": [],
            "app": SimpleNamespace(state=SimpleNamespace()), "state": {},
        })
        context = SimpleNamespace(request_context=SimpleNamespace(
            request=request, request_id="inline-graph-regression"))
        args = dict(command="stage", ingestion_id=result.ingestion_id,
            pages=payload["pages"], chunks=payload["chunks"],
            source_import=options(research=True, ingestion_id=result.ingestion_id,
                state="pending").model_dump(mode="json"), **fields)
        try:
            return await server.call_tool("book_ingest", args, context)
        finally:
            retained = request.scope.pop(_SCOPE_KEY, None)
            if retained:
                retained[1].release()

    # An explicitly malformed graph is rejected at the real typed MCP boundary.
    with pytest.raises((ToolError, ValidationError)):
        await mcp_stage(entity_candidates={"entities": "not-a-list"})
    assert operation_count(s) == 0

    # Absence means omission, not JSON null: actual native stage accepts the
    # retained model payload and source_stage validates the accepted envelope.
    await mcp_stage()
    entry = await pending(s, result)
    assert entry.command.route == STAGE_ROUTE
    stage_document = validate_stage_payload(entry.command.payload, source_id=result.document_id)
    assert "entity_candidates" not in stage_document["model_payload"]
    assert stage_document["model_payload"]["pages"] == [
        StagePageInput.model_validate({**page, "source_unit_version": 1}).model_dump(mode="json", exclude_none=True)
        for page in payload["pages"]
    ]
    assert stage_document["model_payload"]["chunks"] == [
        StageChunkInput.model_validate(chunk).model_dump(mode="json", exclude_none=True)
        for chunk in payload["chunks"]
    ]
    assert operation_count(s) == 1


@pytest.mark.asyncio
async def test_native_same_packet_entity_key_evidence_is_projected(native_intake, monkeypatch):
    from regional_knowledge.kaggle_source_materializer import NativeSourceCompiler
    from regional_knowledge.source_stage import validate_stage_payload
    from regional_knowledge.kaggle_source_graph_read import SourceGraphReadRequest, execute_source_graph_read
    from regional_knowledge.kaggle_domain_bindings import DOMAIN_REVISIONS
    from test_kaggle_fact_read import Native
    from regional_knowledge.server import build_server
    from regional_knowledge.read_issuance import _SCOPE_KEY
    from starlette.requests import Request

    s = native_intake
    book = await start(s)
    payload = batch(s, book, count=1)
    page = payload["pages"][0]
    passage = payload["chunks"][0]
    payload["entity_candidates"] = {"entities": [{
        "key": "synthetic-person", "kind": "person",
        "canonical_label": "Synthetic", "exact_source_spelling": "Synthetic",
        "evidence": {"page_id": page["page_id"], "region_key": "body",
                     "chunk_key": passage["chunk_key"]},
    }]}
    monkeypatch.setattr("regional_knowledge.server._principal", lambda: s.principal)
    request = Request({"type": "http", "method": "POST", "path": "/mcp",
        "headers": [], "app": SimpleNamespace(state=SimpleNamespace()), "state": {}})
    context = SimpleNamespace(request_context=SimpleNamespace(
        request=request, request_id="entity-same-packet"))
    try:
        await build_server(target_startup=s.startup).call_tool("book_ingest", {
            "command": "stage", "ingestion_id": book.ingestion_id,
            "pages": payload["pages"], "chunks": payload["chunks"],
            "entity_candidates": payload["entity_candidates"],
            "source_import": options(research=True, ingestion_id=book.ingestion_id,
                state="pending").model_dump(mode="json"),
        }, context)
    finally:
        retained = request.scope.pop(_SCOPE_KEY, None)
        if retained:
            retained[1].release()
    entry = await pending(s, book)
    stored = validate_stage_payload(entry.command.payload, source_id=book.document_id)
    proof = stored["model_payload"]["entity_candidates"]["entities"][0]["evidence"]
    assert proof["chunk_id"] == str(uuid5(UUID(book.document_id), "chunk:1:" + passage["chunk_key"]))
    assert proof["region_id"] == str(uuid5(UUID(page["page_id"]), "region:body"))
    assert "chunk_key" not in proof and "region_key" not in proof
    async def count(text):
        return len(text.split()) + 2
    projection, _ = await NativeSourceCompiler(count=count, current=lambda: True).compile_batch(
        [entry.command.payload], batch_index=0, source_id=book.document_id,
        person_id=s.principal.subject, last_batch_sha256=digest(entry.command.payload))
    entity = projection["source_graph"]["entities"][0]
    assert entity["key"] == "synthetic-person"
    # The existing entity_list read adapter consumes this exact native projection.
    reader = Native([(UUID(book.document_id), 1, 1, entity["key"], entity,
        page["regions"][0]["source_text"], "Synthetic source")],
        revision=(DOMAIN_REVISIONS.schema, DOMAIN_REVISIONS.function))
    query = SourceGraphReadRequest.model_validate(dict(
        request_id="same-packet-list", connection_generation=2, turn_generation=3,
        action="list", source_id=book.document_id, entity_id=None, limit=3,
        min_data_seq=0, deadline_ms=2000, compute_claim="same-packet-entity-list",
        actor=dict(person_id=s.principal.subject, audience="personal",
            auth_epoch=1, visibility_epoch=4)))
    listed = await execute_source_graph_read(query, acquire=reader.acquire)
    assert listed.status == "ok"
    assert [item["data"]["key"] for item in listed.records] == ["synthetic-person"]


@pytest.mark.asyncio
@pytest.mark.parametrize('correction,reason',[
    ({'expected_revision':2,'title':'Private synthetic catalog correction'},
     'catalog_update_expected_revision_1_required'),
    ({'expected_revision':1,'title':'Private synthetic catalog correction',
      'catalog':{'kind':'book','cover_page':0,'cover_kind':'cover'}},
     'catalog_update_catalog_kind_requires_registration'),
])
async def test_mcp_catalog_correction_keeps_controlled_cause_without_private_input(
        native_intake,monkeypatch,correction,reason):
    from regional_knowledge.server import build_server
    s=native_intake
    book=await start(s)
    monkeypatch.setattr('regional_knowledge.server._principal',lambda:s.principal)
    server=build_server(target_startup=s.startup)
    with pytest.raises(ToolError) as caught:
        await server._tool_manager.call_tool('book_ingest',dict(command='stage',
            ingestion_id=book.ingestion_id,metadata={'catalog_update':correction}),None)
    diagnostic=json.loads(str(caught.value).removeprefix('Error executing tool book_ingest: '))
    assert diagnostic['status']=='invalid_query' and diagnostic['reason']==reason
    assert diagnostic['error_class']=='domain'
    assert 'Private synthetic catalog correction' not in str(caught.value)
    assert operation_count(s)==0


@pytest.mark.asyncio
@pytest.mark.parametrize('location', ['entity', 'alias', 'relation'])
async def test_mcp_entity_evidence_error_keeps_packet_path(native_intake, monkeypatch, caplog, location):
    from regional_knowledge.server import build_server
    s = native_intake
    book = await start(s)
    payload = batch(s, book, count=1)
    good = dict(page_id=payload['pages'][0]['page_id'], region_key='body', chunk_key='page-0')
    bad = {key: value for key, value in good.items() if key != 'chunk_key'}
    bad['exact_quote'] = 'PRIVATE_QUOTE_DO_NOT_RETURN'
    node = dict(key='person', kind='person', canonical_label='Synthetic',
                exact_source_spelling='Synthetic', evidence=good)
    graph = dict(entities=[node], relations=[])
    if location == 'entity':
        node['evidence'] = bad
        path = 'entity_candidates.entities.0.evidence'
    elif location == 'alias':
        node['aliases'] = [dict(value='Synthetic alias', evidence=bad)]
        path = 'entity_candidates.entities.0.aliases.0.evidence'
    else:
        graph['entities'].append(dict(key='organization', kind='organization',
            canonical_label='Synthetic organization', exact_source_spelling='Synthetic organization', evidence=good))
        graph['relations'] = [dict(source_key='person', target_key='organization',
                                   kind='affiliated_with', evidence=[bad])]
        path = 'entity_candidates.relations.0.evidence.0'
    payload['entity_candidates'] = graph
    monkeypatch.setattr('regional_knowledge.server._principal', lambda: s.principal)
    server = build_server(target_startup=s.startup)
    with pytest.raises(ToolError) as caught:
        await server._tool_manager.call_tool('book_ingest', dict(
            command='stage', ingestion_id=book.ingestion_id,
            source_import=options(research=True, ingestion_id=book.ingestion_id, state='pending').model_dump(mode='json'),
            **payload), None)
    diagnostic = json.loads(str(caught.value).removeprefix('Error executing tool book_ingest: '))
    assert diagnostic['reason'] == 'invalid_small_source_input'
    assert diagnostic['field_path'] == path
    assert 'PRIVATE_QUOTE_DO_NOT_RETURN' not in str(caught.value) + caplog.text
    assert operation_count(s) == 0
    bad['chunk_key'] = good['chunk_key']
    bad.pop('exact_quote')
    await server._tool_manager.call_tool('book_ingest', dict(
        command='stage', ingestion_id=book.ingestion_id,
            source_import=options(research=True, ingestion_id=book.ingestion_id, state='pending').model_dump(mode='json'),
            **payload), None)
    assert operation_count(s) == 1


@pytest.mark.asyncio
async def test_native_invalid_entity_field_is_named_without_source_text(native_intake, caplog):
    s = native_intake
    book = await start(s)
    payload = batch(s, book, count=1)
    payload["entity_candidates"] = {"entities": [{
        "key": "person", "kind": "person", "canonical_label": "Synthetic",
        "exact_source_spelling": "Synthetic",
        "evidence": {"page_id": payload["pages"][0]["page_id"],
                     "region_key": "private source contents? 123", "chunk_key": "page-0"},
    }]}
    with pytest.raises(ToolError) as caught:
        await stage(s, book, payload)
    diagnostic = json.loads(str(caught.value))
    assert diagnostic["reason"] == "invalid_small_source_input"
    assert diagnostic["exception_class"] == "ValidationError"
    assert diagnostic["field_path"] == "entity_candidates.entities.0.evidence.region_key"
    assert "private source contents" not in caplog.text
    assert caplog.text.count("book_ingest_invalid_input exception_class=ValidationError field_path=entity_candidates.entities.0.evidence.region_key") == 1
    assert operation_count(s) == 0


@pytest.mark.asyncio
@pytest.mark.parametrize('invalid_note', [None, 'PRIVATE_REVIEW_NOTE_DO_NOT_LOG' * 30, 'bad\x00note'])
async def test_invalid_source_review_note_logs_safe_caller_and_ingestion(native_intake, caplog, invalid_note):
    s = native_intake
    book = await start(s)
    payload = batch(s, book, first=40, count=1)
    payload['pages'][0]['source_review_note'] = invalid_note
    with pytest.raises(ToolError) as caught:
        await stage(s, book, payload)
    diagnostic = json.loads(str(caught.value))
    assert diagnostic['reason'] == 'invalid_small_source_input'
    assert diagnostic['field_path'] == 'pages.0.source_review_note'
    assert diagnostic['validation_type'] == 'value_error'
    assert 'ingestion_id=' + book.ingestion_id in caplog.text
    assert 'PRIVATE_REVIEW_NOTE_DO_NOT_LOG' not in caplog.text + str(caught.value)
    assert operation_count(s) == 0
    payload['pages'][0]['source_review_note'] = 'Visually reviewed original page.'
    await stage(s, book, payload)
    assert operation_count(s) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('field', ['page_id', 'source_material'])
async def test_mcp_page_provenance_error_identifies_field_without_input(native_intake, monkeypatch, caplog, field):
    from regional_knowledge.server import build_server
    s = native_intake
    book = await start(s)
    payload = batch(s, book, count=1)
    page = payload['pages'][0]
    correct = page[field]
    page[field] = 'PRIVATE_PROVENANCE_VALUE_DO_NOT_RETURN'
    async def synthetic_stage_file(backend, principal, ingestion_id, file):
        assert principal == s.principal and ingestion_id == book.ingestion_id
        return payload, 'a' * 64
    monkeypatch.setattr('regional_knowledge.stage_file.read_stage_file', synthetic_stage_file)
    monkeypatch.setattr('regional_knowledge.server._principal', lambda: s.principal)
    server = build_server(target_startup=s.startup)
    arguments = dict(command='stage', ingestion_id=book.ingestion_id,
        source_import=options(research=True, ingestion_id=book.ingestion_id, state='pending').model_dump(mode='json'),
        file=dict(file_id='synthetic-stage', download_url='https://files.example.test/stage.json',
            mime_type='application/json', file_name='stage.json'))
    with pytest.raises(ToolError) as caught:
        await server._tool_manager.call_tool('book_ingest', arguments, None)
    detail = json.loads(str(caught.value).removeprefix('Error executing tool book_ingest: '))
    assert detail['field_path'] == 'pages.0.' + field
    assert detail['error_class'] == 'domain'
    assert 'validation_type=value_error' in caplog.text
    assert 'PRIVATE_PROVENANCE_VALUE_DO_NOT_RETURN' not in str(caught.value) + caplog.text
    assert operation_count(s) == 0
    page[field] = correct
    await server._tool_manager.call_tool('book_ingest', arguments, None)
    assert operation_count(s) == 1


@pytest.mark.asyncio
async def test_status_releases_verified_upload_and_current_file_dedup_survives_other_book(native_intake):
    s=native_intake
    first=await start(s,file_id='first-upload')
    row=s.importer._row(s.principal.subject,first.ingestion_id)
    # Crash seam: receipt was persisted before its acquiring -> staging save.
    s.importer._save(row,phase='acquiring')
    initial=await call(s,first,'status')
    assert initial.source_archive_status=='verified' and initial.next_cursor is None
    assert s.importer._row(s.principal.subject,first.ingestion_id)['phase']=='staging'
    second=await start(s,file_id='second-upload')
    assert second.ingestion_id!=first.ingestion_id
    repeated=await start(s,file_id='first-upload')
    assert (repeated.ingestion_id,repeated.document_id)==(first.ingestion_id,first.document_id)
    assert s.importer._row(s.principal.subject,second.ingestion_id)['phase']=='staging'


@pytest.mark.asyncio
@pytest.mark.parametrize('component',['text','semantic'])
@pytest.mark.parametrize('legacy_unmarked',[False,True])
async def test_exact_packet_can_retry_after_terminal_rejection_only(native_intake,component,legacy_unmarked,monkeypatch):
    s=native_intake;book=await start(s);payload=batch(s,book,count=1)
    import regional_knowledge.kaggle_native_source_bindings as bindings
    original_builder = bindings.resolved_native_stage_command
    def historical_builder(**values):
        values['payload'] = copy.deepcopy(values['payload'])
        for page in values['payload']['model_payload']['pages']: page.pop('source_unit_version', None)
        return original_builder(**values)
    # Build historical bytes at the real command boundary, never rewrite accepted rows.
    with monkeypatch.context() as historical:
        if legacy_unmarked:
            historical.setattr(bindings, 'resolved_native_stage_command', historical_builder)
        assert (await stage(s,book,payload)).state=='processing'
    first_stage = await pending(s,book)
    first_document = json.loads(first_stage.command.payload)
    await finish(s,book)
    assert (await call(s,book,'status')).state=='processing'
    if component=='semantic':
        await finish(s,book)
        assert (await call(s,book,'status')).state=='processing'
    rejected=await finish(s,book,status='rejected_precondition')
    assert (await call(s,book,'status')).state=='staged'
    assert state(s,book)['rejected_batch_index']==0
    before=operation_count(s)
    # Identical model input now asks for a real retry, not the old rejection.
    assert (await stage(s,book,payload)).state=='processing'
    retry=await pending(s,book)
    assert retry.command.route==STAGE_ROUTE
    assert retry.command.sequence==rejected.command.sequence+1
    assert retry.command.operation_key!=rejected.command.operation_key
    retry_document = json.loads(retry.command.payload)
    expected_model = copy.deepcopy(first_document['model_payload'])
    assert expected_model['pages'][0].get('source_unit_version') == (None if legacy_unmarked else 1)
    for page in expected_model['pages']: page['source_unit_version'] = 1
    assert retry_document['model_payload'] == expected_model
    assert retry_document['batch_index'] == first_document['batch_index'] + 1
    assert retry_document['previous_batch_sha256'] == digest(first_stage.command.payload)
    assert payload['pages'][0].get('source_unit_version') is None
    assert (await s.spool.get(first_stage.command.operation_key)).command_bytes == first_stage.command_bytes
    assert operation_count(s)==before+1
    old=await s.spool.get(rejected.command.operation_key)
    assert old.command_bytes==rejected.command_bytes and old.apply_state=='REJECTED_PRECONDITION'
    for _ in range(3):
        await finish(s,book)
        result=await call(s,book,'status')
    assert result.state=='staged' and state(s,book)['rejected_batch_index'] is None
    after=operation_count(s)
    assert (await stage(s,book,payload)).state=='staged'
    assert operation_count(s)==after  # Success/lost-ACK retries still deduplicate.


@pytest.mark.asyncio
async def test_rejected_packet_reports_short_reason_and_first_physical_page(native_intake):
    s=native_intake;book=await start(s)
    assert (await stage(s,book,batch(s,book,first=58,count=1))).state=='processing'
    for _ in range(3):
        await finish(s,book)
        await call(s,book,'status')
    payload=batch(s,book,first=59,count=2)
    assert (await stage(s,book,payload)).state=='processing'
    # Live Albinus p60: the stage APPLIED, then the packet's text phase rejected.
    await finish(s,book)
    await call(s,book,'status')
    await finish(s,book,status='rejected_precondition',reason='native_source_invalid_span')
    result=await call(s,book,'status')
    assert (result.state,result.next_action,result.next_cursor)==('staged','continue_pages','59')
    assert result.warnings==['native_source_invalid_span']
    assert result.message.startswith('native_source_invalid_span:')
    assert payload['pages'][0]['regions'][0]['source_text'] not in result.message


@pytest.mark.asyncio
@pytest.mark.parametrize('previous_applied',[False,True])
async def test_next_stage_before_semantic_still_enriches_every_batch(native_intake,previous_applied):
    """A model that moves to the next pages right after its text is published
    must not lose the earlier packet's entities/stories (semantic component)."""
    s = native_intake; result = await start(s)
    issued = []
    async def drain():
        while True:
            entry = await pending(s,result) if state(s,result)['pending_operation_key'] else None
            if entry is None:
                return
            if entry.command.route == 'source.batch.v1':
                doc = json.loads(entry.command.payload)
                issued.append((doc['batch_index'],doc['component']))
            await finish(s,result)
            await call(s,result,'status')
    first = batch(s,result,first=0)
    await stage(s,result,first)
    await finish(s,result)
    await call(s,result,'status')
    entry = await pending(s,result)
    assert json.loads(entry.command.payload)['component'] == 'text'
    issued.append((0,'text'))
    duplicate = await stage(s,result,first)
    assert duplicate.state == 'processing' and duplicate.warnings == []
    assert 'not accepted' not in duplicate.message
    if previous_applied:
        await finish(s,result)
    # The model does not wait for enrichment of batch 0: told to wait and resend.
    second = batch(s,result,first=4)
    early = await stage(s,result,second)
    assert early.state == 'processing' and early.warnings == ['previous_packet_applying']
    assert 'not accepted' in early.message and 'resend this same stage' in early.message
    assert state(s,result)['batch_count'] == 1
    await drain()
    assert (await stage(s,result,second)).state == 'processing'
    await drain()
    await stage(s,result,batch(s,result,first=8))
    await drain()
    assert {(i,c) for i in range(3) for c in ('text','semantic')} <= set(issued), issued
    assert state(s,result)['enriched_batch_count'] == state(s,result)['batch_count'] == 3


@pytest.mark.asyncio
@pytest.mark.parametrize('component',['text','stage'])
async def test_rejected_page_refuses_advancement_but_corrected_page_can_continue(native_intake,component):
    s=native_intake
    book=await start(s)
    if component=='stage':
        await stage(s,book,batch(s,book,first=58,count=1))
        for _ in range(3):
            await finish(s,book)
            await call(s,book,'status')
    await stage(s,book,batch(s,book,first=59,count=1))
    if component=='text':
        await finish(s,book)
        await call(s,book,'status')
    reason='complete_native_input_exceeds_512_tokens'
    await finish(s,book,status='rejected_precondition',reason=reason)
    rejected=await call(s,book,'status')
    assert rejected.next_cursor=='59' and rejected.warnings==[reason]
    before=operation_count(s)
    refused=await stage(s,book,batch(s,book,first=60,count=1))
    assert refused.next_cursor=='59' and refused.warnings==[reason]
    assert operation_count(s)==before
    corrected=await stage(s,book,batch(s,book,first=59,count=1))
    assert corrected.state=='processing' and operation_count(s)==before+1
    corrected_entry=await pending(s,book)
    assert corrected_entry.command.route==STAGE_ROUTE
    assert json.loads(corrected_entry.command.payload)['model_payload']['pages'][0]['physical_page_index']==59
    for _ in range(3):
        await finish(s,book)
        await call(s,book,'status')
    assert state(s,book)['rejected_batch_index'] is None
    advanced=await stage(s,book,batch(s,book,first=60,count=1))
    assert advanced.next_action=='continue_pages' and advanced.next_cursor=='61'



@pytest.mark.asyncio
async def test_unpublished_rejected_page_four_stays_retry_cursor(native_intake):
    s=native_intake;book=await start(s)
    await stage(s,book,batch(s,book,first=4,count=1))
    await finish(s,book)
    await call(s,book,'status')
    await finish(s,book,status='rejected_precondition',reason='native_source_packet_requires_review')
    rejected=await call(s,book,'status')
    assert rejected.next_cursor=='4'
    count=operation_count(s)
    refused=await stage(s,book,batch(s,book,first=5,count=1))
    assert refused.next_cursor=='4' and operation_count(s)==count
    assert (await stage(s,book,batch(s,book,first=4,count=1))).state=='processing'
    assert operation_count(s)==count+1


@pytest.mark.asyncio
@pytest.mark.parametrize('postgres',[False,True])
@pytest.mark.parametrize('masked',[False,True])
@pytest.mark.parametrize('masked_reason',['native_source_packet_input_invalid','accepted_native_materializer_unavailable'])
async def test_masked_packet_rejection_logs_origin_and_retains_safe_diagnostic(native_intake,monkeypatch,caplog,postgres,masked,masked_reason):
    from contextlib import asynccontextmanager
    import logging
    import regional_knowledge.kaggle_apply as apply_module
    from regional_knowledge.kaggle_source_commands import WorkerSourceExecutor,decode_receipt,seal_wire
    from regional_knowledge.kaggle_source_materializer import SourceMaterializationRejected
    from test_kaggle_pg_search import FixtureConnection
    s=native_intake;book=await start(s)
    await stage(s,book,batch(s,book,first=17,count=1))
    await finish(s,book)
    await call(s,book,'status')
    entry=await pending(s,book);command=entry.command
    assert command.route=='source.batch.v1'
    class NativeConnection(FixtureConnection):
        async def execute(self,statement,params=()):
            await super().execute(statement,params)
            return self
        async def fetchone(self):return (entry.database_generation,'writer-1',command.sequence-1)
    @asynccontextmanager
    async def acquire():yield NativeConnection()
    async def trusted_catalog(*args,**kwargs):pass  # Synthetic verified SQL catalog only.
    monkeypatch.setattr(apply_module,'_function_contract',trusted_catalog)
    private='SYNTHETIC PRIVATE FIELD VALUE https://private.invalid/?token=secret'
    import psycopg
    class RejectedSql(psycopg.errors.InvalidParameterValue):
        @property
        def diag(self):
            return SimpleNamespace(context=f'SQL statement "SELECT {private}"\n'
                'PL/pgSQL function rkb_v4.prepare_source_batch_v1(bytea,bytea,jsonb,text,text) line 57 at RAISE')
    def invalid_model_field():raise RejectedSql(private) if postgres else ValueError(private)
    async def materialize(*args,**kwargs):
        if not masked:invalid_model_field()
        try:invalid_model_field()
        except (ValueError,RejectedSql):raise SourceMaterializationRejected(masked_reason) from None
    worker=WorkerSourceExecutor(acquire=acquire,registry=s.spool.registry,
        database=SimpleNamespace(database_generation=entry.database_generation,writer_generation='writer-1'),
        run_id=s.t.run,launch_nonce=s.t.nonce,runtime_incarnation='incarnation-a',materializer=materialize)
    frame=dict(type='DISPATCH',protocol_version=2,connection_generation=s.t.generation,id='synthetic-job',
        claim='synthetic-claim',kind='source_command',run_id=s.t.run,launch_nonce=s.t.nonce,
        runtime_incarnation='incarnation-a',database_generation=entry.database_generation,writer_generation='writer-1',
        command_sha256=entry.command_sha256,handler_sha256=entry.handler_sha256,
        command_b64=base64.b64encode(command.encode()).decode(),accepted=seal_wire(entry.accepted),
        compute_claim='synthetic-compute',dispatch_generation=s.t.generation)
    with caplog.at_level(logging.WARNING,logger='regional_knowledge.kaggle_source_commands'):
        receipt,_=decode_receipt(await worker(frame))
    body=json.loads(base64.b64decode(json.loads(receipt.outcome)['result_b64']))
    # A fixed model-correctable label is retained exactly; a raw exception remains a SQL rollback.
    assert receipt.status=='rejected_precondition'
    assert body==({'reason':masked_reason} if masked else {'reason':'native_source_sql_rolled_back',
        'error_type':'RejectedSql' if postgres else 'ValueError','sqlstate':'22023' if postgres else None})
    assert ('error_type=RejectedSql' if postgres else 'error_type=ValueError') in caplog.text
    assert 'invalid_model_field:' in caplog.text
    if postgres:assert 'rkb_v4.prepare_source_batch_v1:57' in caplog.text
    assert private not in caplog.text and 'private.invalid' not in caplog.text
    assert 'SELECT' not in caplog.text and '(bytea,bytea,jsonb,text,text)' not in caplog.text
    assert private not in receipt.outcome.decode()


@pytest.mark.asyncio
async def test_missing_region_diagnostic_crosses_native_receipt_to_status(native_intake,monkeypatch):
    from contextlib import asynccontextmanager
    import regional_knowledge.kaggle_apply as apply_module
    from regional_knowledge.kaggle_source_commands import WorkerSourceExecutor,decode_receipt,seal_wire
    from regional_knowledge.kaggle_source_materializer import NativeSourceCompiler,SourceMaterializationRejected
    from regional_knowledge.source_batch_context import load_current
    from test_kaggle_pg_search import FixtureConnection
    from test_source_batch_context import Connection as ContextConnection
    s=native_intake;book=await start(s)
    await stage(s,book,batch(s,book,first=58,count=1))
    prior=await pending(s,book)
    for _ in range(3):
        await finish(s,book)
        await call(s,book,'status')
    payload=batch(s,book,first=123,count=1)
    page=payload['pages'][0];page['regions'][0]['reading_order']=2
    private='SYNTHETIC PRIVATE CAPTION CONTENT'
    for key,kind,order in [('r123_05','caption',0),('r123_18','heading',1)]:
        region=copy.deepcopy(page['regions'][0])
        region.update(region_key=key,kind=kind,reading_order=order,source_text=private)
        page['regions'].append(region)
    assert (await stage(s,book,payload)).state=='processing'
    accepted_stage=await pending(s,book)
    raw=accepted_stage.command.payload
    view=await load_current(ContextConnection(),raw,book.document_id,text_only=True)
    async def count(_):return 10  # Synthetic callback only, never a loaded tokenizer.
    compiler=NativeSourceCompiler(count=count,current=lambda:True)
    import regional_knowledge.kaggle_source_materializer as native_module
    original_validation=native_module.validate_graph
    def unrecognized_errors(*args,**kwargs):
        validation=original_validation(*args,**kwargs)
        validation.errors=[error+':'+private for error in validation.errors]+['unknown_private_reason '+private]
        return validation
    with monkeypatch.context() as patch:
        patch.setattr(native_module,'validate_graph',unrecognized_errors)
        with pytest.raises(SourceMaterializationRejected,match='^native_source_stage_requires_review$'):
            await compiler.compile_current(raw,view,source_id=book.document_id,
                person_id=accepted_stage.command.person_id,text_only=True)
    await finish(s,book)
    await call(s,book,'status')
    entry=await pending(s,book);command=entry.command
    assert command.route=='source.batch.v1'
    class NativeConnection(FixtureConnection):
        async def execute(self,statement,params=()):
            await super().execute(statement,params)
            return self
        async def fetchone(self):return (entry.database_generation,'writer-1',command.sequence-1)
    connection=NativeConnection()
    @asynccontextmanager
    async def acquire():yield connection
    async def trusted_catalog(*args,**kwargs):pass  # Synthetic verified SQL function catalog only.
    monkeypatch.setattr(apply_module,'_function_contract',trusted_catalog)
    override=None
    async def materialize(*args,**kwargs):
        if override is not None:raise SourceMaterializationRejected(override)
        await compiler.compile_current(raw,view,source_id=book.document_id,person_id=command.person_id,text_only=True)
    worker=WorkerSourceExecutor(acquire=acquire,registry=s.spool.registry,
        database=SimpleNamespace(database_generation=entry.database_generation,writer_generation='writer-1'),
        run_id=s.t.run,launch_nonce=s.t.nonce,runtime_incarnation='incarnation-a',materializer=materialize)
    frame=dict(type='DISPATCH',protocol_version=2,connection_generation=s.t.generation,id='synthetic-job',
        claim='synthetic-claim',kind='source_command',run_id=s.t.run,launch_nonce=s.t.nonce,
        runtime_incarnation='incarnation-a',database_generation=entry.database_generation,writer_generation='writer-1',
        command_sha256=entry.command_sha256,handler_sha256=entry.handler_sha256,
        command_b64=base64.b64encode(command.encode()).decode(),accepted=seal_wire(entry.accepted),
        compute_claim='synthetic-compute',dispatch_generation=s.t.generation)
    expected=('native_source_stage_requires_review:missing_chunk_coverage:physical_page_index/region_key='
        '123/r123_05;123/r123_18:fix=add_chunk_region_refs_or_span_refs')
    # Fixed snake_case labels are retained (one shared allowlist); free text never is.
    for unsafe in ('Unknown private reason',expected+':'+private):
        override=unsafe
        with pytest.raises(ValueError,match='fixed internal source rejection reason'):
            await apply_module.apply_accepted(connection,journal=s.spool.journal,seal=entry.accepted,
                command=command,database_generation=entry.database_generation,writer_generation='writer-1',
                registry=s.spool.registry,reject_reason=unsafe)
    override=None
    receipt,_=decode_receipt(await worker(frame))
    body=json.loads(base64.b64decode(json.loads(receipt.outcome)['result_b64']))
    assert body=={'reason':expected}
    assert private not in receipt.outcome.decode()
    await s.spool.record_apply(command.operation_key,receipt)
    await s.spool.publish_outcome(command.operation_key,writer_generation='writer-1')
    rejected=await call(s,book,'status')
    assert rejected.next_cursor=='123' and rejected.warnings==[expected]
    assert expected in rejected.message and private not in rejected.message
    corrected=copy.deepcopy(payload)
    corrected['chunks'][0]['region_refs'] += [dict(page_id=page['page_id'],region_key=key)
        for key in ('r123_05','r123_18')]
    assert (await stage(s,book,corrected)).state=='processing'
    corrected_entry=await pending(s,book)
    corrected_raw=corrected_entry.command.payload
    corrected_view=await load_current(ContextConnection(),corrected_raw,book.document_id,text_only=True)
    await compiler.compile_current(corrected_raw,corrected_view,source_id=book.document_id,
        person_id=command.person_id,text_only=True)
    assert (await s.spool.get(accepted_stage.command.operation_key)).command.payload==raw
    assert (await s.spool.get(prior.command.operation_key)).command_bytes==prior.command_bytes
    for _ in range(3):
        await finish(s,book)
        completed=await call(s,book,'status')
    assert completed.next_cursor=='124' and state(s,book)['rejected_reason'] is None


@pytest.mark.asyncio
@pytest.mark.parametrize('with_tail',[False,True])
async def test_reused_start_returns_full_nonmonotonic_research_status(native_intake,monkeypatch,with_tail):
    s=native_intake;book=await start(s)
    for physical,next_cursor in ((64,'126'),(126,'125')):
        config=options(research=True,ingestion_id=book.ingestion_id,state='pending')
        config=config.model_copy(update={'research':config.research.model_copy(update={'continuation':
            dict(tool='book_pages',arguments=dict(ingestion_id=book.ingestion_id,cursor=next_cursor,batch_size=1))})})
        await call(s,book,'stage',payload=batch(s,book,first=physical,count=1),source_import=config)
        for _ in range(3):
            await finish(s,book)
            await call(s,book,'status')
    if with_tail:
        page_id=str(uuid5(UUID(book.document_id),'page:1:126'))
        async def tails(binding,source_id,ingestion_id):
            assert (source_id,ingestion_id)==(book.document_id,book.ingestion_id)
            return dict(tail_refs=[dict(page_id=page_id,physical_page_index=126,
                region_id=str(uuid5(UUID(page_id),'region:body')),region_key='body',
                source_text_sha256='e'*64,start=0,end=10)],has_more=False)
        monkeypatch.setattr(s.startup.history,'source_tail_refs',tails)
    full=await call(s,book,'status')
    before=operation_count(s)
    with s.t.queue.connect(write=False) as db:
        jobs=[tuple(r) for r in db.execute('SELECT id,state FROM jobs ORDER BY id')]
        rows=db.execute('SELECT count(*) FROM rkb_source_intake_control').fetchone()[0]
    begins=list(s.originals.calls)
    receipts={key:value.wire() for key,value in s.originals.receipts.items()}
    async with asyncio.timeout(2): # A shared status path must not reacquire importer._lock.
        reused=await start(s)
    assert reused.next_cursor==full.next_cursor=='125'
    assert reused.model_dump()==full.model_dump()
    assert reused.next_action==('continue_tail' if with_tail else 'continue_pages')
    assert bool(reused.tail_refs)==with_tail
    if not with_tail:assert reused.warnings.count('model_authored_research_pending')==1
    assert s.originals.calls==begins+[begins[-1]] # Existing idempotent begin/spec validation.
    assert {key:value.wire() for key,value in s.originals.receipts.items()}==receipts
    assert operation_count(s)==before
    with s.t.queue.connect(write=False) as db:
        assert [tuple(r) for r in db.execute('SELECT id,state FROM jobs ORDER BY id')]==jobs
        assert db.execute('SELECT count(*) FROM rkb_source_intake_control').fetchone()[0]==rows==1


@pytest.mark.asyncio
async def test_native_stage_provenance_error_identifies_validator_without_private_payload(native_intake,caplog):
    s=native_intake
    book=await start(s)
    payload=batch(s,book,count=1)
    payload['pages'][0]['source_material']='Private visual annotation'
    with pytest.raises(ToolError) as caught:
        await stage(s,book,payload)
    diagnostic=json.loads(str(caught.value))
    assert diagnostic['reason']=='invalid_small_source_input'
    assert diagnostic['exception_class']=='ValidationError'
    assert diagnostic['field_path']=='pages.0.source_material'
    assert diagnostic['validator'].startswith('validate_stage_payload:')
    assert 'validator='+diagnostic['validator'] in caplog.text
    assert 'Private visual annotation' not in str(caught.value)+caplog.text
    assert operation_count(s)==0


@pytest.mark.asyncio
@pytest.mark.parametrize('new_region',[False,True])
async def test_semantic_retry_reuses_existing_chunk_identities_before_new_stage(native_intake,new_region):
    s=native_intake;book=await start(s)
    payload=batch(s,book,first=0,count=1)
    await stage(s,book,payload)
    for _ in ('stage','text'):
        await finish(s,book);await call(s,book,'status')
    await finish(s,book,status='rejected_precondition');await call(s,book,'status')
    with s.t.queue.connect(write=False) as db:
        before=[tuple(r) for r in db.execute('SELECT operation_key,command_bytes,outcome_bytes FROM rkb_control_operations ORDER BY sequence')]
    changed=copy.deepcopy(payload)
    changed['chunks'][0]['chunk_key']='renamed-same-source-text'
    if new_region:
        # A genuine source omission remains the existing new-region correction.
        region=copy.deepcopy(changed['pages'][0]['regions'][0])
        region.update(region_key='additional-source-text',reading_order=1,
                      source_text='Additional synthetic source sentence.')
        changed['pages'][0]['regions'].append(region)
        changed['chunks'][0]['region_refs'].append(dict(
            page_id=changed['pages'][0]['page_id'],region_key=region['region_key']))
        assert (await stage(s,book,changed)).state=='processing'
        return
    with pytest.raises(ToolError,match='semantic_retry_requires_accepted_chunks'):
        await stage(s,book,changed)
    with s.t.queue.connect(write=False) as db:
        assert [tuple(r) for r in db.execute('SELECT operation_key,command_bytes,outcome_bytes FROM rkb_control_operations ORDER BY sequence')]==before
    # The ordinary correction remains available with the accepted identities.
    payload['pages'][0]['source_review_note']='Same accepted page and chunks; corrected semantic candidates.'
    assert (await stage(s,book,payload)).state=='processing'


@pytest.mark.asyncio
async def test_semantic_retry_allows_changed_selection_with_new_chunk_key(native_intake):
    s=native_intake;book=await start(s)
    payload=batch(s,book,first=0,count=1)
    chunk=payload['chunks'][0]
    chunk['region_refs'].append(copy.deepcopy(chunk['region_refs'][0]))
    await stage(s,book,payload)
    for _ in ('stage','text'):
        await finish(s,book);await call(s,book,'status')
    await finish(s,book,status='rejected_precondition');await call(s,book,'status')
    with s.t.queue.connect(write=False) as db:
        before=[tuple(r) for r in db.execute('SELECT operation_key,command_bytes,outcome_bytes FROM rkb_control_operations ORDER BY sequence')]
    corrected=copy.deepcopy(payload)
    corrected['chunks'][0]['region_refs'].pop()
    corrected['chunks'][0]['chunk_key']='corrected-source-selection'
    assert corrected['pages']==payload['pages']
    from regional_knowledge.source_page_progress import accepted_model_page
    row=s.importer._row(s.principal.subject,book.ingestion_id)
    with s.t.queue.connect(write=False) as db:
        accepted=accepted_model_page(db,row,0)
    assert accepted['chunks'] and len(accepted['chunks'][0]['region_refs'])==2
    assert corrected['pages'][0]['regions']==accepted['page']['regions']
    assert (await stage(s,book,corrected)).state=='processing'
    with s.t.queue.connect(write=False) as db:
        after=[tuple(r) for r in db.execute('SELECT operation_key,command_bytes,outcome_bytes FROM rkb_control_operations ORDER BY sequence')]
    assert after[:len(before)]==before
    assert len(after)==len(before)+1


@pytest.mark.asyncio
async def test_semantic_correction_on_text_applied_page_keeps_prior_receipts(native_intake):
    s=native_intake;book=await start(s)
    payload=batch(s,book,first=0,count=1)
    await stage(s,book,payload)
    for phase in ('stage','text'):
        await finish(s,book);await call(s,book,'status')
    rejected=await finish(s,book,status='rejected_precondition')
    await call(s,book,'status')
    with s.t.queue.connect(write=False) as db:
        before=[tuple(r) for r in db.execute('SELECT operation_key,command_bytes,outcome_bytes FROM rkb_control_operations ORDER BY sequence')]
    payload['pages'][0]['source_review_note']='Same reviewed page; corrected unpublished semantic candidates.'
    assert (await stage(s,book,payload)).state=='processing'
    correction=json.loads((await pending(s,book)).command.payload)
    assert correction['batch_index']==1
    assert correction['model_payload']['pages'][0]['physical_page_index']==0
    with s.t.queue.connect(write=False) as db:
        after=[tuple(r) for r in db.execute('SELECT operation_key,command_bytes,outcome_bytes FROM rkb_control_operations ORDER BY sequence LIMIT 3')]
    assert after==before
    assert (await s.spool.get(rejected.command.operation_key)).apply_state=='REJECTED_PRECONDITION'


@pytest.mark.asyncio
async def test_followup_entities_after_empty_semantic_apply_are_not_silently_ignored(native_intake):
    s=native_intake;book=await start(s)
    payload=batch(s,book,first=0,count=1)
    payload['pages'][0]['regions'][0]['source_text']='Synthetic Person Alpha attended a meeting in 1930.'
    await stage(s,book,payload)
    for _ in ('stage','text','semantic'):
        await finish(s,book);await call(s,book,'status')
    before=operation_count(s)
    payload['entity_candidates']=dict(entities=[dict(key='person-alpha',kind='person',
        canonical_label='Person Alpha',exact_source_spelling='Person Alpha',
        evidence=dict(page_id=payload['pages'][0]['page_id'],region_key='body',chunk_key='page-0'))])
    response=await stage(s,book,payload)
    assert operation_count(s)>before, response.message


@pytest.mark.asyncio
async def test_old_page_enrichment_cannot_skip_current_rejected_text(native_intake):
    s=native_intake;book=await start(s)
    original=batch(s,book,first=0,count=1);await stage(s,book,original)
    for _ in ('stage','text','semantic'):
        await finish(s,book);await call(s,book,'status')
    await stage(s,book,batch(s,book,first=1,count=1))
    await finish(s,book);await call(s,book,'status')
    await finish(s,book,status='rejected_precondition');await call(s,book,'status')
    before=operation_count(s)
    original['entity_candidates']=dict(entities=[dict(key='person-alpha',kind='person',
        canonical_label='Synthetic',exact_source_spelling='Synthetic',
        evidence=dict(page_id=original['pages'][0]['page_id'],region_key='body',chunk_key='page-0'))])
    result=await stage(s,book,original)
    assert operation_count(s)==before and result.next_cursor=='1'


@pytest.mark.asyncio
@pytest.mark.parametrize('spelling,expected',[(None,'missing'),('Private synthetic spelling '*12,'string_too_long')])
async def test_entity_validation_distinguishes_missing_and_overlong_field_without_input(native_intake,caplog,spelling,expected):
    s=native_intake;book=await start(s);payload=batch(s,book,count=1)
    entity=dict(key='person',kind='person',canonical_label='Synthetic',
        evidence=dict(page_id=payload['pages'][0]['page_id'],region_key='body',chunk_key='page-0'))
    if spelling is not None:entity['exact_source_spelling']=spelling
    payload['entity_candidates']=dict(entities=[entity])
    with pytest.raises(ToolError) as caught:await stage(s,book,payload)
    detail=json.loads(str(caught.value))
    assert detail['field_path']=='entities.0.exact_source_spelling'
    assert detail['validation_type']==expected
    assert 'validation_type='+expected in caplog.text
    assert 'Private synthetic spelling' not in str(caught.value)+caplog.text
    assert operation_count(s)==0


@pytest.mark.asyncio
@pytest.mark.parametrize('semantic_pages', [{0, 1}, {0}])
async def test_caption_only_at_book_start_and_applied_finish(native_intake,monkeypatch,semantic_pages):
    s=native_intake
    edits=[]
    last=''
    async def caption(context,ingestion_id,*,caption=None):
        nonlocal last
        assert context.route=='owner'
        if caption is not None:
            last=caption
            edits.append(caption)
        return dict(owned=True,editable=True,caption=last,updated=caption is not None)
    monkeypatch.setattr(s.originals,'caption',caption)
    book=await start(s,page_count=1)
    # SQLite receipt projection is already independently covered; exercise its
    # truthful result through the actual APPLIED finish boundary and Telegram.
    from test_telegram_import_status_counts import _status
    import regional_knowledge.telegram_import_status as projection
    expected=_status(2, {0, 1}, semantic_pages, finished=True)
    row=s.importer._row(s.principal.subject,book.ingestion_id)
    monkeypatch.setattr(projection,'started_statuses',lambda *args,**kwargs:
        [(row,expected)] if s.importer._row(s.principal.subject,book.ingestion_id)['phase']=='finalized' else [])
    assert len(edits)==1 and 'Synthetic 174-page scanned source' in edits[0]
    await call(s,book,'status')
    await stage(s,book,batch(s,book,count=1))
    await call(s,book,'status')
    assert len(edits)==1
    for _ in range(3):
        await finish(s,book)
        await call(s,book,'status')
    await call(s,book,'finalize')
    await finish(s,book)
    for _ in range(8):
        output=await call(s,book,'status')
        if output.state=='finalized':break
    assert output.state=='finalized'
    assert len(edits)==2 and edits[-1].startswith('РКБ: '+expected+'\n')
    assert edits[-1].count('РКБ:')==1
    s.importer._caption_synced.clear()
    await call(s,book,'status')
    await start(s)
    assert len(edits)==2

@pytest.mark.asyncio
async def test_telegram_caption_tracks_actual_rejection_without_blocking_reader(native_intake):
    from regional_knowledge.telegram_import_status import started_statuses
    s=native_intake;book=await start(s)
    with s.t.queue.connect() as db:
        actor=db.execute('SELECT person_id FROM rkb_source_intake_control WHERE ingestion_id=?',
                         (book.ingestion_id,)).fetchone()[0]
        db.execute('CREATE TABLE rkb_original_intakes(ingestion_id TEXT,actor TEXT,receipt_json TEXT,telegram_locator_json TEXT)')
        db.execute('INSERT INTO rkb_original_intakes(ingestion_id,actor,receipt_json) VALUES(?,?,?)',
                   (book.ingestion_id,actor,json.dumps({'page_count':1})))
    await stage(s,book,batch(s,book,count=1))
    await finish(s,book,status='rejected_precondition',reason='native_source_stage_requires_review')
    await call(s,book,'status')
    assert started_statuses(s.t.queue,actor)[0][1]=='⏳⚠️ Импортируется · страниц 0/1 · пакет отклонён, ждёт переотправки'
    with s.t.queue.connect() as db:
        db.execute("UPDATE rkb_native_source_intake_state SET phase='failed'")
    assert started_statuses(s.t.queue,actor)[0][1]=='❌ Ошибка импорта'
    # Observed production case: a newer finished/current intake reuses the same
    # Telegram file as an old failed intake. The old caption must not win.
    newer=await start(s,file_id='same-original-new-intake')
    locator=json.dumps({'chat_id':-1001234567890,'message_id':42})
    with s.t.queue.connect() as db:
        db.execute('INSERT INTO rkb_original_intakes VALUES(?,?,?,?)',
                   (newer.ingestion_id,actor,json.dumps({'page_count':1}),locator))
        db.execute('UPDATE rkb_original_intakes SET telegram_locator_json=? WHERE ingestion_id=?',
                   (locator,book.ingestion_id))
    await stage(s,newer,batch(s,newer,count=1))
    projected=started_statuses(s.t.queue,actor)
    assert len(projected)==1 and projected[0][0]['ingestion_id']==newer.ingestion_id
    assert projected[0][1]=='⏳ Импортируется · страниц 0/1'

@pytest.mark.asyncio
async def test_normal_import_calls_do_not_schedule_caption_work(native_intake):
    s = native_intake
    book = await start(s)
    assert len(s.originals.captions) == 1  # Start caption.
    await call(s, book, 'status')
    await stage(s, book, batch(s, book, count=1))
    assert not hasattr(s.importer, '_caption_task')
    assert len(s.originals.captions) == 1


@pytest.mark.asyncio
async def test_slow_book_stage_does_not_hold_other_book_status(native_intake,monkeypatch):
    s=native_intake
    first=await start(s,file_id='lock-book-a')
    other=await start(s,file_id='lock-book-b')
    entered=asyncio.Event();release=asyncio.Event();same_entered=asyncio.Event()
    async def slow_stage(access,row,*args):
        entered.set()
        await release.wait()
        return s.importer._output(row,'staged','synthetic stage complete','continue_pages')
    async def status(access,row):
        if row['ingestion_id']==first.ingestion_id:same_entered.set()
        return s.importer._output(row,'staged','synthetic status','continue_pages')
    monkeypatch.setattr(s.importer,'_stage',slow_stage)
    monkeypatch.setattr(s.importer,'_native_status',status)
    slow=asyncio.create_task(call(s,first,'stage',payload={}))
    await asyncio.wait_for(entered.wait(),1)
    same=asyncio.create_task(call(s,first,'status'))
    try:
        response=await asyncio.wait_for(call(s,other,'status'),.5)
        assert response.ingestion_id==other.ingestion_id
        assert not same_entered.is_set() and not same.done()
    finally:
        release.set()
        await asyncio.gather(slow,same)
    assert same_entered.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["native_source_packet_requires_review", "native_source_sql_rolled_back"])
async def test_completion_resumes_older_rejected_semantic_packet(native_intake, reason):
    """Later successful packets must not hide an earlier rejected SEM page."""
    s = native_intake
    book = await start(s,page_count=2)
    await stage(s, book, batch(s, book, first=0, count=1))
    await finish(s, book)
    await call(s, book, 'status')
    await finish(s, book)
    await call(s, book, 'status')
    await finish(s, book, status='rejected_precondition', reason=reason)
    await call(s, book, 'status')
    await stage(s, book, batch(s, book, first=1, count=1))
    for _ in range(3):
        await finish(s, book)
        await call(s, book, 'status')
    before = operation_count(s)
    result = await call(s, book, 'finalize')
    if reason == 'native_source_sql_rolled_back':
        await finish(s, book)
        completed = await call(s, book, 'status')
        assert (completed.state, completed.next_action) == ('finalized', 'done')
    else:
        assert result.next_action == 'continue_pages'
        assert result.next_cursor == '0'
        assert operation_count(s) == before  # No finish, replay, or repair command.
        # Reproduce a legacy finished source through its original finish command.
        import regional_knowledge.source_page_progress as progress
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(progress, 'read_enrichment_gaps', lambda *_: set())
            await call(s, book, 'finalize')
            await finish(s, book)
            assert (await call(s, book, 'status')).state == 'finalized'
        resumed = await call(s, book, 'status')
        assert (resumed.next_action, resumed.next_cursor) == ('continue_pages', '0')
        before_validate = operation_count(s)
        validated = await call(s, book, 'validate')
        assert (validated.state, validated.next_action, validated.next_cursor) == (resumed.state, resumed.next_action, resumed.next_cursor)
        assert 'accepted_page' in validated.message
        assert operation_count(s) == before_validate
    with pytest.raises(ToolError, match='native_candidate_already_sealed'):
        await stage(s, book, batch(s, book, first=1, count=1))
    # Normal model-authored same-text input, not a replay of accepted commands.
    await stage(s, book, batch(s, book, first=0, count=1))
    for _ in range(3):
        await finish(s, book)
        await call(s, book, 'status')
    await call(s, book, 'finalize')
    if state(s, book)['pending_operation_key']:
        await finish(s, book)
    completed = await call(s, book, 'status')
    assert (completed.state, completed.next_action) == ('finalized', 'done')


@pytest.mark.asyncio
@pytest.mark.parametrize('legacy_finished', [False, True])
async def test_rejected_text_cannot_finish_or_seal_out_ordinary_correction(native_intake, monkeypatch, legacy_finished):
    s=native_intake;book=await start(s)
    await stage(s,book,batch(s,book,count=1))
    await finish(s,book);await call(s,book,'status')
    await finish(s,book,status='rejected_precondition',reason='native_source_packet_input_invalid')
    await call(s,book,'status')
    if legacy_finished:
        from unittest.mock import AsyncMock
        with monkeypatch.context() as patch:
            patch.setattr(type(s.importer.native_intake),'_tail_output',AsyncMock(return_value=None))
            await call(s,book,'finalize');await finish(s,book)
            assert (await call(s,book,'status')).state=='finalized'
    before=operation_count(s)
    result=await call(s,book,'finalize' if not legacy_finished else 'status')
    assert (result.next_action,result.next_cursor)==('continue_pages','0')
    assert operation_count(s)==before
    wrong=await stage(s,book,batch(s,book,first=1,count=1))
    assert (wrong.next_action,wrong.next_cursor)==('continue_pages','0')
    assert operation_count(s)==before
    await stage(s,book,batch(s,book,count=1))
    for _ in range(3):
        await finish(s,book);await call(s,book,'status')
    assert state(s,book)['published_batch_count']==state(s,book)['batch_count']


@pytest.mark.asyncio
async def test_legacy_masked_rollback_gets_one_ordinary_retry(native_intake):
    """Before 798 a fixed model rejection was stored as a SQL rollback without SQLSTATE."""
    s = native_intake
    book = await start(s)
    await stage(s, book, batch(s, book, first=0, count=1))
    await finish(s, book)
    await call(s, book, 'status')
    await finish(s, book)
    await call(s, book, 'status')
    masked = dict(error_type='ValueError', sqlstate=None)
    await finish(s, book, status='rejected_precondition', reason='native_source_sql_rolled_back', diagnostic=masked)
    await call(s, book, 'status')
    await stage(s, book, batch(s, book, first=1, count=1))
    for _ in range(3):
        await finish(s, book)
        await call(s, book, 'status')
    result = await call(s, book, 'finalize')
    assert (result.next_action, result.next_cursor) == ('continue_pages', '0')



@pytest.mark.asyncio
@pytest.mark.parametrize('with_tail', [False, True])
async def test_accepted_text_stage_can_complete_its_reported_source_tail(native_intake, monkeypatch, with_tail):
    s = native_intake; book = await start(s)
    payload = batch(s, book, first=0, count=1)
    await stage(s, book, payload)
    for _ in ('stage', 'text', 'semantic'):
        await finish(s, book); await call(s, book, 'status')
    page = payload['pages'][0]
    async def tails(binding, source_id, ingestion_id):
        return dict(tail_refs=[dict(page_id=page['page_id'], physical_page_index=0,
            region_id=str(uuid5(UUID(page['page_id']), 'region:body')), region_key='body',
            source_text_sha256='e'*64, start=0, end=10)] if with_tail else [], has_more=False)
    monkeypatch.setattr(s.startup.history, 'source_tail_refs', tails)
    before = operation_count(s)
    payload['chunks'][0]['chunk_key'] = 'previously-uncovered-tail'
    response = await stage(s, book, payload)
    assert (operation_count(s) > before) is with_tail, response.message
    if with_tail:
        assert response.state == 'processing'
        await finish(s,book);await call(s,book,'status')
        await finish(s,book,status='rejected_precondition',reason='native_source_stage_requires_review:missing_chunk_coverage:physical_page_index/region_key=0/body:fix=add_chunk_region_refs_or_span_refs')
        await call(s,book,'status')
        before_retry=operation_count(s)
        response=await stage(s,book,payload)
        assert operation_count(s)>before_retry, response.message
        assert response.state=='processing'
        assert json.loads((await pending(s,book)).command.payload)['batch_index']==2


@pytest.mark.asyncio
@pytest.mark.parametrize('missing', [0, 1, None])
@pytest.mark.parametrize('legacy_finished', [False, True])
async def test_completion_requires_all_physical_pages_and_allows_ordinary_missing_correction(native_intake, monkeypatch, missing, legacy_finished):
    from dataclasses import replace
    from unittest.mock import AsyncMock
    s = native_intake; book = await start(s)
    s.originals.receipts[book.ingestion_id] = replace(s.originals.receipts[book.ingestion_id], page_count=3)
    payload = batch(s, book, count=3)
    if missing is not None:
        payload['pages'] = [p for p in payload['pages'] if p['physical_page_index'] != missing]
        payload['chunks'] = [c for c in payload['chunks'] if c['chunk_key'] != f'page-{missing}']
    await stage(s, book, payload)
    for _ in range(3):
        await finish(s, book); await call(s, book, 'status')
    if legacy_finished:
        with monkeypatch.context() as patch:
            patch.setattr(type(s.importer.native_intake), '_tail_output', AsyncMock(return_value=None))
            await call(s, book, 'finalize'); await finish(s, book)
    before = operation_count(s)
    verified = s.originals.verified
    if legacy_finished:
        monkeypatch.setattr(s.originals, 'verified', AsyncMock(side_effect=AssertionError('duplicate original verification')))
    result = await call(s, book, 'status' if legacy_finished else 'finalize')
    monkeypatch.setattr(s.originals, 'verified', verified)
    if missing is None:
        if state(s, book)['pending_operation_key']: await finish(s, book)
        assert (await call(s, book, 'status')).next_action == 'done'
        return
    assert (result.next_action, result.next_cursor) == ('continue_pages', str(missing))
    assert operation_count(s) == before
    await stage(s, book, batch(s, book, first=missing, count=1))
    for _ in range(3):
        await finish(s, book); await call(s, book, 'status')
    await call(s, book, 'finalize')
    if state(s, book)['pending_operation_key']: await finish(s, book)
    assert (await call(s, book, 'status')).next_action == 'done'


@pytest.mark.asyncio
async def test_completion_accepts_existing_reviewed_blank_page_without_exclusion_state(native_intake):
    from dataclasses import replace
    from regional_knowledge.source_page_progress import read_publication_progress
    s=native_intake; book=await start(s)
    s.originals.receipts[book.ingestion_id]=replace(s.originals.receipts[book.ingestion_id],page_count=1)
    payload=batch(s,book,count=1)
    payload['pages'][0].update(regions=[],source_review_note='Fictional blank leaf visually reviewed: no text or figures.')
    payload['chunks']=[]
    await stage(s,book,payload)
    for _ in range(3):
        await finish(s,book);await call(s,book,'status')
    row=s.importer._row(s.principal.subject,book.ingestion_id)
    assert read_publication_progress(s.t.queue,row)[0]=={0}
    await call(s,book,'finalize');await finish(s,book)
    assert (await call(s,book,'status')).next_action=='done'

@pytest.mark.asyncio
async def test_invalid_stage_location_reaches_safe_product_span(native_intake, monkeypatch):
    from regional_knowledge import product_telemetry as telemetry
    s = native_intake
    book = await start(s)
    payload = batch(s, book, count=1)
    payload['pages'][0]['source_review_note'] = 'PRIVATE_DIAGNOSTIC_DO_NOT_LOG' * 100
    records = []
    monkeypatch.setenv('RKB_PRODUCT_LOG_MODE', 'standard')
    monkeypatch.setattr(telemetry, 'emit_product_event',
        lambda record: records.append(telemetry._clean(record, 'standard')))
    async def run():
        return await stage(s, book, payload)
    with pytest.raises(ToolError) as caught:
        await telemetry.observe_async('book_ingest', run,
            arguments={'ingestion_id': book.ingestion_id, 'command': 'stage'})
    assert operation_count(s) == 0
    diagnostic = json.loads(str(caught.value))
    record = next(item for item in records if item['event'] == 'import.call')
    assert record['validation_field'] == 'pages'
    assert record['validation_type'] == diagnostic['validation_type'] == 'value_error'
    assert record['input_validator_line'] == int(diagnostic['validator'].rsplit(':', 1)[1])
    assert record['input_caller_line'] > 0
    assert 'PRIVATE_DIAGNOSTIC_DO_NOT_LOG' not in json.dumps(records)
    clean = telemetry._clean(dict(record, validation_field='PRIVATE_FIELD',
        validation_type='PRIVATE_TYPE', input_caller_line=-1), 'standard')
    assert all(key not in clean for key in ('validation_field', 'validation_type', 'input_caller_line'))
    assert telemetry._import_call.get() is None


@pytest.mark.asyncio
async def test_caption_backfill_selects_unsynced_older_book(native_intake,monkeypatch):
    import regional_knowledge.telegram_import_status as projection
    s=native_intake;book=await start(s)
    row=s.importer._row(s.principal.subject,book.ingestion_id)
    other={**dict(row),'ingestion_id':'older-book'}
    def projected(queue,actor,**kwargs):
        assert kwargs['synced'] is s.importer._caption_synced
        assert kwargs['limit']==1
        return [(other,'✅ Импорт завершён')]
    monkeypatch.setattr(projection,'started_statuses',projected)
    edits=[]
    async def caption(access,row,*,status):edits.append((row['ingestion_id'],status))
    monkeypatch.setattr(s.importer,'_caption_original',caption)
    async with s.importer._access(s.principal) as access:
        await s.importer._sync_import_captions(access,book.ingestion_id)
    assert edits==[('older-book','✅ Импорт завершён')]


@pytest.mark.asyncio
async def test_start_caption_marker_keeps_telegram_utf16_limit(native_intake):
    s=native_intake;book=await start(s)
    row=s.importer._row(s.principal.subject,book.ingestion_id)
    metadata=json.loads(row['metadata_json']);metadata['title']='Ж'*1100
    row={**dict(row),'metadata_json':json.dumps(metadata)}
    async with s.importer._access(s.principal) as access:
        await s.importer._caption_original(access,row)
    caption=s.originals.captions[-1]
    assert caption.startswith('РКБ: ⏳ Импортируется\n')
    assert caption.endswith('RKB-original '+book.ingestion_id)
    assert len(caption.encode('utf-16-le'))<=2048


@pytest.mark.asyncio
@pytest.mark.parametrize('page_count',[1,2])
async def test_completed_text_allows_semantic_correction_after_rejected_corrective_text(native_intake,page_count):
    s=native_intake;book=await start(s,page_count=page_count)
    payload=batch(s,book,count=1)
    await stage(s,book,payload)
    for _ in ('stage','text','semantic'):
        await finish(s,book);await call(s,book,'status')
    payload['entity_candidates']=dict(entities=[dict(key='person-alpha',kind='person',
        canonical_label='Synthetic',exact_source_spelling='Synthetic',
        evidence=dict(page_id=payload['pages'][0]['page_id'],region_key='body',chunk_key='page-0'))])
    await stage(s,book,payload)
    await finish(s,book);await call(s,book,'status')
    rejected=await finish(s,book,status='rejected_precondition',reason='native_source_packet_requires_review')
    correction_status=await call(s,book,'status')
    assert correction_status.next_cursor=='0'  # Retry the rejected semantic input, not EOF.
    with s.t.queue.connect(write=False) as db:
        before=[tuple(r) for r in db.execute('SELECT operation_key,command_bytes,outcome_bytes FROM rkb_control_operations ORDER BY sequence')]
    payload['entity_candidates']['entities'][0]['canonical_label']='Synthetic corrected'
    response=await stage(s,book,payload)
    assert response.state=='processing', response.message
    correction=json.loads((await pending(s,book)).command.payload)
    assert correction['batch_index']==2
    assert correction['model_payload']['pages'][0]['physical_page_index']==0
    with s.t.queue.connect(write=False) as db:
        assert [tuple(r) for r in db.execute('SELECT operation_key,command_bytes,outcome_bytes FROM rkb_control_operations ORDER BY sequence LIMIT ?', (len(before),))]==before
    assert (await s.spool.get(rejected.command.operation_key)).apply_state=='REJECTED_PRECONDITION'
    for _ in ('stage','text','semantic'):
        await finish(s,book);await call(s,book,'status')
    if page_count>1:
        await stage(s,book,batch(s,book,first=1,count=1))
        for _ in ('stage','text','semantic'):
            await finish(s,book);await call(s,book,'status')
    await call(s,book,'finalize');await finish(s,book)
    assert (await call(s,book,'status')).state=='finalized'


@pytest.mark.asyncio
async def test_accepted_packet_binding_drains_without_reopening_import_admission(native_intake):
    s=native_intake;binding=s.startup.binding
    assert s.importer._binding_current(binding)
    with s.t.queue.connect() as db:
        db.execute("UPDATE runs SET status='draining' WHERE id=?",(binding.run_id,))
    assert not s.startup.imports_current()
    assert not s.importer._binding_current(binding)
    assert s.importer._binding_current(binding,allow_draining=True)
    s.startup.snapshot=SimpleNamespace(verified=False)
    assert not s.importer._binding_current(binding,allow_draining=True)
