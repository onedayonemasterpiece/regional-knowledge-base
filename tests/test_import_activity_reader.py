"""Local Launcher import watch: real encrypted service credential, ASGI and intake calls.

All objects/data are synthetic. No Kaggle, original PDF or live credentials.
"""
from contextlib import asynccontextmanager
import asyncio
import base64
import hashlib
import json
from types import SimpleNamespace
import time
from uuid import UUID, uuid4, uuid5

import httpx
import pytest
from starlette.applications import Starlette
from starlette.routing import Route

from regional_knowledge.bge_queue import BgeQueue
from regional_knowledge.contracts import BookIngestOutput
from regional_knowledge.import_activity_reader import ImportActivityReader, PATH
from regional_knowledge.kaggle_public_backend import KaggleSourceBackend
from regional_knowledge.kaggle_importer import KaggleSourceImporter
from regional_knowledge.service_auth import new_service_token, service_scope
from test_read_authority import auth
from test_participants import people


@pytest.fixture
def watcher(tmp_path, auth):
    queue = BgeQueue(tmp_path / "queue.sqlite")
    ingestion, source, actor = str(uuid4()), str(uuid4()), auth.p.owner.subject
    now = time.time()
    with queue.connect() as db:
        db.execute("""CREATE TABLE rkb_source_intake_control (
            ingestion_id TEXT PRIMARY KEY, source_id TEXT, person_id TEXT,
            phase TEXT, created REAL, last_operation_at REAL, research_json TEXT,
            metadata_json TEXT)""")
        db.execute("""CREATE TABLE rkb_native_source_intake_state (
            ingestion_id TEXT PRIMARY KEY, source_id TEXT, person_id TEXT,
            phase TEXT, pending_operation_key TEXT, packet_mode INTEGER,
            batch_count INTEGER, published_batch_count INTEGER,
            enriched_batch_count INTEGER, rejected_batch_index INTEGER,
            read_completion_requested INTEGER)""")
        db.execute("CREATE TABLE rkb_original_intakes(ingestion_id TEXT PRIMARY KEY,receipt_json TEXT)")
        db.execute("INSERT INTO rkb_original_intakes VALUES(?,?)",(ingestion,json.dumps({"page_count":9})))
        db.execute("""CREATE TABLE rkb_control_operations (
            source_id TEXT, person_id TEXT, operation_key TEXT,
            sequence INTEGER, seal_state TEXT, apply_state TEXT,
            command_bytes BLOB,outcome_bytes BLOB,progress_json TEXT)""")
        db.execute(
            "INSERT INTO rkb_source_intake_control VALUES(?,?,?,?,?,?,?,?)",
            (ingestion, source, actor, "staging", now - 10, now - 5,
             json.dumps({"continuation":{"tool":"book_pages","arguments":{"cursor":"9"}}}),
             json.dumps({"title":"Synthetic Watcher Book"})),
        )
        db.execute(
            "INSERT INTO rkb_native_source_intake_state VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (ingestion, source, actor, "staging", None, 1, 1, 1, 1, None, 0),
        )
        stage = {"ingestion_id":ingestion, "batch_index":0,
                 "model_payload":{"pages":[{"physical_page_index":page,"regions":[{"text":"accepted fixture"}]} for page in (3,8)]}}
        raw=json.dumps(stage).encode()
        packet = {"ingestion_id":ingestion, "batch_index":0, "component":"text",
                  "last_batch_sha256":hashlib.sha256(raw).hexdigest()}
        for seq, key, payload in ((1,f"source-stage:{ingestion}:0:0",raw),
                                  (2,f"source-packet:{ingestion}:0:text",json.dumps(packet).encode())):
            command=json.dumps({"payload_b64":base64.b64encode(payload).decode()}).encode()
            db.execute("INSERT INTO rkb_control_operations(source_id,person_id,operation_key,sequence,seal_state,apply_state,command_bytes) VALUES(?,?,?,?,?,?,?)",
                (source,actor,key,seq,"ACCEPTED","APPLIED",command))
    startup = SimpleNamespace(importer=None,
        config=SimpleNamespace(queue=queue, oauth_provider=auth.provider),
        reads_current=lambda:True)
    importer = object.__new__(KaggleSourceImporter)
    importer.queue, importer.startup = queue, startup
    importer._lock = asyncio.Lock()
    importer._ingestion_locks = {}
    startup.importer = importer
    ident, token = new_service_token()
    auth.provider.issue_service_credential(
        auth.p.admin, service_id="launcher-import-watch", token=token,
        scope={"operation":"import_activity","owner_person_id":actor}, expires_at=auth.now[0]+86400,
        reason="synthetic read-only watcher")
    receiver = ImportActivityReader(
        importer=importer, service_id="launcher-import-watch",
        credential_id=ident, credential_epoch=1, current=lambda:True)
    headers = {"Authorization":"Bearer "+token,
        "X-RKB-Service":"launcher-import-watch",
        "X-RKB-Service-Credential":ident,
        "X-RKB-Service-Epoch":"1"}
    app = Starlette(routes=[Route(PATH, receiver.__call__, methods=["GET"])])
    return SimpleNamespace(queue=queue, importer=importer, startup=startup,
        auth=auth, ingestion=ingestion, source=source, actor=actor,
        ident=ident, token=token, receiver=receiver, headers=headers, app=app)


def read_timestamp(w):
    with w.queue.connect(write=False) as db:
        return db.execute("SELECT last_operation_at FROM rkb_source_intake_control "
                          "WHERE ingestion_id=?", (w.ingestion,)).fetchone()[0]


async def get(w, *, headers=None, client="127.0.0.1", query=None):
    transport = httpx.ASGITransport(app=w.app, client=(client, 9090))
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as client:
        return await client.get(PATH, params=query if query is not None else
                                {"ingestion_id":w.ingestion},
                                headers=w.headers if headers is None else headers)


@pytest.mark.asyncio
async def test_native_readiness_response_is_bound_and_released():
    credential = object()
    destination = object()
    authority = object()
    released = []
    calls = []

    async def resolve(service_credential, *, destination):
        calls.append((service_credential, destination))
        return authority

    async def collect(observed_authority):
        assert observed_authority is authority
        return (
            {
                "read_ready": True,
                "postgres": {
                    "schema_version": 4,
                    "applied_seq": 75819,
                    "projection_seq": 75819,
                    "saved_seq": 75790,
                    "unrelated": "not exported",
                },
            },
            SimpleNamespace(
                run_id="run-exact",
                runtime_incarnation="incarnation-exact",
                connection_generation=48,
                database_generation="db-exact",
                min_data_seq=75790,
                provider_version="567",
            ),
        )

    backend = object.__new__(KaggleSourceBackend)
    backend.destination = destination
    backend._collect_native_health = collect
    backend.read_authority = SimpleNamespace(
        resolve_import_activity_service=resolve,
        provider=SimpleNamespace(service_credential_current=lambda supplied: supplied is credential),
        release=lambda retained: released.append(retained),
    )
    result = await backend.import_readiness(credential)
    assert result["codec"] == "rkb.import-readiness.v1"
    assert result["read_ready"] is True and result["reason"] is None
    assert result["binding"] == {
        "run_id": "run-exact",
        "runtime_incarnation": "incarnation-exact",
        "connection_generation": 48,
        "database_generation": "db-exact",
        "min_data_seq": 75790,
        "provider_version": "567",
    }
    assert result["postgres"] == {
        "schema_version": 4,
        "applied_seq": 75819,
        "projection_seq": 75819,
        "saved_seq": 75790,
    }
    assert len(calls) == 1 and calls[0] == (credential, destination)
    assert released == [authority]
    assert result["observed_at"].endswith("Z")

    # A credential revoked during the probe cannot publish a READY result.
    released.clear()
    backend.read_authority.provider.service_credential_current = lambda supplied: False
    with pytest.raises(PermissionError):
        await backend.import_readiness(credential)
    assert released == [authority]


@pytest.mark.asyncio
async def test_native_readiness_selector_is_separately_authenticated_and_read_only(watcher):
    w = watcher
    before = read_timestamp(w)
    calls = []

    async def readiness(service):
        calls.append(service)
        return {
            "codec": "rkb.import-readiness.v1",
            "observed_at": "2027-01-01T00:00:00Z",
            "read_ready": False,
            "reason": "synthetic_not_ready",
            "binding": None,
            "postgres": None,
        }

    w.importer.startup.backend = SimpleNamespace(import_readiness=readiness)
    response = await get(w, query={"readiness": "1"})
    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    assert response.json() == {
        "codec": "rkb.import-readiness.v1",
        "observed_at": "2027-01-01T00:00:00Z",
        "read_ready": False,
        "reason": "synthetic_not_ready",
        "binding": None,
        "postgres": None,
    }
    assert len(calls) == 1
    assert calls[0].service_id == "launcher-import-watch"
    assert calls[0].scope_owner_person_id == w.actor
    assert read_timestamp(w) == before

    # Only the exact readiness selector is accepted; it never aliases book activity.
    assert (await get(w, query={"readiness": "true"})).status_code == 422
    assert (await get(w, query={"readiness": "1", "ingestion_id": w.ingestion})).status_code == 422
    assert (await get(w, headers={}, query={"readiness": "1"})).status_code == 403
    assert read_timestamp(w) == before


@pytest.mark.asyncio
async def test_activity_counts_complete_physical_pages_only_after_text_and_semantic(watcher):
    w=watcher
    assert (await get(w)).json()['completed_pages']==0
    assert (await get(w)).json()['title']=="Synthetic Watcher Book"
    inventory=w.receiver.list_snapshots(w.actor)
    assert inventory['books'][0]['title']=="Synthetic Watcher Book"
    with w.queue.connect() as db:
        text=db.execute("SELECT command_bytes FROM rkb_control_operations WHERE operation_key=?",
                        (f'source-packet:{w.ingestion}:0:text',)).fetchone()[0]
        packet=json.loads(base64.b64decode(json.loads(text)['payload_b64']))
        packet['component']='semantic'
        command=json.dumps({'payload_b64':base64.b64encode(json.dumps(packet).encode()).decode()}).encode()
        db.execute("INSERT INTO rkb_control_operations(source_id,person_id,operation_key,sequence,seal_state,apply_state,command_bytes) VALUES(?,?,?,?,?,?,?)",
                   (w.source,w.actor,f'source-packet:{w.ingestion}:0:semantic',3,'ACCEPTED','REJECTED_PRECONDITION',command))
    assert (await get(w)).json()['completed_pages']==0
    with w.queue.connect() as db:
        db.execute("UPDATE rkb_control_operations SET apply_state='APPLIED' WHERE sequence=3")
    assert (await get(w)).json()['completed_pages']==2



def synthetic_page_records(db,w,*,batch,physical,sequence,text_state="APPLIED",story_candidates=None):
    stage=dict(ingestion_id=w.ingestion,batch_index=batch,
        model_payload=dict(pages=[dict(physical_page_index=physical,
            regions=[{'text':'changed fixture'}],synthetic_review='x'*16384)],story_candidates=story_candidates or []))
    raw=json.dumps(stage,separators=(",",":")).encode()
    text=dict(ingestion_id=w.ingestion,batch_index=batch,component="text",
              last_batch_sha256=hashlib.sha256(raw).hexdigest())
    for n,kind,payload,applied in (
        (0,"stage",raw,"APPLIED"),
        (1,"packet",json.dumps(text).encode(),text_state)):
        key=(f"source-stage:{w.ingestion}:{batch}:0" if kind=="stage" else
             f"source-packet:{w.ingestion}:{batch}:text")
        command=json.dumps({"payload_b64":base64.b64encode(payload).decode()}).encode()
        db.execute("INSERT INTO rkb_control_operations(source_id,person_id,operation_key,sequence,seal_state,apply_state,command_bytes) VALUES(?,?,?,?,?,?,?)",
            (w.source,w.actor,key,sequence+n,"ACCEPTED",applied,command))


@pytest.mark.asyncio
async def test_activity_requires_matching_text_receipt_and_respects_unaccepted_reverse_cursor(watcher):
    w=watcher
    with w.queue.connect() as db:
        synthetic_page_records(db,w,batch=1,physical=9,sequence=3,text_state="REJECTED_PRECONDITION")
        # Native published counters must not invent accepted page 9.
        db.execute("UPDATE rkb_native_source_intake_state SET published_batch_count=100")
        db.execute("UPDATE rkb_source_intake_control SET research_json=? WHERE ingestion_id=?",
            (json.dumps({"continuation":{"arguments":{"cursor":"3"}}}),w.ingestion))
    status=(await get(w)).json()
    assert status["total_pages"]==9
    assert status["accepted_pages"]==2 and status["completed_pages"]==0
    assert status["semantic_pending_pages"]==2 and status["next_cursor"]=="4"
    with w.queue.connect() as db:
        db.execute("UPDATE rkb_source_intake_control SET research_json=? WHERE ingestion_id=?",
            (json.dumps({"continuation":{"arguments":{"cursor":"5"}}}),w.ingestion))
    assert (await get(w)).json()["next_cursor"]=="5", "unaccepted reverse/gap cursor is preserved"
    with w.queue.connect() as db:
        db.execute("UPDATE rkb_source_intake_control SET research_json=? WHERE ingestion_id=?",
            (json.dumps({"continuation":{"arguments":{"cursor":"9"}}}),w.ingestion))
    assert (await get(w)).json()["accepted_pages"]==2
    key=f"source-packet:{w.ingestion}:1:text"
    with w.queue.connect() as db:
        original=db.execute("SELECT command_bytes FROM rkb_control_operations WHERE operation_key=?",
            (key,)).fetchone()[0]
        command=json.loads(original)
        packet=json.loads(base64.b64decode(command['payload_b64']))
        packet['last_batch_sha256']='0'*64
        command['payload_b64']=base64.b64encode(json.dumps(packet).encode()).decode()
        db.execute("UPDATE rkb_control_operations SET apply_state='APPLIED',command_bytes=? WHERE operation_key=?",
            (json.dumps(command).encode(),key))
    assert (await get(w)).json()['accepted_pages']==2, 'wrong TEXT parent hash is not publication'
    with w.queue.connect() as db:
        db.execute("UPDATE rkb_control_operations SET command_bytes=? WHERE operation_key=?",(original,key))
    status=(await get(w)).json()
    assert status["accepted_pages"]==3 and status["next_cursor"]=="10"


@pytest.mark.asyncio
async def test_activity_199_page_journal_skips_stale_140_not_rejected_198(watcher):
    """Synthetic scale of the observed 199 APPLIED TEXT pages + rejected duplicate."""
    import time as clock
    w=watcher
    with w.queue.connect() as db:
        db.execute("DELETE FROM rkb_control_operations")
        db.execute("UPDATE rkb_original_intakes SET receipt_json=? WHERE ingestion_id=?",
                   (json.dumps({"page_count":199}),w.ingestion))
        for index in range(199):
            synthetic_page_records(db,w,batch=index,physical=index,sequence=3*index+1)
            # These pages are complete; a TEXT-only fixture now has real SEM gaps.
            raw=db.execute('SELECT command_bytes FROM rkb_control_operations WHERE operation_key=?',
                (f'source-packet:{w.ingestion}:{index}:text',)).fetchone()[0]
            packet=json.loads(base64.b64decode(json.loads(raw)['payload_b64']));packet['component']='semantic'
            command=json.dumps({'payload_b64':base64.b64encode(json.dumps(packet).encode()).decode()}).encode()
            db.execute('INSERT INTO rkb_control_operations(source_id,person_id,operation_key,sequence,seal_state,apply_state,command_bytes) VALUES(?,?,?,?,?,?,?)',
                (w.source,w.actor,f'source-packet:{w.ingestion}:{index}:semantic',3*index+3,'ACCEPTED','APPLIED',command))
        synthetic_page_records(db,w,batch=213,physical=198,sequence=598,
                               text_state="REJECTED_PRECONDITION")
        db.execute("UPDATE rkb_native_source_intake_state SET batch_count=214,"
                   "published_batch_count=214,enriched_batch_count=214,rejected_batch_index=213")
        db.execute("UPDATE rkb_source_intake_control SET research_json=? WHERE ingestion_id=?",
            (json.dumps({"continuation":{"arguments":{"cursor":"140"}}}),w.ingestion))
    begin=clock.perf_counter()
    result=(await get(w)).json()
    elapsed_ms=round(1000*(clock.perf_counter()-begin),2)
    print(f"synthetic 199 TEXT APPLIED pages + 1 rejected duplicate: watch={elapsed_ms} ms")
    assert (result["state"],result["accepted_pages"],result["completed_pages"],
            result["semantic_pending_pages"],result["total_pages"],result["next_cursor"]) == (
                "staged",199,199,0,199,"199")


@pytest.mark.parametrize('rejected',[None,31])
def test_latest_stage_lookup_stops_when_latest_and_rejected_are_found(watcher,monkeypatch,rejected):
    from regional_knowledge import import_activity_reader as reader
    w=watcher
    with w.queue.connect() as db:
        for index in range(32):synthetic_page_records(db,w,batch=index,physical=index,sequence=10+2*index)
        db.execute('UPDATE rkb_native_source_intake_state SET rejected_batch_index=?',(rejected,))
    # Publication proof has its own receipt-coverage tests; isolate the second
    # latest-stage lookup, which must not re-decode unrelated historical stages.
    monkeypatch.setattr(reader,'publication_progress',lambda *_:({3,8},set()))
    monkeypatch.setattr(reader,'enrichment_gaps',lambda *_:set())
    decode=reader.base64.b64decode;calls=[]
    def observed(*args,**kwargs):
        calls.append(1);return decode(*args,**kwargs)
    monkeypatch.setattr(reader.base64,'b64decode',observed)
    status=w.receiver.snapshot(w.ingestion,w.actor)
    assert status['accepted_pages']==2 and len(calls)==1

@pytest.mark.asyncio
async def test_verified_original_before_first_stage_is_ready_for_reader(watcher):
    w=watcher
    with w.queue.connect() as db:
        db.execute('DELETE FROM rkb_native_source_intake_state')
        db.execute('DELETE FROM rkb_control_operations')
        db.execute('UPDATE rkb_source_intake_control SET research_json=NULL')
    original=read_timestamp(w)
    result=(await get(w)).json()
    assert (result['state'],result['next_action'])==('staged','continue_pages')
    assert result['accepted_pages']==0 and result['next_cursor'] is None
    assert read_timestamp(w)==original
    with w.queue.connect() as db:
        db.execute("UPDATE rkb_source_intake_control SET phase='acquiring'")
    pending=(await get(w)).json()
    assert (pending['state'],pending['next_action'])==('processing','wait')


@pytest.mark.asyncio
async def test_authorized_activity_is_redacted_read_only_and_cold_ready_book_resumes(watcher):
    w=watcher
    original=read_timestamp(w)
    response=await get(w)
    result=response.json()
    assert response.status_code==200
    assert response.headers["cache-control"]=="no-store"
    assert set(result)=={"title","state","next_action","last_operation_at","total_pages","accepted_pages",
                           "completed_pages","semantic_pending_pages","next_cursor"}
    assert result["title"]=="Synthetic Watcher Book"
    assert result["state"]=="staged" and result["next_action"]=="continue_pages"
    assert result["total_pages"]==9 and result["accepted_pages"]==2
    assert result["completed_pages"]==0 and result["semantic_pending_pages"]==2
    assert result["next_cursor"]=="9"
    assert result["last_operation_at"].endswith("Z")
    assert w.actor not in str(result) and w.source not in str(result)
    assert read_timestamp(w)==original  # GET has zero activity side effects
    cold=(await get(w))
    assert cold.status_code==200
    assert (cold.json()["state"],cold.json()["next_action"])==("staged","continue_pages")
    assert cold.json()["next_cursor"]=="9"
    assert cold.json()["last_operation_at"]==result["last_operation_at"]
    assert cold.json()["accepted_pages"]==2 and read_timestamp(w)==original
    with w.queue.connect() as db:
        db.execute("UPDATE rkb_native_source_intake_state SET pending_operation_key='synthetic-pending'")
    pending=(await get(w)).json()
    assert (pending["state"],pending["next_action"])==("processing","wait")
    with w.queue.connect() as db:
        db.execute("UPDATE rkb_native_source_intake_state SET pending_operation_key=NULL,"
                   "enriched_batch_count=0")
    pending=(await get(w)).json()
    assert (pending["state"],pending["next_action"])==("processing","wait")
    with w.queue.connect() as db:
        db.execute("UPDATE rkb_native_source_intake_state SET enriched_batch_count=1")
        db.execute("UPDATE rkb_source_intake_control SET phase='acquiring'")
    pending=(await get(w)).json()
    assert (pending["state"],pending["next_action"])==("processing","wait")
    with w.queue.connect() as db:
        db.execute("UPDATE rkb_source_intake_control SET phase='finalized'")
    finalized=(await get(w)).json()
    assert (finalized["state"],finalized["next_action"],finalized["next_cursor"]) == ("staged","continue_pages","3")
    # A real SEM receipt, not counters alone, permits normal completion.
    with w.queue.connect() as db:
        text_command = db.execute("SELECT command_bytes FROM rkb_control_operations WHERE operation_key LIKE '%:text'").fetchone()[0]
        packet = json.loads(base64.b64decode(json.loads(text_command)['payload_b64']))
        packet['component'] = 'semantic'
        command = json.dumps({'payload_b64':base64.b64encode(json.dumps(packet).encode()).decode()}).encode()
        db.execute("INSERT INTO rkb_control_operations(source_id,person_id,operation_key,sequence,seal_state,apply_state,command_bytes) VALUES(?,?,?,?,?,?,?)",
            (w.source,w.actor,f'source-packet:{w.ingestion}:0:semantic',3,'ACCEPTED','APPLIED',command))
    with w.queue.connect() as db:
        for offset, physical in enumerate((0,1,2,4,5,6,7), start=1):
            synthetic_page_records(db,w,batch=offset,physical=physical,sequence=10+offset*3)
            raw=db.execute('SELECT command_bytes FROM rkb_control_operations WHERE operation_key=?',(f'source-packet:{w.ingestion}:{offset}:text',)).fetchone()[0]
            packet=json.loads(base64.b64decode(json.loads(raw)['payload_b64']));packet['component']='semantic'
            command=json.dumps({'payload_b64':base64.b64encode(json.dumps(packet).encode()).decode()}).encode()
            db.execute('INSERT INTO rkb_control_operations(source_id,person_id,operation_key,sequence,seal_state,apply_state,command_bytes) VALUES(?,?,?,?,?,?,?)',
                (w.source,w.actor,f'source-packet:{w.ingestion}:{offset}:semantic',12+offset*3,'ACCEPTED','APPLIED',command))
    finalized = (await get(w)).json()
    assert (finalized["state"],finalized["next_action"]) == ("finalized","done")
    assert finalized["total_pages"]==9 and finalized["completed_pages"]==9
    assert finalized["semantic_pending_pages"]==0
    with w.queue.connect() as db:
        db.execute("UPDATE rkb_source_intake_control SET phase='failed'")
    failed=(await get(w)).json()
    assert (failed["state"],failed["next_action"])==("failed","blocker")
    assert read_timestamp(w)==original


@pytest.mark.asyncio
async def test_inventory_lists_only_owned_unfinished_ingestions_without_touching_activity(watcher):
    w=watcher
    second, second_source = str(uuid4()), str(uuid4())
    finalized, finalized_source = str(uuid4()), str(uuid4())
    foreign, foreign_source = str(uuid4()), str(uuid4())
    second_time=time.time()-7200
    with w.queue.connect() as db:
        db.execute(
            "INSERT INTO rkb_source_intake_control VALUES(?,?,?,?,?,?,?,?)",
            (second, second_source, w.actor, "staging", second_time-10, second_time, None,
             json.dumps({"title":"Second Synthetic Book"})),
        )
        db.execute(
            "INSERT INTO rkb_source_intake_control VALUES(?,?,?,?,?,?,?,?)",
            (finalized, finalized_source, w.actor, "finalized", second_time-20, second_time-10, None,
             json.dumps({"title":"Finished Synthetic Book"})),
        )
        db.execute(
            "INSERT INTO rkb_source_intake_control VALUES(?,?,?,?,?,?,?,?)",
            (foreign, foreign_source, w.auth.p.other.subject, "staging", second_time-10, second_time, None,
             json.dumps({"title":"Foreign Synthetic Book"})),
        )
    before={w.ingestion:read_timestamp(w),second:second_time}
    response=await get(w,query={})
    assert response.status_code==200
    assert response.headers["cache-control"]=="no-store"
    payload=response.json()
    assert set(payload)=={"books"}
    books=payload["books"]
    assert [item["ingestion_id"] for item in books]==[second,w.ingestion]
    assert all(item["state"]=="staged" and item["next_action"]=="continue_pages" for item in books)
    assert all(set(item)=={"ingestion_id","title","state","next_action","last_operation_at","total_pages",
                           "accepted_pages","completed_pages","semantic_pending_pages","next_cursor"} for item in books)
    assert [item['title'] for item in books]==["Second Synthetic Book","Synthetic Watcher Book"]
    assert books[0]["total_pages"] is None and books[0]["semantic_pending_pages"]==0
    assert books[1]["total_pages"]==9 and books[1]["semantic_pending_pages"]==2
    assert foreign not in str(payload) and finalized not in str(payload)
    with w.queue.connect(write=False) as db:
        assert db.execute("SELECT last_operation_at FROM rkb_source_intake_control WHERE ingestion_id=?",
                          (w.ingestion,)).fetchone()[0]==before[w.ingestion]
        assert db.execute("SELECT last_operation_at FROM rkb_source_intake_control WHERE ingestion_id=?",
                          (second,)).fetchone()[0]==before[second]


@pytest.mark.asyncio
async def test_scoped_service_can_read_assigned_ingestion_not_real_foreign_owner(watcher):
    w = watcher
    foreign_ingestion, foreign_source = str(uuid4()), str(uuid4())
    foreign_owner = w.auth.p.other.subject
    foreign_timestamp = time.time() - 20
    with w.queue.connect() as db:
        db.execute(
            "INSERT INTO rkb_source_intake_control VALUES(?,?,?,?,?,?,?,?)",
            (foreign_ingestion, foreign_source, foreign_owner, "staging",
             foreign_timestamp - 10, foreign_timestamp, None, json.dumps({"title":"Foreign Book"})),
        )
        assert db.execute("SELECT person_id FROM rkb_source_intake_control WHERE ingestion_id=?",
                          (foreign_ingestion,)).fetchone()[0] == foreign_owner
    own_before = read_timestamp(w)
    own = await get(w)
    foreign = await get(w, query={"ingestion_id": foreign_ingestion})
    assert own.status_code == 200 and foreign.status_code == 403
    assert foreign.json() == {"error": "service_scope_required"}
    with w.queue.connect(write=False) as db:
        assert db.execute("SELECT last_operation_at FROM rkb_source_intake_control WHERE ingestion_id=?",
                          (foreign_ingestion,)).fetchone()[0] == foreign_timestamp
    assert read_timestamp(w) == own_before
    with pytest.raises(ValueError):
        service_scope({"operation":"import_activity"})
    with pytest.raises(ValueError):
        service_scope({"operation":"import_activity","owner_person_id":str(uuid4()),"extra":"read"})


@pytest.mark.asyncio
async def test_missing_foreign_remote_revoked_and_user_tokens_cannot_watch(watcher):
    w=watcher
    assert (await get(w,headers={})).status_code==403
    assert (await get(w,client="192.0.2.17")).status_code==403
    assert (await get(w,headers=dict(w.headers, Authorization="Bearer "+w.auth.tokens.access_token))).status_code==403
    assert (await get(w,headers=dict(w.headers, **{"X-RKB-Service":"projects-hub-reader"}))).status_code==403
    ident, foreign_token = new_service_token()
    w.auth.provider.issue_service_credential(
        w.auth.p.admin, service_id="projects-hub-reader", token=foreign_token,
        scope={"operation":"knowledge_search", "provider":"projects_hub",
               "provider_tenant":"ph.fixture", "workspace_ids":["ws_fixture"]},
        expires_at=w.auth.now[0]+86400, reason="foreign synthetic principal")
    assert (await get(w,headers=dict(w.headers,Authorization="Bearer "+foreign_token))).status_code==403
    assert (await get(w,query={"ingestion_id":str(uuid4())})).status_code==404
    assert (await get(w,query={"ingestion_id":w.ingestion,"extra":"value"})).status_code==422
    w.auth.provider.revoke_service_credential(
        w.auth.p.admin,w.ident,expected_epoch=1,reason="synthetic revoked watcher")
    assert (await get(w)).status_code==403
    with pytest.raises(ValueError):
        service_scope({"operation":"import_activity","workspace_ids":["ws_fixture"]})


@pytest.mark.asyncio
async def test_status_preserves_reader_silence_but_pages_and_stage_refresh_it(watcher):
    w=watcher
    @asynccontextmanager
    async def access(_principal, **_scope):
        yield SimpleNamespace(authority=SimpleNamespace(person_id=w.actor),
                              context=object(),binding=object())
    async def receipt(*_):return object()
    async def check(*_):pass
    async def reply(_access, result, **_):return result
    async def pages(*_, **__):
        page=SimpleNamespace(
            data=b"image", physical_page_index=0,
            page_id=str(uuid5(UUID(w.source),"page:1:0")),
            mime_type="image/jpeg",native_blocks=(),native_text_info={"preview_render":{}})
        return SimpleNamespace(pages=[page],next_cursor="1")
    async def stage(*_):
        return BookIngestOutput(ingestion_id=w.ingestion,document_id=w.source,
            state="staged",message="synthetic stage",next_action="continue_pages")
    w.importer._access=access
    w.importer._receipt=receipt
    w.importer._check=check
    w.importer._reply=reply
    w.importer.originals=SimpleNamespace(pages=pages)
    async def journal_get(_key):
        pytest.fail('An unpublished page must not read an accepted journal stage')
    w.importer.native_intake=SimpleNamespace(stage=stage,spool=SimpleNamespace(get=journal_get))
    w.importer._native_status=stage
    case_readbacks = []
    async def case_status(*args):case_readbacks.append(args)
    w.importer._resume_unsubmitted_case=case_status
    with w.queue.connect() as db:
        db.execute('UPDATE rkb_source_intake_control SET last_operation_at=? WHERE ingestion_id=?',
                   (time.time()-21*60,w.ingestion))
    before=read_timestamp(w)
    for _ in range(2):
        await w.importer.book_ingest(command='status',principal=object(),ingestion_id=w.ingestion)
        assert read_timestamp(w)==before,'an observer must not restart the 20-minute reader silence clock'
        assert time.time()-read_timestamp(w)>20*60
    assert len(case_readbacks)==2, 'ordinary status performs readback without resetting reader work clock'
    await w.importer.book_pages(principal=object(),ingestion_id=w.ingestion)
    after_pages=read_timestamp(w)
    assert after_pages>before
    await w.importer.book_ingest(command="stage",principal=object(),
                                 ingestion_id=w.ingestion,payload={"pages":[]})
    after_stage=read_timestamp(w)
    assert after_stage>after_pages
    result=(await get(w)).json()
    assert result["last_operation_at"]!=None
    assert result["last_operation_at"].endswith("Z")
    assert result["accepted_pages"]==2


@pytest.mark.asyncio
@pytest.mark.parametrize("physical,cursor", [(9,"9"),(3,"4")])
async def test_finalized_unpublished_rejected_text_is_not_done(watcher,physical,cursor):
    w=watcher
    with w.queue.connect() as db:
        raw=db.execute("SELECT command_bytes FROM rkb_control_operations WHERE operation_key LIKE '%:text'").fetchone()[0]
        packet=json.loads(base64.b64decode(json.loads(raw)['payload_b64']))
        packet['component']='semantic'
        command=json.dumps({'payload_b64':base64.b64encode(json.dumps(packet).encode()).decode()}).encode()
        db.execute('INSERT INTO rkb_control_operations(source_id,person_id,operation_key,sequence,seal_state,apply_state,command_bytes) VALUES(?,?,?,?,?,?,?)',
            (w.source,w.actor,f'source-packet:{w.ingestion}:0:semantic',3,'ACCEPTED','APPLIED',command))
        synthetic_page_records(db,w,batch=1,physical=physical,sequence=4,text_state='REJECTED_PRECONDITION')
        db.execute("UPDATE rkb_native_source_intake_state SET phase='finalized',batch_count=2,published_batch_count=2,enriched_batch_count=2,rejected_batch_index=1")
        db.execute("UPDATE rkb_source_intake_control SET phase='finalized'")
    before=read_timestamp(w)
    result=(await get(w)).json()
    assert (result['state'],result['next_action'],result['next_cursor'])==('staged','continue_pages',cursor)
    assert result['accepted_pages']==2 and read_timestamp(w)==before


@pytest.mark.asyncio
@pytest.mark.parametrize('rejected_phase',['stage','text','semantic'])
async def test_rejected_packet_cursor_matches_native_without_skipping_unpublished_page(watcher,rejected_phase):
    w=watcher
    with w.queue.connect() as db:
        synthetic_page_records(db,w,batch=1,physical=9,sequence=3,
            text_state='APPLIED' if rejected_phase=='semantic' else 'REJECTED_PRECONDITION')
        if rejected_phase=='stage':
            db.execute("UPDATE rkb_control_operations SET apply_state='REJECTED_PRECONDITION' WHERE operation_key=?",
                (f'source-stage:{w.ingestion}:1:0',))
        db.execute("UPDATE rkb_native_source_intake_state SET batch_count=2,published_batch_count=2,"
                   "enriched_batch_count=2,rejected_batch_index=1")
        db.execute("UPDATE rkb_source_intake_control SET research_json=?",
            (json.dumps({'continuation':{'arguments':{'cursor':'10'}}}),))
    timestamp=read_timestamp(w)
    status=(await get(w)).json()
    assert status['next_cursor']==('10' if rejected_phase=='semantic' else '9')
    assert status['accepted_pages']==(3 if rejected_phase=='semantic' else 2)
    assert status['state']=='staged' and status['next_action']=='continue_pages'
    assert read_timestamp(w)==timestamp


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["applied", "durable", "pending", "unknown", "rejected", "foreign", "foreign_source", "unaccepted", "archival_unknown", "missing", "stage", "semantic"])
async def test_applied_catalog_does_not_hold_reader_or_rest_while_real_work_stays_pending(watcher, case):
    w=watcher
    key=f"source-catalog:{w.ingestion}:synthetic"
    if case=="stage":key=f"source-stage:{w.ingestion}:1:0"
    with w.queue.connect() as db:
        db.execute("ALTER TABLE rkb_control_operations ADD COLUMN outcome_state TEXT DEFAULT 'NOT_SENT'")
        db.execute("UPDATE rkb_native_source_intake_state SET pending_operation_key=?",(key,))
        if case=="semantic":db.execute("UPDATE rkb_native_source_intake_state SET enriched_batch_count=0")
        db.execute("INSERT INTO rkb_control_operations(source_id,person_id,operation_key,sequence,seal_state,apply_state,command_bytes,outcome_state) VALUES(?,?,?,?,?,?,?,?)",
            (str(uuid4()) if case=="foreign_source" else w.source,str(uuid4()) if case=="foreign" else w.actor,key,3,"NOT_SENT" if case=="unaccepted" else "ACCEPTED",
             {"pending":"NOT_SENT","unknown":"SENT_UNKNOWN","rejected":"REJECTED_PRECONDITION"}.get(case,"APPLIED"),
             json.dumps({"payload_b64":base64.b64encode(json.dumps({"ingestion_id":w.ingestion}).encode()).decode()}).encode(),"DURABLE" if case=="durable" else "SENT_UNKNOWN" if case=="archival_unknown" else "NOT_SENT"))
        if case=="missing":db.execute("DELETE FROM rkb_control_operations WHERE operation_key=?",(key,))
    original=read_timestamp(w)
    result=(await get(w)).json()
    expected=("staged","continue_pages") if case in ("applied","durable") else ("processing","wait")
    assert (result["state"],result["next_action"])==expected
    assert result["accepted_pages"]==2 and result["next_cursor"]=="9"
    assert read_timestamp(w)==original
    with w.queue.connect(write=False) as db:
        assert db.execute("SELECT pending_operation_key FROM rkb_native_source_intake_state").fetchone()[0]==key


@pytest.mark.asyncio
@pytest.mark.parametrize("work", ["none", "pending", "semantic"])
async def test_completion_intent_without_work_allows_reader_to_resume_finalize(watcher, work):
    w = watcher
    with w.queue.connect() as db:
        db.execute("UPDATE rkb_native_source_intake_state SET read_completion_requested=1")
        if work == "pending":
            db.execute("UPDATE rkb_native_source_intake_state SET pending_operation_key='finish-pending'")
        if work == "semantic":
            db.execute("UPDATE rkb_native_source_intake_state SET enriched_batch_count=0")
    original = read_timestamp(w)
    result = (await get(w)).json()
    expected = ("staged", "continue_pages") if work == "none" else ("processing", "wait")
    assert (result["state"], result["next_action"]) == expected
    assert result["accepted_pages"] == 2 and result["next_cursor"] == ("0" if work == "none" else "9")
    assert read_timestamp(w) == original
    with w.queue.connect(write=False) as db:
        assert db.execute("SELECT read_completion_requested FROM rkb_native_source_intake_state").fetchone()[0] == 1


@pytest.mark.asyncio
async def test_activity_credential_checks_run_off_the_event_loop(watcher, monkeypatch):
    """Each check decrypts the OAuth state file; on the loop it stalls WSS and other requests."""
    import threading
    provider = watcher.auth.provider
    seen = []
    for name in ("verify_service_credential", "service_credential_current"):
        original = getattr(provider, name)
        def wrapped(*args, _original=original, _name=name, **kwargs):
            seen.append((_name, threading.current_thread() is threading.main_thread()))
            return _original(*args, **kwargs)
        monkeypatch.setattr(provider, name, wrapped)
    assert (await get(watcher)).status_code == 200
    assert {name for name, _ in seen} == {"verify_service_credential", "service_credential_current"}
    assert not any(on_loop for _, on_loop in seen)


@pytest.mark.asyncio
@pytest.mark.parametrize('text_state,gap,cursor',[
    ('REJECTED_PRECONDITION',True,'9'),('APPLIED',True,'4'),
    ('REJECTED_PRECONDITION',False,'4')])
async def test_rejected_covered_correction_resumes_real_semantic_gap(watcher,text_state,gap,cursor):
    """A rejected duplicate must not force a covered page with accepted SEM to be replayed."""
    from regional_knowledge.kaggle_native_source_intake import NativeSourceIntake
    w=watcher
    with w.queue.connect() as db:
        raw=db.execute("SELECT command_bytes FROM rkb_control_operations WHERE operation_key LIKE '%:text'").fetchone()[0]
        packet=json.loads(base64.b64decode(json.loads(raw)['payload_b64']))
        packet['component']='semantic'
        command=json.dumps({'payload_b64':base64.b64encode(json.dumps(packet).encode()).decode()}).encode()
        db.execute('INSERT INTO rkb_control_operations(source_id,person_id,operation_key,sequence,seal_state,apply_state,command_bytes) VALUES(?,?,?,?,?,?,?)',
            (w.source,w.actor,f'source-packet:{w.ingestion}:0:semantic',3,'ACCEPTED','APPLIED',command))
        synthetic_page_records(db,w,batch=1,physical=3,sequence=4,text_state=text_state,
                               story_candidates=[{'candidate_key':'synthetic-duplicate'}])
        if gap:synthetic_page_records(db,w,batch=2,physical=9,sequence=6)
        db.execute('UPDATE rkb_native_source_intake_state SET rejected_batch_index=1')
    helper=object.__new__(NativeSourceIntake);helper.queue=w.queue
    async def entry(key):
        with w.queue.connect(write=False) as db:
            command=json.loads(db.execute('SELECT command_bytes FROM rkb_control_operations WHERE operation_key=?',(key,)).fetchone()[0])
        return SimpleNamespace(command=SimpleNamespace(payload=base64.b64decode(command['payload_b64'])))
    async def check(*args): pass
    helper._entry=entry;helper._check=check
    before=read_timestamp(w)
    row=dict(ingestion_id=w.ingestion,source_id=w.source,person_id=w.actor)
    native=await helper.applied_page_cursor(object(),row,rejected_batch=1)
    activity=(await get(w)).json()
    assert (native,activity['next_cursor'])==(cursor,cursor)
    assert activity['accepted_pages']==(3 if gap else 2) and read_timestamp(w)==before


@pytest.mark.asyncio
@pytest.mark.parametrize('missing', [0, 1])
async def test_finalized_missing_physical_page_uses_shared_progress_and_existing_cursor(watcher, missing):
    w=watcher
    with w.queue.connect() as db:
        db.execute('DELETE FROM rkb_control_operations')
        db.execute('UPDATE rkb_original_intakes SET receipt_json=?',(json.dumps({'page_count':3}),))
        for batch,physical in enumerate(i for i in range(3) if i!=missing):
            synthetic_page_records(db,w,batch=batch,physical=physical,sequence=batch*3+1)
            raw=db.execute('SELECT command_bytes FROM rkb_control_operations WHERE operation_key=?',(f'source-packet:{w.ingestion}:{batch}:text',)).fetchone()[0]
            packet=json.loads(base64.b64decode(json.loads(raw)['payload_b64']));packet['component']='semantic'
            command=json.dumps({'payload_b64':base64.b64encode(json.dumps(packet).encode()).decode()}).encode()
            db.execute('INSERT INTO rkb_control_operations(source_id,person_id,operation_key,sequence,seal_state,apply_state,command_bytes) VALUES(?,?,?,?,?,?,?)',
                (w.source,w.actor,f'source-packet:{w.ingestion}:{batch}:semantic',batch*3+3,'ACCEPTED','APPLIED',command))
        db.execute("UPDATE rkb_native_source_intake_state SET phase='finalized',read_completion_requested=1")
        db.execute("UPDATE rkb_source_intake_control SET phase='finalized'")
    before=read_timestamp(w)
    result=(await get(w)).json()
    assert (result['state'],result['next_action'],result['next_cursor'])==('staged','continue_pages',str(missing))
    assert result['accepted_pages']==2 and read_timestamp(w)==before


@pytest.mark.asyncio
@pytest.mark.parametrize('runtime_state', ['starting', 'draining', 'ready', 'expired', 'resting', None])
async def test_activity_waits_for_existing_runtime_but_preserves_cold_demand(watcher, runtime_state):
    w = watcher
    before = read_timestamp(w)
    with w.queue.connect() as db:
        run_id = w.queue._new_run(db, time.time())
        db.execute('UPDATE runs SET status=? WHERE id=?', ('expired' if runtime_state=='resting' else runtime_state or 'expired', run_id))
        db.execute('UPDATE control SET current_run=? WHERE id=1',
                   (run_id if runtime_state not in (None,'resting') else None,))
        if runtime_state=='resting':
            db.execute('UPDATE runs SET ready_at=? WHERE id=?',(time.time()-60,run_id))
            db.execute('INSERT INTO bge_provider_terminal_receipts VALUES(?,?)',
                       (run_id,json.dumps({'observed_at':time.time()})))
    result = (await get(w)).json()
    expected = ('processing', 'wait') if runtime_state in ('starting', 'draining') else ('staged', 'continue_pages')
    assert (result['state'], result['next_action']) == expected
    assert result['accepted_pages'] == 2 and read_timestamp(w) == before
    with w.queue.connect() as db:
        db.execute("UPDATE runs SET status='ready' WHERE id=?", (run_id,))
        db.execute('UPDATE control SET current_run=? WHERE id=1',(run_id,))
    resumed = (await get(w)).json()
    assert (resumed['state'], resumed['next_action']) == ('staged', 'continue_pages')
    assert resumed['accepted_pages'] == 2 and resumed['last_operation_at'] == result['last_operation_at']
