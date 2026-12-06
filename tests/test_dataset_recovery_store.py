import base64
from contextlib import asynccontextmanager,contextmanager
import hashlib
import json
from types import SimpleNamespace as NS

import pytest

from regional_knowledge.dataset_recovery_store import DatasetRecoveryStore,DatasetSnapshotTransport
from regional_knowledge.kaggle_dataset_base import DatasetCheckpoint,DatasetFile
from regional_knowledge.kaggle_pg_snapshot_native import BlobRef,encode,sha
from regional_knowledge.recovery_journal import ObjectRef,JournalUnknown
from test_kaggle_dataset_tickets import Queue
from test_control_spool import env,accept,people,receipt


def prepared(tmp_path):
    queue=Queue(tmp_path/'queue.sqlite');prefix='recovery/v1/'+sha(b'stream')+'/'
    original=b'original accepted command'
    journal=encode(dict(codec='rkb.dataset-journal.v1',objects=[dict(key=prefix+'commands/one',
        data_b64=base64.b64encode(original).decode(),token='native-original-token')]))
    control=encode(dict(codec='rkb.source-base-control.v1',database_generation='db',sequence=7))
    ckey=prefix+'source-base-control/'+sha(control)
    manifest=encode(dict(database_generation='db',applied_sequence=7,
        blob=dict(size=len(b'archive never read by Dev'),sha256=sha(b'archive never read by Dev')),
        source_control=dict(key=ckey,sha256=sha(control),length=len(control))))
    def pin(name,data):return DatasetFile(name,len(data),sha(data))
    checkpoint=DatasetCheckpoint('fixture-owner','rkb-pg-checkpoint',1,'db',7,
        pin('base-manifest.json',manifest),pin('pg.blob',b'archive never read by Dev'),
        pin('source-control.json',control),pin('journal-control.json',journal))
    mref=ObjectRef(prefix+'snapshots/manifests/'+sha(manifest),sha(manifest),len(manifest),7)
    class Guard:
        current=True
        def bind_store(self,store):self.store=store
        @asynccontextmanager
        async def __call__(self,generation):
            if not self.current or generation!='writer':raise PermissionError('stale writer')
            yield
    guard=Guard();reads=[]
    class Publisher:
        ref='fixture-owner/rkb-pg-checkpoint'
        def read_control(self,file,*,version):
            assert version==1 and file.name!='pg.blob'
            reads.append(file.name)
            return {'base-manifest.json':manifest,'source-control.json':control,'journal-control.json':journal}[file.name]
    with queue.connect() as db:
        db.execute('CREATE TABLE runs(id TEXT,started REAL,ready_at REAL,diagnostics TEXT NOT NULL DEFAULT \'{}\',status TEXT NOT NULL DEFAULT \'ready\')')
        db.execute('CREATE TABLE control(id INTEGER PRIMARY KEY,current_run TEXT,successor TEXT)')
        db.execute('CREATE TABLE rkb_writer_control(id INTEGER PRIMARY KEY,storage_sha256 TEXT)')
        db.execute("INSERT INTO rkb_writer_control VALUES(1,'original-s3-authority')")
        db.execute('CREATE TABLE rkb_dataset_seed(operation_key TEXT PRIMARY KEY,provider_ref TEXT,state TEXT,package_json TEXT,version INTEGER)')
        db.execute('INSERT INTO rkb_dataset_seed VALUES(?,?,?,?,?)',('seed',Publisher.ref,'published',
            json.dumps(dict(manifest_sha256=sha(manifest),database_generation='db',base_sequence=7)),1))
    store=DatasetRecoveryStore(queue,checkpoint=checkpoint,manifest_ref=mref,publisher=Publisher(),writer_guard=guard,stream='stream')
    return NS(store=store,q=queue,guard=guard,prefix=prefix,checkpoint=checkpoint,ref=mref,reads=reads,publisher=Publisher())


@pytest.mark.asyncio
@pytest.mark.parametrize('case',['newer','regressed','different_database','control_mismatch'])
async def test_explicit_newer_restore_input_never_promotes_saved(tmp_path,case):
    from dataclasses import replace
    from regional_knowledge.recovery_journal import JournalConflict
    p=prepared(tmp_path);sequence=6 if case=='regressed' else 8
    generation='another-db' if case=='different_database' else 'db'
    control=encode(dict(codec='rkb.source-base-control.v1',database_generation=generation,sequence=sequence))
    control_key=p.prefix+'source-base-control/'+sha(control)
    manifest=encode(dict(database_generation=generation,applied_sequence=sequence,
        source_control=dict(key=control_key,sha256='0'*64 if case=='control_mismatch' else sha(control),length=len(control))))
    candidate=replace(p.checkpoint,dataset_version=2,database_generation=generation,base_sequence=sequence,
        manifest=DatasetFile('base-manifest.json',len(manifest),sha(manifest)),
        control=DatasetFile('source-control.json',len(control),sha(control)))
    ref=ObjectRef(p.prefix+'snapshots/manifests/'+sha(manifest),sha(manifest),len(manifest),sequence)
    reads=[]
    class Publisher:
        ref=p.publisher.ref
        def read_control(self,file,*,version):
            assert version==2 and file.name!='journal-control.json'
            reads.append(file.name)
            return {'base-manifest.json':manifest,'source-control.json':control}[file.name]
    if case!='newer':
        with pytest.raises(JournalConflict):
            DatasetRecoveryStore(p.q,checkpoint=candidate,manifest_ref=ref,publisher=Publisher(),writer_guard=p.guard,stream='stream')
        assert p.store.latest_checkpoint==p.checkpoint
        return
    restored=DatasetRecoveryStore(p.q,checkpoint=candidate,manifest_ref=ref,publisher=Publisher(),writer_guard=p.guard,stream='stream')
    assert restored.checkpoint==candidate and restored.latest_checkpoint==p.checkpoint
    assert sorted(reads)==['base-manifest.json','source-control.json']
    assert (await restored.read(ref.key,max_bytes=4096)).data==manifest
    assert (await restored.read(control_key,max_bytes=4096)).data==control
    assert (await restored.read(p.prefix+'commands/one',max_bytes=100)).data==b'original accepted command'
    assert DatasetSnapshotTransport(restored).matches(BlobRef('dataset-blobs/op/'+candidate.archive.name,
        candidate.archive.size,candidate.archive.sha256,'etag'))


@pytest.mark.asyncio
@pytest.mark.parametrize('corrupted',[False,True])
async def test_selected_input_uses_retained_metadata_after_provider_version_prune(tmp_path,corrupted):
    from dataclasses import replace
    from regional_knowledge.recovery_journal import JournalConflict
    p=prepared(tmp_path)
    control=encode(dict(codec='rkb.source-base-control.v1',database_generation='db',sequence=8))
    key=p.prefix+'source-base-control/'+sha(control)
    manifest=encode(dict(database_generation='db',applied_sequence=8,
        source_control=dict(key=key,sha256=sha(control),length=len(control))))
    ref=ObjectRef(p.prefix+'snapshots/manifests/'+sha(manifest),sha(manifest),len(manifest),8)
    candidate=replace(p.checkpoint,dataset_version=2,base_sequence=8,
        manifest=DatasetFile('base-manifest.json',len(manifest),sha(manifest)),
        control=DatasetFile('source-control.json',len(control),sha(control)))
    with p.q.connect() as db:
        for k,raw in [(ref.key,manifest),(key,b'corrupt' if corrupted else control)]:
            db.execute('INSERT INTO rkb_dataset_recovery_objects VALUES(?,?,?,?,?)',
                (p.store.storage_identity,k,raw,'dataset:2:verified',2))
    class Publisher:
        ref=p.publisher.ref
        def read_control(self,*a,**kw):raise AssertionError('deleted provider version must not be read')
    if corrupted:
        with pytest.raises(JournalConflict,match='metadata_binding_changed'):
            DatasetRecoveryStore(p.q,checkpoint=candidate,manifest_ref=ref,publisher=Publisher(),
                writer_guard=p.guard,stream='stream')
    else:
        restored=DatasetRecoveryStore(p.q,checkpoint=candidate,manifest_ref=ref,publisher=Publisher(),
            writer_guard=p.guard,stream='stream')
        assert (await restored.read(ref.key,max_bytes=4096)).data==manifest
        assert restored.latest_checkpoint==p.checkpoint  # Restore input is not a Saved promotion.


@pytest.mark.asyncio
async def test_pending_write_work_does_not_scale_with_saved_journal_history(tmp_path,monkeypatch):
    p=prepared(tmp_path);key=p.prefix+'outcomes/pending'
    assert await p.store.compare_and_swap(key,b'pending',expected_token=None,writer_generation='writer')
    connect=p.q.connect
    async def measured_write():
        old=await p.store.read(key,max_bytes=100);steps=0
        def progress():
            nonlocal steps
            steps+=1
            return 0
        @contextmanager
        def measured_connect(write=True):
            with connect(write=write) as db:
                db.set_progress_handler(progress,1)
                try:yield db
                finally:db.set_progress_handler(None,0)
        with monkeypatch.context() as patch:
            patch.setattr(p.q,'connect',measured_connect)
            assert await p.store.compare_and_swap(key,b'pending',expected_token=old.token,
                writer_generation='writer')
        return steps
    small=await measured_write()
    with connect() as db:
        db.executemany('INSERT INTO rkb_dataset_recovery_objects VALUES(?,?,?,?,1)',
            [(p.store.storage_identity,p.prefix+'commands/saved-'+str(i),b'covered history',str(i))
                for i in range(4096)])
    large=await measured_write()
    assert large<=small*2  # Fixed pending work, independent of thousands of covered objects.
    pending=await p.store.read(key,max_bytes=100)
    assert pending.data==b'pending' and not p.store.remote_durable(key,pending.data)
    old=await p.store.read(p.prefix+'commands/saved-0',max_bytes=100)
    assert old.data==b'covered history' and p.store.remote_durable(p.prefix+'commands/saved-0',old.data)


@pytest.mark.asyncio
async def test_dataset_metadata_restores_original_objects_and_stages_new_bytes_pending(tmp_path):
    p=prepared(tmp_path);store=p.store
    assert sorted(p.reads)==['base-manifest.json','journal-control.json','source-control.json']
    old=await store.read(p.prefix+'commands/one',max_bytes=100)
    assert old.data==b'original accepted command' and old.token=='native-original-token'
    assert store.remote_durable(p.prefix+'commands/one',old.data)
    assert store.allows_storage_transition('original-s3-authority')
    assert not store.allows_storage_transition('another-authority')
    key=p.prefix+'outcomes/one'
    assert await store.compare_and_swap(key,b'new outcome',expected_token=None,writer_generation='writer')
    new=await store.read(key,max_bytes=100)
    assert new.token.startswith('pending:') and not store.remote_durable(key,new.data)
    assert not await store.compare_and_swap(key,b'overwrite',expected_token=None,writer_generation='writer')
    assert await store.compare_and_swap(key,b'reconciled',expected_token=new.token,writer_generation='writer')
    # An API-only restart retains the locally pending continuation.
    again=DatasetRecoveryStore(p.q,checkpoint=p.checkpoint,manifest_ref=p.ref,publisher=p.publisher,writer_guard=p.guard,stream='stream')
    assert (await again.read(key,max_bytes=100)).data==b'reconciled'
    assert len(p.reads)==3
    p.guard.current=False
    with pytest.raises(PermissionError):
        await store.compare_and_swap(key,b'stale',expected_token=new.token,writer_generation='writer')


@pytest.mark.asyncio
async def test_local_outcome_does_not_become_remote_receipt_until_checkpoint_covers_bytes(env):
    e=env;seal=await accept(e);native=receipt(e.cmd)
    e.store.remote_durable=lambda key,data:False
    with pytest.raises(JournalUnknown,match='outcome_pending_dataset_checkpoint'):
        await e.journal.record_outcome(seal,command=e.cmd,database_generation='db-source',
            outcome=native.outcome,writer_generation='writer-1')
    assert await e.journal.remote_outcome(e.cmd.operation_key) is None
    e.store.remote_durable=lambda key,data:True
    remote=await e.journal.record_outcome(seal,command=e.cmd,database_generation='db-source',
        outcome=native.outcome,writer_generation='writer-1')
    assert remote.command_sha256==sha(e.cmd.encode())
    assert (await e.journal.remote_outcome(e.cmd.operation_key)) is not None


@pytest.mark.asyncio
async def test_dataset_transport_requires_exact_archive_pin(tmp_path):
    p=prepared(tmp_path);pin=p.checkpoint.archive;transport=DatasetSnapshotTransport(p.store)
    blob=BlobRef('dataset-blobs/operation/'+pin.name,pin.size,pin.sha256,'native-etag')
    await transport.verify(blob)
    assert not transport.matches(BlobRef(blob.key,blob.size+1,blob.sha256,blob.native_version))


@pytest.mark.asyncio
async def test_fresh_saved_after_collection_restores_exact_outcomes_and_preaccepted_tail(tmp_path):
    from dataclasses import replace
    from regional_knowledge.recovery_journal import RecoveryJournal,JournalConflict
    from test_recovery_journal import command

    p=prepared(tmp_path);journal=RecoveryJournal(p.store,stream='stream')
    commands=[command(n) for n in range(1,9)]
    accepted=await journal.seal(commands,predecessor=None,writer_generation='writer')
    for cmd in commands[:7]:
        with pytest.raises(JournalUnknown,match='outcome_pending_dataset_checkpoint'):
            await journal.record_outcome(accepted,command=cmd,database_generation='db',
                outcome=b'exact committed outcome',writer_generation='writer')
    files={name:p.publisher.read_control(file,version=1) for name,file in (
        ('base-manifest.json',p.checkpoint.manifest),('source-control.json',p.checkpoint.control))}
    files['journal-control.json']=p.store.export_control()
    class Published:
        ref=p.publisher.ref
        def read_control(self,file,*,version):
            return files[file.name]
    publisher=Published();p.store.publisher=publisher
    checkpoint=replace(p.checkpoint,dataset_version=2,
        journal=DatasetFile('journal-control.json',len(files['journal-control.json']),sha(files['journal-control.json'])))
    native=dict(dataset_ref=publisher.ref,dataset_version=2,base_sequence=7,
        archive_sha256=checkpoint.archive.sha256,archive_size=checkpoint.archive.size)
    p.store.promote(checkpoint,native,manifest_ref=p.ref)
    assert await p.store.read(p.prefix+'commands/'+sha(commands[0].operation_key.encode()),max_bytes=10000) is None
    assert await journal.seal(commands,predecessor=None,writer_generation='writer')==accepted
    assert await journal._accepted_command_bytes(commands[0].operation_key)==commands[0].encode()
    # The local and next Saved representations both omit covered duplicate bindings.
    files['journal-control.json']=p.store.export_control()
    checkpoint=replace(checkpoint,dataset_version=3,
        journal=DatasetFile('journal-control.json',len(files['journal-control.json']),sha(files['journal-control.json'])))
    queue=Queue(tmp_path/'fresh-restore.sqlite')
    with queue.connect() as db:
        db.execute('CREATE TABLE rkb_writer_control(id INTEGER PRIMARY KEY,storage_sha256 TEXT)')
        db.execute("INSERT INTO rkb_writer_control VALUES(1,'original-s3-authority')")
    restored_store=DatasetRecoveryStore(queue,checkpoint=checkpoint,manifest_ref=p.ref,
        publisher=publisher,writer_guard=p.guard,stream='stream')
    restored=RecoveryJournal(restored_store,stream='stream')
    assert await restored_store.read(p.prefix+'commands/'+sha(commands[0].operation_key.encode()),max_bytes=10000) is None
    for cmd in commands[:7]:
        original=await journal.record_outcome(accepted,command=cmd,database_generation='db',
            outcome=b'exact committed outcome',writer_generation='writer')
        replay=await restored.record_outcome(accepted,command=cmd,database_generation='db',
            outcome=b'exact committed outcome',writer_generation='writer')
        assert replay==original
    with pytest.raises(JournalConflict):
        await restored.seal([replace(commands[0],sequence=9)],predecessor=await restored.head(),writer_generation='writer')
    # The tail was accepted before collection, but its committed result arrived
    # after Saved. Both original and fresh restore retain exactly those bytes.
    for target in (journal,restored):
        with pytest.raises(JournalUnknown,match='outcome_pending_dataset_checkpoint'):
            await target.record_outcome(accepted,command=commands[-1],database_generation='db',
                outcome=b'exact later tail outcome',writer_generation='writer')
    key=p.prefix+'outcomes/'+sha(commands[-1].operation_key.encode())
    assert (await p.store.read(key,max_bytes=10000)).data==(await restored_store.read(key,max_bytes=10000)).data


@pytest.mark.asyncio
@pytest.mark.parametrize('producer',['export_control','legacy_seed'])
@pytest.mark.parametrize('retirement_fails',[False,True])
async def test_native_verified_checkpoint_promotes_only_exact_captured_bytes_and_lost_ack_is_idempotent(tmp_path,producer,retirement_fails):
    from dataclasses import replace
    from regional_knowledge.recovery_journal import JournalConflict
    p=prepared(tmp_path);store=p.store;key=p.prefix+'outcomes/new'
    assert await store.compare_and_swap(key,b'captured',expected_token=None,writer_generation='writer')
    captured=await store.read(key,max_bytes=100)
    duplicate=p.prefix+'commands/collectable'
    assert await store.put_if_absent(duplicate,b'duplicate already retained in its sealed segment')
    assert await store.put_if_absent(p.prefix+'outcomes/collectable',encode(dict(sequence=8)))
    assert await store.put_if_absent(p.prefix+'accepted/sequences/8',encode(dict(manifest=dict(sha256='d'*64))))
    assert await store.put_if_absent(p.prefix+'accepted/manifests/'+'d'*64,b'accepted proof')
    for index in range(129):
        suffix='z-bounded-'+str(index)
        assert await store.put_if_absent(p.prefix+'commands/'+suffix,b'duplicate binding')
        assert await store.put_if_absent(p.prefix+'outcomes/'+suffix,encode(dict(sequence=8)))
    unindexed=p.prefix+'commands/legacy'
    assert await store.put_if_absent(unindexed,b'legacy command without accepted locator')
    assert await store.put_if_absent(p.prefix+'outcomes/legacy',b'legacy untyped outcome; keep its command')
    keep=p.prefix+'commands/not-yet-saved-outcome'
    assert await store.put_if_absent(keep,b'accepted command whose outcome is not Saved')
    with p.q.connect() as db:
        db.executemany('INSERT INTO rkb_dataset_recovery_objects VALUES(?,?,?,?,1)',
            [(store.storage_identity,p.prefix+'commands/covered-'+str(i),b'x'*16384,'token-'+str(i)) for i in range(128)])
    escaped=p.prefix+'commands/escaped-},{"data_b64":\\'
    assert await store.put_if_absent(escaped,b'pending escaped key')
    if producer=='export_control':
        journal=store.export_control()
    else:
        from regional_knowledge.kaggle_dataset_seed import SourceDatasetSeed
        class LegacyStore:
            bucket='fixture';prefix=p.prefix
            def __init__(self):self.client=self
            def list_objects_v2(self,**kwargs):
                with p.q.connect(write=False) as db:
                    rows=db.execute('SELECT key,length(data) size FROM rkb_dataset_recovery_objects WHERE storage=? ORDER BY key',
                        (store.storage_identity,)).fetchall()
                return dict(Contents=[dict(Key=r['key'],Size=r['size']) for r in rows],IsTruncated=False)
            async def read(self,key,**kwargs):return await store.read(key,**kwargs)
        seed=SourceDatasetSeed.__new__(SourceDatasetSeed)
        seed.startup=NS(config=NS(spool=NS(journal=NS(store=LegacyStore()))))
        journal=await seed._journal_control()
    control=encode(dict(codec='rkb.source-base-control.v1',database_generation='db',sequence=8))
    assert await store.put_if_absent(p.prefix+'outcomes/not-yet-saved-outcome',encode(dict(sequence=8)))
    manifest=encode(dict(database_generation='db',applied_sequence=8,
        blob=dict(size=p.checkpoint.archive.size,sha256=p.checkpoint.archive.sha256),
        source_control=dict(key=p.prefix+'source-base-control/'+sha(control),sha256=sha(control),length=len(control))))
    ref=ObjectRef(p.prefix+'snapshots/manifests/'+sha(manifest),sha(manifest),len(manifest),8)
    checkpoint=replace(p.checkpoint,dataset_version=2,base_sequence=8,
        manifest=DatasetFile('base-manifest.json',len(manifest),sha(manifest)),
        control=DatasetFile('source-control.json',len(control),sha(control)),
        journal=DatasetFile('journal-control.json',len(journal),sha(journal)))
    original=p.publisher.read_control
    class Published:
        ref=p.publisher.ref
        def read_control(self,file,*,version):
            assert version==2
            return memoryview({'journal-control.json':journal,'base-manifest.json':manifest,'source-control.json':control}[file.name]).tobytes()
    store.publisher=Published()
    expected=dict(dataset_ref=Published.ref,dataset_version=2,base_sequence=8,
        archive_sha256=checkpoint.archive.sha256,archive_size=checkpoint.archive.size)
    with pytest.raises(JournalConflict,match='native_snapshot_readback_changed'):
        store.promote(checkpoint,dict(expected,archive_sha256='0'*64),manifest_ref=ref)
    assert not store.remote_durable(key,b'captured') and store.latest_checkpoint.dataset_version==1
    assert (await store.read(duplicate,max_bytes=100)) is not None
    valid_journal=journal
    for invalid_item in (None,dict(key=p.prefix+'commands/one',token='native-original-token',data_b64='not base64!')):
        document=json.loads(valid_journal);document['objects'][0]=invalid_item
        journal=encode(document)
        broken=replace(checkpoint,journal=DatasetFile('journal-control.json',len(journal),sha(journal)))
        with pytest.raises((TypeError,ValueError)):
            store.promote(broken,expected,manifest_ref=ref)
        assert store.latest_checkpoint.dataset_version==1
    journal=valid_journal
    with p.q.connect() as db:
        db.execute('CREATE TABLE redundant_coverage_writes(key TEXT)')
        db.execute('''CREATE TRIGGER record_covered_rewrite AFTER UPDATE ON rkb_dataset_recovery_objects
            WHEN OLD.covered_version IS NOT NULL BEGIN
            INSERT INTO redundant_coverage_writes VALUES(OLD.key); END''')
    if retirement_fails:
        with p.q.connect() as db:
            db.execute("CREATE TRIGGER reject_cleanup BEFORE DELETE ON rkb_dataset_recovery_objects BEGIN SELECT RAISE(FAIL,'cleanup unavailable'); END")
    import tracemalloc
    tracemalloc.start()
    try:
        store.promote(checkpoint,expected,manifest_ref=ref)
        peak=tracemalloc.get_traced_memory()[1]
    finally:tracemalloc.stop()
    assert peak<len(journal)*1.5
    assert store.remote_durable(escaped,b'pending escaped key')
    assert store.remote_durable(key,b'captured') and store.latest_checkpoint==checkpoint
    assert ((await store.read(duplicate,max_bytes=100)) is not None)==retirement_fails
    with p.q.connect(write=False) as db:
        assert db.execute('SELECT count(*) FROM rkb_dataset_recovery_objects WHERE storage=? AND key LIKE ?',
            (store.storage_identity,p.prefix+'commands/z-bounded-%')).fetchone()[0]==(129 if retirement_fails else 2)
    assert (await store.read(keep,max_bytes=100)) is not None
    assert (await store.read(unindexed,max_bytes=100)) is not None
    assert duplicate.encode() not in store.export_control()
    with p.q.connect(write=False) as db:
        assert db.execute('SELECT count(*) FROM redundant_coverage_writes').fetchone()[0]==0
    assert store.remote_durable(p.prefix+'commands/one',b'original accepted command')
    assert await store.compare_and_swap(key,b'after checkpoint',expected_token=captured.token,writer_generation='writer')
    store.promote(checkpoint,expected,manifest_ref=ref)  # Lost promotion ACK.
    with p.q.connect(write=False) as db:
        assert db.execute('SELECT count(*) FROM rkb_dataset_recovery_objects WHERE storage=? AND key LIKE ?',
            (store.storage_identity,p.prefix+'commands/z-bounded-%')).fetchone()[0]==(129 if retirement_fails else 2)
    assert not store.remote_durable(key,b'after checkpoint')
    assert not store.remote_durable(key,b'captured')


@pytest.mark.asyncio
async def test_control_inventory_revision_is_exact_and_excludes_other_namespaces(tmp_path):
    p=prepared(tmp_path);store=p.store
    assert store.pending_control() is None
    assert await store.put_if_absent(p.prefix+'outcomes/one',b'pending outcome')
    assert store.pending_outcomes() and store.pending_control() is None
    key=p.prefix+'control/expert-requests/one/result'
    assert await store.compare_and_swap(key,b'exact bytes',expected_token=None,writer_generation='writer')
    first=store.pending_control();obj=await store.read(key,max_bytes=100)
    assert first==store.pending_control()
    assert not await store.compare_and_swap(key,b'no CAS',expected_token=None,writer_generation='writer')
    assert first==store.pending_control()
    assert await store.compare_and_swap(key,obj.data,expected_token=obj.token,writer_generation='writer')
    assert first!=store.pending_control()  # Late same-byte write has a new CAS identity.


@pytest.mark.asyncio
async def test_export_is_canonical_and_bounded_across_pages(tmp_path,monkeypatch):
    import regional_knowledge.dataset_recovery_store as module
    p=prepared(tmp_path);store=p.store
    monkeypatch.setattr(module,'CONTROL_PAGE_SIZE',2)
    for n in range(5):
        assert await store.put_if_absent(p.prefix+'control/expert-requests/'+str(n)+'/result',b'bytes')
    assert await store.put_if_absent(p.prefix+'snapshots/private',b'not exported')
    raw=store.export_control();value=json.loads(raw)
    assert raw==encode(value)
    assert not any('/snapshots/' in item['key'] for item in value['objects'])
    assert len([item for item in value['objects'] if '/control/' in item['key']])==5
    assert store.pending_control() is not None


@pytest.mark.asyncio
async def test_promotion_fences_writer_retirement_and_competing_pointer_after_readback(tmp_path):
    from dataclasses import replace
    from regional_knowledge.recovery_journal import JournalConflict
    p=prepared(tmp_path);store=p.store
    key=p.prefix+'control/expert-requests/one/result'
    assert await store.compare_and_swap(key,b'pending',expected_token=None,writer_generation='writer')
    journal=store.export_control()
    checkpoint=replace(p.checkpoint,dataset_version=2,
        journal=DatasetFile('journal-control.json',len(journal),sha(journal)))
    original=p.publisher;state={'current':True,'compete':False}
    class Publisher:
        ref=original.ref
        def read_control(self,file,*,version):
            assert version==2
            if file.name=='journal-control.json':return journal
            result=original.read_control(file,version=1)
            if file.name=='source-control.json':
                state['current']=False
                if state['compete']:
                    with p.q.connect() as db:
                        db.execute('UPDATE rkb_dataset_recovery_store SET latest_json=? WHERE storage=?',
                            (json.dumps(replace(checkpoint,dataset_version=3).wire()),store.storage_identity))
            return result
    store.publisher=Publisher()
    native=dict(dataset_ref=Publisher.ref,dataset_version=2,base_sequence=7,
        archive_sha256=checkpoint.archive.sha256,archive_size=checkpoint.archive.size)
    with pytest.raises(JournalConflict,match='writer_changed'):
        store.promote(checkpoint,native,manifest_ref=p.ref,current=lambda:state['current'])
    assert store.latest_checkpoint.dataset_version==1 and not store.remote_durable(key,b'pending')
    state.update(current=True,compete=True)
    with pytest.raises(JournalConflict,match='promotion_predecessor'):
        store.promote(checkpoint,native,manifest_ref=p.ref,current=lambda:state['current'])
    assert store.latest_checkpoint.dataset_version==3 and not store.remote_durable(key,b'pending')


def test_control_journal_over_64_mib_and_10000_objects_restores_byte_for_byte(tmp_path):
    """Pure SQLite/publisher fixture: no Dataset, PG, or remote effects."""
    from dataclasses import replace
    from test_kaggle_dataset_tickets import Queue

    p = prepared(tmp_path)
    data = b'journal payload-' + b'x' * 6000
    with p.q.connect() as db:
        db.executemany(
            'INSERT INTO rkb_dataset_recovery_objects VALUES(?,?,?,?,NULL)',
            ((p.store.storage_identity, p.prefix + f'control/bulk/{n:05d}',
              data + n.to_bytes(2, 'big'), f'original-token-{n}')
             for n in range(10001)),
        )
    exported = p.store.export_control()
    assert len(exported) > 64 * 1024**2
    assert len(json.loads(exported)['objects']) > 10000
    assert p.store.pending_control() is not None

    pin = DatasetFile('journal-control.json', len(exported), sha(exported))
    checkpoint = replace(p.checkpoint, journal=pin)
    assert DatasetCheckpoint.from_wire(checkpoint.wire()) == checkpoint

    class Publisher:
        ref = p.publisher.ref

        def read_control(self, file, *, version):
            assert version == checkpoint.dataset_version
            raw = exported if file.name == 'journal-control.json' else (
                p.publisher.read_control(file, version=version))
            assert (len(raw), sha(raw)) == (file.size, file.sha256)
            return raw

    restored_queue = Queue(tmp_path / 'restored.sqlite')
    with restored_queue.connect() as db:
        db.execute('CREATE TABLE rkb_writer_control(id INTEGER PRIMARY KEY,storage_sha256 TEXT)')
        db.execute("INSERT INTO rkb_writer_control VALUES(1,'original-s3-authority')")
    restored = DatasetRecoveryStore(restored_queue, checkpoint=checkpoint,
        manifest_ref=p.ref, publisher=Publisher(), writer_guard=p.guard, stream='stream')
    assert restored.export_control() == exported
    assert restored.pending_control() is None  # Saved objects are no longer pending.
    with restored_queue.connect(write=False) as db:
        row = db.execute('SELECT data,token,covered_version FROM rkb_dataset_recovery_objects '
            'WHERE storage=? AND key=?',
            (restored.storage_identity, p.prefix + 'control/bulk/10000')).fetchone()
    assert bytes(row['data']) == data + (10000).to_bytes(2, 'big')
    assert row['token'] == 'original-token-10000'
    assert row['covered_version'] == checkpoint.dataset_version


@pytest.mark.asyncio
@pytest.mark.parametrize('metadata',['covered','missing','pending','later','corrupt'])
async def test_submitted_older_base_restart_preserves_verified_saved_and_pending(tmp_path,metadata):
    from dataclasses import replace
    from regional_knowledge.recovery_journal import JournalConflict
    p=prepared(tmp_path)
    # A later native-verified Saved advances while a submitted notebook pins v1.
    files={'journal-control.json':p.store.export_control(),
        'base-manifest.json':p.publisher.read_control(p.checkpoint.manifest,version=1),
        'source-control.json':p.publisher.read_control(p.checkpoint.control,version=1)}
    class Published:
        ref=p.publisher.ref
        def read_control(self,file,*,version):return files[file.name]
    archive=DatasetFile('later-pg.blob',17,'9'*64)
    document=json.loads(files['base-manifest.json'])
    document['blob']=dict(size=archive.size,sha256=archive.sha256)
    files['base-manifest.json']=encode(document)
    manifest=DatasetFile('base-manifest.json',len(files['base-manifest.json']),sha(files['base-manifest.json']))
    saved_ref=ObjectRef(p.prefix+'snapshots/manifests/'+manifest.sha256,manifest.sha256,manifest.size,7)
    saved=replace(p.checkpoint,dataset_version=2,manifest=manifest,archive=archive,
        journal=DatasetFile('journal-control.json',len(files['journal-control.json']),sha(files['journal-control.json'])))
    p.store.publisher=Published()
    p.store.promote(saved,dict(dataset_ref=p.publisher.ref,dataset_version=2,base_sequence=7,
        archive_sha256=saved.archive.sha256,archive_size=saved.archive.size),manifest_ref=saved_ref)
    # Match a subsequent API boot that has already selected the latest Saved.
    DatasetRecoveryStore(p.q,checkpoint=saved,manifest_ref=saved_ref,publisher=p.store.publisher,
        writer_guard=p.guard,stream='stream')
    pending=p.prefix+'outcomes/after-saved'
    assert await p.store.put_if_absent(pending,b'keep pending bytes')
    with p.q.connect() as db:
        before=tuple(db.execute('SELECT checkpoint_json,latest_json FROM rkb_dataset_recovery_store').fetchone())
        if metadata=='missing':db.execute('DELETE FROM rkb_dataset_recovery_objects WHERE key=?',(p.ref.key,))
        if metadata in ('pending','later'):
            db.execute('UPDATE rkb_dataset_recovery_objects SET covered_version=? WHERE key=?',
                (None if metadata=='pending' else 2,p.ref.key))
        if metadata=='corrupt':db.execute('UPDATE rkb_dataset_recovery_objects SET data=? WHERE key=?',(b'corrupt',p.ref.key))
    class NoProviderReads:
        ref=p.publisher.ref
        def read_control(self,*a,**kw):raise AssertionError('retained old pin must not fetch provider bytes')
    def restart():return DatasetRecoveryStore(p.q,checkpoint=p.checkpoint,manifest_ref=p.ref,
        publisher=NoProviderReads(),writer_guard=p.guard,stream='stream')
    if metadata!='covered':
        with pytest.raises(JournalConflict):restart()
        return
    restored=restart()
    assert restored.checkpoint==p.checkpoint and restored.latest_checkpoint==saved
    transport=DatasetSnapshotTransport(restored)
    pin=p.checkpoint.archive
    assert transport.matches(BlobRef('dataset-blobs/op/'+pin.name,pin.size,pin.sha256,'native'))
    assert not transport.matches(BlobRef('dataset-blobs/op/'+archive.name,archive.size,archive.sha256,'native'))
    assert (await restored.read(pending,max_bytes=100)).data==b'keep pending bytes'
    assert not restored.remote_durable(pending,b'keep pending bytes')
    with p.q.connect(write=False) as db:
        assert tuple(db.execute('SELECT checkpoint_json,latest_json FROM rkb_dataset_recovery_store').fetchone())==before
