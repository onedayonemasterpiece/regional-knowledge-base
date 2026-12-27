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
        seed.queue=p.q
        seed.startup=NS(config=NS(spool=NS(journal=NS(store=LegacyStore()))))
        control_file=await seed._journal_control()
        try:
            control_file.file.seek(0)
            journal=control_file.file.read()
        finally:
            control_file.close()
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
        def iter_control_chunks(self,file,*,version,chunk_size=65536):
            assert version==2 and file.name=='journal-control.json'
            for offset in range(0,len(journal),chunk_size):
                yield journal[offset:offset+chunk_size]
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
        with pytest.raises((TypeError,ValueError,JournalConflict)):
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

@pytest.mark.parametrize('metadata',['verified','missing','uncovered','future','changed'])
def test_historical_frozen_checkpoint_requires_retained_verified_control(tmp_path,metadata):
    from dataclasses import replace
    from regional_knowledge.recovery_journal import JournalConflict
    p=prepared(tmp_path)
    latest=replace(p.checkpoint,dataset_version=3,base_sequence=10)
    with p.q.connect() as db:
        db.execute('UPDATE rkb_dataset_recovery_store SET checkpoint_json=?,latest_json=?',
            (json.dumps(latest.wire()),json.dumps(latest.wire())))
        if metadata=='missing':db.execute('DELETE FROM rkb_dataset_recovery_objects WHERE key=?',(p.ref.key,))
        if metadata=='uncovered':db.execute('UPDATE rkb_dataset_recovery_objects SET covered_version=NULL WHERE key=?',(p.ref.key,))
        if metadata=='future':db.execute('UPDATE rkb_dataset_recovery_objects SET covered_version=2 WHERE key=?',(p.ref.key,))
        if metadata=='changed':db.execute('UPDATE rkb_dataset_recovery_objects SET data=? WHERE key=?',(b'changed',p.ref.key))
    before=list(p.reads)
    def reopen():return DatasetRecoveryStore(p.q,checkpoint=p.checkpoint,manifest_ref=p.ref,
        publisher=p.publisher,writer_guard=p.guard,stream='stream')
    if metadata=='verified':
        resumed=reopen()
        assert resumed.checkpoint==p.checkpoint and resumed.latest_checkpoint==latest
    else:
        with pytest.raises(JournalConflict):reopen()
    assert p.reads==before and p.store.latest_checkpoint==latest


def test_prepare_control_can_export_only_objects_outside_saved_baseline(tmp_path):
    p=prepared(tmp_path)
    baseline_key=p.prefix+'commands/one'
    later_key=p.prefix+'accepted/sequences/8'
    pending_key=p.prefix+'outcomes/pending'
    history_keys=[p.prefix+f'commands/saved-baseline-{i:05d}' for i in range(10000)]
    with p.q.connect() as db:
        # Large already-saved history must not be scanned for each cumulative delta.
        db.executemany('INSERT INTO rkb_dataset_recovery_objects VALUES(?,?,?,?,?)',
            [(p.store.storage_identity,key,b'old saved baseline object',f'history-token-{i}',1)
             for i,key in enumerate(history_keys)])
        db.execute('INSERT INTO rkb_dataset_recovery_objects VALUES(?,?,?,?,?)',
            (p.store.storage_identity,later_key,b'later accepted sequence','later-token',2))
        db.execute('INSERT INTO rkb_dataset_recovery_delta_coverage VALUES(?,?,?)',
            (p.store.storage_identity,later_key,2))
        db.execute('INSERT INTO rkb_dataset_recovery_objects VALUES(?,?,?,?,NULL)',
            (p.store.storage_identity,pending_key,b'pending outcome','pending-token'))
    delta=p.store.prepare_control(base_version=1)
    try:
        assert delta.object_count==2
        value=json.loads(b''.join(delta.chunks()))
        assert value['codec']=='rkb.dataset-journal.v1'
        assert {item['key'] for item in value['objects']}=={later_key,pending_key}
        assert baseline_key not in {item['key'] for item in value['objects']}
    finally:
        delta.close()
    # v1 remains the default and still contains the complete object set.
    legacy=json.loads(p.store.export_control())
    legacy_keys={item['key'] for item in legacy['objects']}
    assert {baseline_key,later_key,pending_key,*history_keys}<=legacy_keys
    assert any(key.startswith(p.prefix+'source-base-control/') for key in legacy_keys)



def test_v2_promotion_reuses_baseline_and_covers_only_cumulative_delta(tmp_path):
    import asyncio
    from dataclasses import replace

    p=prepared(tmp_path);store=p.store
    delta_key=p.prefix+'accepted/sequences/8'
    delta_data=encode(dict(sequence=8,manifest=dict(sha256='e'*64)))
    assert asyncio.run(store.put_if_absent(delta_key,delta_data))
    control=encode(dict(codec='rkb.source-base-control.v1',database_generation='db',sequence=8))
    control_key=p.prefix+'source-base-control/'+sha(control)
    manifest=encode(dict(database_generation='db',applied_sequence=8,
        blob=dict(size=p.checkpoint.archive.size,sha256=p.checkpoint.archive.sha256),
        source_control=dict(key=control_key,sha256=sha(control),length=len(control))))
    delta=encode(dict(codec='rkb.dataset-journal.v1',objects=[dict(key=delta_key,
        data_b64=base64.b64encode(delta_data).decode(),token=(asyncio.run(store.read(delta_key,max_bytes=1024))).token)]))
    def pin(name,data):return DatasetFile(name,len(data),sha(data))
    checkpoint=replace(p.checkpoint,dataset_version=2,base_sequence=8,
        manifest=pin('base-manifest.json',manifest),control=pin('source-control.json',control),
        journal_delta=pin('journal-delta.json',delta),journal_base_version=1)
    manifest_ref=ObjectRef(p.prefix+'snapshots/manifests/'+sha(manifest),sha(manifest),len(manifest),8)
    class Publisher:
        ref=p.publisher.ref
        def read_control(self,file,*,version):
            assert version==2
            return {'base-manifest.json':manifest,'source-control.json':control}[file.name]
        def iter_control_chunks(self,file,*,version,chunk_size=65536):
            assert file.name=='journal-delta.json' and version==2
            for offset in range(0,len(delta),11):
                yield delta[offset:offset+11]
    store.publisher=Publisher()
    native=dict(dataset_ref=Publisher.ref,dataset_version=2,base_sequence=8,
        archive_sha256=checkpoint.archive.sha256,archive_size=checkpoint.archive.size)
    store.promote(checkpoint,native,manifest_ref=manifest_ref)
    assert store.latest_checkpoint==checkpoint
    with p.q.connect(write=False) as db:
        delta_row=db.execute('SELECT data,token,covered_version FROM rkb_dataset_recovery_objects '
            'WHERE storage=? AND key=?',(store.storage_identity,delta_key)).fetchone()
        baseline_row=db.execute('SELECT covered_version FROM rkb_dataset_recovery_objects '
            'WHERE storage=? AND key=?',(store.storage_identity,p.prefix+'commands/one')).fetchone()
        coverage_row=db.execute('SELECT covered_version FROM rkb_dataset_recovery_delta_coverage '
            'WHERE storage=? AND key=?',(store.storage_identity,delta_key)).fetchone()
    assert bytes(delta_row['data'])==delta_data and delta_row['token']==(asyncio.run(store.read(delta_key,max_bytes=1024))).token
    assert delta_row['covered_version']==2
    assert baseline_row['covered_version']==1
    assert coverage_row['covered_version']==2
    cumulative_file=store.prepare_control(base_version=1)
    try:
        cumulative=json.loads(b''.join(cumulative_file.chunks()))
    finally:
        cumulative_file.close()
    assert delta_key in {item['key'] for item in cumulative['objects']}
    assert p.prefix+'commands/one' not in {item['key'] for item in cumulative['objects']}

    # A later CAS resets covered_version; the stale coverage key must not
    # resurrect the old bytes or duplicate the changed object in the delta.
    previous=asyncio.run(store.read(delta_key,max_bytes=1024))
    assert asyncio.run(store.compare_and_swap(delta_key,b'rewritten delta',
        expected_token=previous.token,writer_generation='writer'))
    revised=store.prepare_control(base_version=1)
    try:
        objects=json.loads(b''.join(revised.chunks()))['objects']
        matches=[item for item in objects if item['key']==delta_key]
        assert len(matches)==1
        assert base64.b64decode(matches[0]['data_b64'])==b'rewritten delta'
    finally:
        revised.close()


def awaitable_read(store,key):
    import asyncio
    return asyncio.run(_read_store_object(store,key))


async def _read_store_object(store,key):
    value=await store.read(key,max_bytes=1024*1024)
    return None if value is None else value.data


@pytest.mark.parametrize('duplicate', [False, True])
def test_fresh_dataset_restore_imports_v1_baseline_then_streamed_delta(tmp_path, duplicate):
    from dataclasses import replace
    from regional_knowledge.recovery_journal import JournalConflict
    from test_kaggle_dataset_tickets import Queue

    p=prepared(tmp_path)
    baseline=p.publisher.read_control(p.checkpoint.journal,version=1)
    control=encode(dict(codec='rkb.source-base-control.v1',database_generation='db',sequence=8))
    control_key=p.prefix+'source-base-control/'+sha(control)
    manifest=encode(dict(database_generation='db',applied_sequence=8,
        blob=dict(size=p.checkpoint.archive.size,sha256=p.checkpoint.archive.sha256),
        source_control=dict(key=control_key,sha256=sha(control),length=len(control))))
    later_key=p.prefix+'accepted/sequences/8'
    delta_items=[dict(key=later_key,data_b64=base64.b64encode(b'later accepted').decode(),
        token='later-token')]
    pending_key=p.prefix+'outcomes/pending'
    if duplicate:
        delta_items.append(json.loads(json.dumps(json.loads(baseline)['objects'][0])))
    else:
        delta_items.append(dict(key=pending_key,
            data_b64=base64.b64encode(b'pending outcome').decode(),token='pending-token'))
    delta=encode(dict(codec='rkb.dataset-journal.v1',objects=delta_items))
    def pin(name,data):return DatasetFile(name,len(data),sha(data))
    checkpoint=replace(p.checkpoint,dataset_version=2,base_sequence=8,
        manifest=pin('base-manifest.json',manifest),control=pin('source-control.json',control),
        journal_delta=pin('journal-delta.json',delta),journal_base_version=1)
    assert DatasetCheckpoint.from_wire(checkpoint.wire())==checkpoint
    baseline_keys={item['key'] for item in json.loads(baseline)['objects']}
    assert p.checkpoint.journal.name=='journal-control.json' and not p.checkpoint.wire().get('journal_delta')
    manifest_ref=ObjectRef(p.prefix+'snapshots/manifests/'+sha(manifest),sha(manifest),len(manifest),8)
    payloads={'journal-control.json':baseline,'journal-delta.json':delta,
        'base-manifest.json':manifest,'source-control.json':control}
    class Publisher:
        ref=p.publisher.ref
        def read_control(self,file,*,version):
            assert version==2
            return payloads[file.name]
        def iter_control_chunks(self,file,*,version,chunk_size=65536):
            assert version==2
            raw=payloads[file.name]
            assert (len(raw),sha(raw))==(file.size,file.sha256)
            for offset in range(0,len(raw),7):
                yield raw[offset:offset+7]
    publisher=Publisher()
    restored_queue=Queue(tmp_path/'restored.sqlite')
    with restored_queue.connect() as db:
        db.execute('CREATE TABLE rkb_writer_control(id INTEGER PRIMARY KEY,storage_sha256 TEXT)')
        db.execute("INSERT INTO rkb_writer_control VALUES(1,'original-s3-authority')")
    if duplicate:
        with pytest.raises(JournalConflict,match='duplicated'):
            DatasetRecoveryStore(restored_queue,checkpoint=checkpoint,manifest_ref=manifest_ref,
                publisher=publisher,writer_guard=p.guard,stream='stream')
        with restored_queue.connect(write=False) as db:
            assert db.execute('SELECT count(*) FROM rkb_dataset_recovery_objects').fetchone()[0]==0
        return
    restored=DatasetRecoveryStore(restored_queue,checkpoint=checkpoint,manifest_ref=manifest_ref,
        publisher=publisher,writer_guard=p.guard,stream='stream')
    assert restored.latest_checkpoint==checkpoint
    assert (awaitable_read(restored,p.prefix+'commands/one'))==b'original accepted command'
    assert (awaitable_read(restored,later_key))==b'later accepted'
    assert (awaitable_read(restored,pending_key))==b'pending outcome'
    with restored_queue.connect(write=False) as db:
        rows=db.execute('SELECT key,covered_version FROM rkb_dataset_recovery_objects WHERE storage=?',
            (restored.storage_identity,)).fetchall()
    covered={row['key']:row['covered_version'] for row in rows}
    assert all(covered[key]==1 for key in baseline_keys)
    assert covered[later_key]==covered[pending_key]==2
    with restored_queue.connect(write=False) as db:
        delta_coverage={row['key']:row['covered_version'] for row in db.execute(
            'SELECT key,covered_version FROM rkb_dataset_recovery_delta_coverage WHERE storage=?',
            (restored.storage_identity,)).fetchall()}
    assert delta_coverage=={later_key:2,pending_key:2}
    delta_again=restored.prepare_control(base_version=1)
    try:
        cumulative=json.loads(b''.join(delta_again.chunks()))
        cumulative_keys={item['key'] for item in cumulative['objects']}
        assert {later_key,pending_key}<=cumulative_keys
        assert not (baseline_keys & cumulative_keys)
    finally:
        delta_again.close()
