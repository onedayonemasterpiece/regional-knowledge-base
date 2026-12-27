"""A queued immutable input survives ordinary deletion of old Dataset versions."""
import json
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from regional_knowledge.kaggle_dataset_checkpoint import SourceDatasetCheckpoints
from regional_knowledge.kaggle_dataset_tickets import DatasetSnapshotTicketIssuer
from regional_knowledge.kaggle_pg_snapshot_native import BlobRef
from test_dataset_recovery_store import prepared


@pytest.mark.asyncio
async def test_vectors_survive_frozen_restore_then_retire_with_ordinary_saved(tmp_path, monkeypatch):
    from test_kaggle_dataset_checkpoint import control_cycle, put_control
    p = control_cycle(tmp_path, monkeypatch)
    frozen = p.store.latest_checkpoint
    with p.q.connect() as db:
        db.execute("INSERT INTO control VALUES(1,'run','queued')")
        db.execute("INSERT INTO runs(id,ready_at,status) VALUES('queued',NULL,'starting')")
        db.execute('UPDATE rkb_control_spool_meta SET sequence=8')
    path = tmp_path / 'bge-launches' / 'queued' / 'target.json'
    path.parent.mkdir(parents=True);path.write_text('fixture')
    monkeypatch.setattr('regional_knowledge.kaggle_launch_config.load_target_launch',
        lambda _: NS(dataset_checkpoint=frozen))
    p.proof.applied_sequence = p.proof.accepted_sequence = 8
    p.startup.config.spool._source_covered_sequence = 8
    key = p.store.prefix + 'source-vectors/' + f'{8:020d}/' + 'a'*64
    await p.store.put_if_absent(key, b'fixture vector bytes')
    await put_control(p)
    await p.owner.refresh(p.binding);p.clock[0] = 31
    assert await p.owner.refresh(p.binding)
    assert p.store.latest_checkpoint.base_sequence == 8
    assert await p.store.read(key, max_bytes=100) is not None
    with p.q.connect() as db:
        db.execute("UPDATE runs SET ready_at=32,status='ready' WHERE id='queued'")
    await put_control(p, data=b'next ordinary control')
    p.clock[0] = 32;await p.owner.refresh(p.binding);p.clock[0] = 63
    assert await p.owner.refresh(p.binding)
    assert await p.store.read(key, max_bytes=100) is None


@pytest.mark.asyncio
async def test_ordinary_prune_keeps_input_selected_before_newer_saved(tmp_path,monkeypatch):
    from test_kaggle_dataset_checkpoint import control_cycle,put_control
    p=control_cycle(tmp_path,monkeypatch)
    await put_control(p)
    await p.owner.refresh(p.binding);p.clock[0]=31
    assert await p.owner.refresh(p.binding)
    frozen=p.store.latest_checkpoint
    assert frozen.dataset_version==2
    with p.q.connect() as db:
        db.execute("INSERT INTO control VALUES(1,'run','queued')")
        db.execute("INSERT INTO runs(id,ready_at,status) VALUES('queued',NULL,'starting')")
    path=tmp_path/'bge-launches'/'queued'/'target.json'
    path.parent.mkdir(parents=True);path.write_text('fixture')
    monkeypatch.setattr('regional_knowledge.kaggle_launch_config.load_target_launch',
        lambda _:NS(dataset_checkpoint=frozen))
    await put_control(p,data=b'newer accepted control')
    p.clock[0]=32;await p.owner.refresh(p.binding);p.clock[0]=63
    assert await p.owner.refresh(p.binding)
    assert p.store.latest_checkpoint.dataset_version==4
    files=p.saved[4][1]
    names=[f.name for f in files]
    assert {name for name in names if name.startswith('pg-')}=={
        frozen.archive.name,p.store.latest_checkpoint.archive.name}
    # The current Dataset carries the immutable v1 baseline plus one cumulative
    # delta; retention also keeps the queued archive without duplicating pins.
    assert {'base-manifest.json','source-control.json','journal-control.json','journal-delta.json'}<=set(names)
    assert len(files)==6 and len(names)==len(set(names))
    assert p.calls.count('capture')==2  # No extra archive upload for retention.


@pytest.mark.asyncio
@pytest.mark.parametrize('provider_verified',[True,False])
@pytest.mark.parametrize('previous_alias',[False,True])
async def test_prune_retains_exact_queued_archive_until_ready(tmp_path,monkeypatch,provider_verified,previous_alias):
    p=prepared(tmp_path)
    checkpoint=replace(p.checkpoint,archive=replace(p.checkpoint.archive,name='pg-frozen.blob'))
    def upload(file):
        return dict(file.wire(),token='existing-upload-token',url='https://storage.googleapis.com/existing')
    frozen=dict(database_generation='db',base_sequence=7,files=[upload(f) for f in
        (checkpoint.archive,checkpoint.manifest,checkpoint.control,checkpoint.journal)])
    current=dict(database_generation='db',base_sequence=9,files=[upload(replace(
        checkpoint.archive,name='pg-current.blob',sha256='a'*64))])
    with p.q.connect() as db:
        db.execute("UPDATE rkb_dataset_seed SET state='verified',package_json=? WHERE version=1",(json.dumps(frozen),))
        if previous_alias:
            from regional_knowledge.kaggle_pg_snapshot_native import sha,encode
            op='dataset-prune:'+sha(encode([p.publisher.ref,1]))
            db.execute("INSERT INTO rkb_dataset_seed VALUES(?,?,'verified',?,2)",
                (op,p.publisher.ref,json.dumps(frozen)))
        db.execute("INSERT INTO control VALUES(1,'serving','queued')")
        db.execute("INSERT INTO runs(id,ready_at,status) VALUES('queued',NULL,'starting')")
    target=tmp_path/'bge-launches'/'queued'/'target.json'
    target.parent.mkdir(parents=True);target.write_text('fixture; loader contract covered separately')
    monkeypatch.setattr('regional_knowledge.kaggle_launch_config.load_target_launch',
        lambda path:NS(dataset_checkpoint=checkpoint))
    owner=object.__new__(SourceDatasetCheckpoints)
    owner.startup=NS(config=NS(queue=p.q));owner.store=p.store
    with p.q.connect() as db:
        owner._retain_queued_archives(db,current)
        owner._retain_queued_archives(db,current)  # The immutable package never duplicates an archive.
        db.execute("INSERT INTO rkb_dataset_seed VALUES('dataset-prune:new',?,'verified',?,3)",
            (p.publisher.ref,json.dumps(current)))
    assert [f['name'] for f in current['files']]==['pg-current.blob','pg-frozen.blob']
    calls=[]
    class Publisher:
        ref=p.publisher.ref
        def reconcile(self,**kw):
            if kw['expected_version']==2:return False  # A previous relocation was also pruned.
            assert kw['operation']=='dataset-prune:new' and kw['expected_version']==3
            assert len(kw['files'])==2
            return provider_verified
        def snapshot_download_link(self,file,*,version):
            assert file==checkpoint.archive and version==3  # Version1 has already been deleted.
            calls.append(version)
            return 'https://storage.googleapis.com/retained','etag'
    issuer=DatasetSnapshotTicketIssuer(p.q,Publisher(),current=lambda _:True,writer_guard=p.guard)
    issuer.download_checkpoint=checkpoint
    binding=NS(writer_generation='writer')
    blob=BlobRef('dataset-blobs/op/pg-frozen.blob',checkpoint.archive.size,checkpoint.archive.sha256,'etag')
    # A verified retained package is authoritative even after Kaggle changes
    # historical file-description metadata. Exact archive hash/size stay pinned.
    ticket=await issuer.issue_download(binding,'prepare',blob)
    assert (ticket.sha256,ticket.size)==(checkpoint.archive.sha256,checkpoint.archive.size)
    assert calls==[3] and issuer.download_checkpoint==checkpoint
    with p.q.connect() as db:
        db.execute("UPDATE runs SET ready_at=100,status='ready' WHERE id='queued'")
        next_package=dict(current,files=current['files'][:1])
        owner._retain_queued_archives(db,next_package)
    assert len(next_package['files'])==1  # The next ordinary prune releases the consumed input.
