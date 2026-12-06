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
    assert {f.name for f in files if f.name.startswith('pg-')}=={
        frozen.archive.name,p.store.latest_checkpoint.archive.name}
    assert len(files)==5 and p.calls.count('capture')==2  # No extra archive upload for retention.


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
    from regional_knowledge.kaggle_dataset_publisher import DatasetPublicationError
    if provider_verified:
        ticket=await issuer.issue_download(binding,'prepare',blob)
        assert (ticket.sha256,ticket.size)==(checkpoint.archive.sha256,checkpoint.archive.size)
        assert calls==[3] and issuer.download_checkpoint==checkpoint
    else:
        with pytest.raises(DatasetPublicationError,match='retained_archive_unverified'):
            await issuer.issue_download(binding,'prepare',blob)
        assert calls==[]
    with p.q.connect() as db:
        db.execute("UPDATE runs SET ready_at=100,status='ready' WHERE id='queued'")
        next_package=dict(current,files=current['files'][:1])
        owner._retain_queued_archives(db,next_package)
    assert len(next_package['files'])==1  # The next ordinary prune releases the consumed input.
