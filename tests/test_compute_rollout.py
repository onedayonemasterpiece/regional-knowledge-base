"""A new API cannot get ahead of the actual writer's loaded code."""
import json
from pathlib import Path
import sqlite3

import regional_knowledge.kaggle_compute_rollout as rollout
from regional_knowledge.kaggle_compute_rollout import packet_runtime_accepts
from regional_knowledge.kaggle_source_batch_legacy import previous_packet_fingerprints
from regional_knowledge.kaggle_target_launch import source_bundle
from regional_knowledge.source_stage import canonical,digest
from test_kaggle_target_runtime import spec


def test_only_ready_attested_declared_legacy_contract_allows_rollout(tmp_path,monkeypatch):
    source=Path(__file__).resolve().parents[1]
    queue=tmp_path/'queue.sqlite'
    target=spec();directory=tmp_path/'bge-launches'/'fixture';directory.mkdir(parents=True)
    (directory/'target.json').write_text(json.dumps(target.wire()))
    _,_,code=source_bundle(source)
    code_hash=digest(canonical(sorted((e['role'],e['name'],e['size'],e['sha256'])
        for e in [*target.artifacts,*code] if e['role']=='code')))
    with sqlite3.connect(queue) as db:
        db.execute('create table control(current_run text)')
        db.execute("insert into control values('fixture')")
        db.execute('create table runs(id text,status text,channel_active int,connection_generation int)')
        db.execute("insert into runs values('fixture','ready',1,2)")
        db.execute('create table bge_runtime_expectations(run_id text,accepted_generation int,observed_json text)')
        db.execute('insert into bge_runtime_expectations values(?,?,?)',('fixture',2,json.dumps({'hashes':{'code':code_hash}})))
    # Production currently disables every previous packet fingerprint after
    # the lowering bundle changed. Inject one explicit test-only legacy pin to
    # exercise the independent attested-runtime gate below.
    assert not previous_packet_fingerprints()
    previous='legacy-test-fingerprint'
    monkeypatch.setattr(rollout,'previous_packet_fingerprints',lambda:frozenset({previous}))
    assert packet_runtime_accepts(queue,source,previous)
    assert not packet_runtime_accepts(queue,source,'f'*64)
    with sqlite3.connect(queue) as db:db.execute("update bge_runtime_expectations set observed_json=?",(json.dumps({'hashes':{'code':'0'*64}}),))
    assert not packet_runtime_accepts(queue,source,previous)
    with sqlite3.connect(queue) as db:
        db.execute('update bge_runtime_expectations set observed_json=?,accepted_generation=1',(json.dumps({'hashes':{'code':code_hash}}),))
    assert not packet_runtime_accepts(queue,source,previous)
