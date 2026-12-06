"""Read-only rollout proof using the existing current runtime attestation."""
import json
from pathlib import Path
import sqlite3

from .kaggle_source_batch_legacy import previous_packet_fingerprints
from .kaggle_launch_config import load_target_launch
from .kaggle_target_launch import source_bundle
from .source_stage import canonical, digest


def packet_runtime_accepts(queue_path, source, previous):
    if previous not in previous_packet_fingerprints():return False
    with sqlite3.connect(f'file:{queue_path}?mode=ro', uri=True) as db:
        db.row_factory = sqlite3.Row
        if not db.execute("select 1 from sqlite_master where name='bge_runtime_expectations'").fetchone():
            return False
        row = db.execute('''select r.id,r.status,r.channel_active,r.connection_generation,
            e.accepted_generation,e.observed_json from control c join runs r on r.id=c.current_run
            join bge_runtime_expectations e on e.run_id=r.id''').fetchone()
    if (row is None or row['status']!='ready' or not row['channel_active']
            or row['accepted_generation']!=row['connection_generation'] or not row['observed_json']):
        return False
    target = load_target_launch(Path(queue_path).parent/'bge-launches'/row['id']/'target.json')
    _, _, code = source_bundle(Path(source))
    entries = [*target.artifacts, *code]
    expected = digest(canonical(sorted((e['role'],e['name'],e['size'],e['sha256'])
        for e in entries if e['role']=='code')))
    return json.loads(row['observed_json'])['hashes']['code']==expected
