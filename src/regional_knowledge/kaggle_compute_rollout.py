"""Read-only rollout proofs for the existing runtime and exact rejection path."""
import base64
import hashlib
import json
from pathlib import Path
import re
import sqlite3

from .kaggle_source_batch_legacy import previous_packet_fingerprints
from .kaggle_launch_config import load_target_launch
from .kaggle_target_launch import source_bundle
from .source_stage import canonical, digest


# Exact code-bundle contract for safely advancing an old accepted prefix.
# A changed compiler normally needs the accepted prefix checkpoint first. This
# exception is deliberately narrower: the new worker must authenticate the
# original accepted command, refuse to recompile it, and durably retain the
# typed rejected_precondition receipt. Any change to these modules closes the
# exception and restores the ordinary checkpoint/runtime proof requirement.
ACCEPTED_PREFIX_REJECTION_PINS = {
    "regional_knowledge/kaggle_source_materializer.py": "7ebb2145ea173d702b42609bd2f8063ec97bdc5f9615cbd6cee9afab45099334",
    "regional_knowledge/kaggle_source_batch.py": "1745fec0d8f6a189269b78362efeb5f6a15bbff9af5f3200056e1b6dcdf58027",
    "regional_knowledge/kaggle_source_commands.py": "2600e5638e4aeb500df5b77a4a9ba95a2e570ce93f1fbd8a7675a85bc2ff2130",
    "regional_knowledge/kaggle_source_batch_legacy.py": "15c447fabe658990a7346d10b81fded43b6ad56aa68ddac426bc58728c2bcd94",
    "regional_knowledge/kaggle_apply.py": "405dc83c037eca3dc727b922ecf4f2f97b22af890066e789f23d97a1286be705",
    "regional_knowledge/recovery_journal.py": "fc43bbfe50b3563359676bf6d8e5bc00da867704e2cddcb148770f41e87aa952",
    "regional_knowledge/source_stage.py": "8fb523b81a90e6d02c91982f37ceb5864f358798ffd73ff6eaa3f3fe42a08320",
    "regional_knowledge/source_batch.py": "f7a387d616401775faabc396a9df08ef93190c2132f339808964f220204b173f",
    "regional_knowledge/kaggle_native_source_bindings.py": "a5d935c41e4cbba4195e52ff84e926ee77fda13dd08def6c9e3f010fbd536c76",
    "regional_knowledge/kaggle_current_registry.py": "5e854c133b2d6c9d7ff0edd9bdff9b83b81e07ff936c3ad12265728878423208",
    "regional_knowledge/kaggle_recovery_phases.py": "1960aa439fa99577018db3e8713ea8aa1b1542ba3d14f5d179d897eadad03382",
    "regional_knowledge/kaggle_target_runtime.py": "705beddf6b691b2f39d7560b54121bea8d74297334648a53ab8372d393f02e13",
}

# These controller-side files define the bundle, this proof and the existing
# automatic rotation path. They are intentionally pinned separately because
# they are not shipped inside the Kaggle notebook bundle itself.
ACCEPTED_PREFIX_REJECTION_CONTROLLER_PINS = {
    "src/regional_knowledge/kaggle_target_launch.py": "ddfb592f7ddbd166f3234afc500eee5f1170129e7750e0353aff026d4a452fa3",
    "scripts/production/bge_kaggle_controller.py": "87072f259d95e016e353c57e803739f8ed8d289607fa1b8deeefdd18eb8c30af",
}


ACCEPTED_PREFIX_REJECTION_CODE_BUNDLE_SHA256 = "c7a522ac0f39c6fcc0ca4857c220b5e4bfb0b8b5a15fe27a29383cbbf731be27"


def accepted_prefix_rejection_safe(source):
    """Prove the exact controller and complete notebook code bundle preserve rejection."""
    try:
        root = Path(source)
        for relative, expected in ACCEPTED_PREFIX_REJECTION_CONTROLLER_PINS.items():
            actual = hashlib.sha256((root / relative).read_bytes()).hexdigest()
            if actual != expected:
                return False
        _, encoded, entries = source_bundle(root)
        if type(encoded) is not dict or type(entries) is not list or len(encoded) != len(entries):
            return False
        observed = {}
        names = set()
        code_facts = []
        for entry in entries:
            if not isinstance(entry, dict):
                return False
            name = entry.get("name")
            if not isinstance(name, str) or name in names:
                return False
            names.add(name)
            prefix, separator, relative = name.partition("/")
            if not separator or re.fullmatch(r"r-[0-9a-f]{16}", prefix) is None:
                return False
            if entry.get("role") != "code":
                return False
            size, sha = entry.get("size"), entry.get("sha256")
            body = encoded.get(relative)
            if (type(size) is not int or size < 0 or type(sha) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", sha) is None or type(body) is not str):
                return False
            raw = body.encode("utf-8")
            if len(raw) != size or hashlib.sha256(raw).hexdigest() != sha:
                return False
            code_facts.append(("code", name, size, sha))
            if relative in ACCEPTED_PREFIX_REJECTION_PINS:
                if relative in observed:
                    return False
                observed[relative] = sha
        bundle_sha = digest(canonical(sorted(code_facts)))
        return (observed == ACCEPTED_PREFIX_REJECTION_PINS
                and bundle_sha == ACCEPTED_PREFIX_REJECTION_CODE_BUNDLE_SHA256)
    except Exception:
        # Missing/unreadable/invalid source must never make this proof pass.
        return False


# Exact production accepted tail observed before this release. The proof below
# is intentionally finite: a different frontier or command mix requires a
# fresh audit rather than silently broadening this checkpoint exception.
HISTORICAL_GRAPH_REPLAY_PACKET_PIN = (
    "a7e16d59ec4503047669ab68a0c9d68cc08803ef73fa0b00a60214febe9e2792")
HISTORICAL_GRAPH_REPLAY_BASE_SEQUENCE = 75790
HISTORICAL_GRAPH_REPLAY_ACCEPTED_SEQUENCE = 76664
HISTORICAL_GRAPH_REPLAY_CODE_BUNDLE_SHA256 = (
    "4304df5c30768000c481b00716c93a7f3884168d0a116fbcc1fc05d2214f488a")
HISTORICAL_GRAPH_REPLAY_ROUTE_COUNTS = {
    "source.stage.v1": 334,
    "source.batch.v1": 510,
    "source.catalog.v1": 27,
    "source.finish.v1": 3,
}


def historical_graph_replay_safe(queue_path, source):
    """Prove the exact durable accepted tail is replayable by this graph-v1 bundle.

    This is not a generic checkpoint bypass. It binds the immutable historical
    materializer, the entire Kaggle source bundle, the accepted sequence range,
    every command/payload digest, every accepted seal, and the complete route
    mix in one read-only SQLite snapshot. Any new/changed record closes the
    exception and restores the normal checkpoint/runtime-attestation gate.
    """
    try:
        from .kaggle_source_batch_legacy import historical_graph_packet_fingerprints

        if HISTORICAL_GRAPH_REPLAY_PACKET_PIN not in historical_graph_packet_fingerprints():
            return False

        _, encoded, entries = source_bundle(Path(source))
        if type(encoded) is not dict or type(entries) is not list:
            return False
        code_facts = []
        for entry in entries:
            if not isinstance(entry, dict) or entry.get("role") != "code":
                return False
            name, size, sha = entry.get("name"), entry.get("size"), entry.get("sha256")
            prefix, separator, relative = name.partition("/") if type(name) is str else (None, None, None)
            if (not separator or re.fullmatch(r"r-[0-9a-f]{16}", prefix) is None
                    or type(size) is not int or size < 0 or type(sha) is not str):
                return False
            body = encoded.get(relative)
            if type(body) is not str:
                return False
            raw = body.encode("utf-8")
            if len(raw) != size or hashlib.sha256(raw).hexdigest() != sha:
                return False
            code_facts.append(("code", name, size, sha))
        if digest(canonical(sorted(code_facts))) != HISTORICAL_GRAPH_REPLAY_CODE_BUNDLE_SHA256:
            return False

        with sqlite3.connect(f"file:{queue_path}?mode=ro", uri=True) as db:
            db.row_factory = sqlite3.Row
            db.execute("BEGIN")
            meta = db.execute(
                "SELECT accepted_sequence FROM rkb_control_spool_meta WHERE id=1"
            ).fetchone()
            recovery = db.execute(
                "SELECT checkpoint_json,latest_json FROM rkb_dataset_recovery_store"
            ).fetchone()
            if meta is None or recovery is None:
                return False
            latest = recovery["latest_json"] or recovery["checkpoint_json"]
            checkpoint = json.loads(latest) if latest else None
            if not isinstance(checkpoint, dict):
                return False
            saved = checkpoint.get("base_sequence")
            accepted = meta["accepted_sequence"]
            if (type(saved) is not int or type(accepted) is not int
                    or saved != HISTORICAL_GRAPH_REPLAY_BASE_SEQUENCE
                    or accepted != HISTORICAL_GRAPH_REPLAY_ACCEPTED_SEQUENCE):
                return False

            rows = db.execute(
                """SELECT operation_key,sequence,command_bytes,command_sha256,seal_state
                   FROM rkb_control_operations
                   WHERE sequence>? AND sequence<=? ORDER BY sequence""",
                (saved, accepted),
            ).fetchall()
            if len(rows) != accepted - saved:
                return False

            route_counts = {}
            expected_sequence = saved + 1
            for row in rows:
                sequence = row["sequence"]
                command_bytes = row["command_bytes"]
                if (type(sequence) is not int or sequence != expected_sequence
                        or row["seal_state"] != "ACCEPTED"
                        or type(command_bytes) is not bytes
                        or hashlib.sha256(command_bytes).hexdigest() != row["command_sha256"]):
                    return False
                command = json.loads(command_bytes)
                if (not isinstance(command, dict)
                        or command.get("sequence") != sequence
                        or command.get("operation_key") != row["operation_key"]):
                    return False

                route = command.get("route")
                payload_b64 = command.get("payload_b64")
                payload_length = command.get("payload_length")
                payload_sha = command.get("payload_sha256")
                if (type(route) is not str or type(payload_b64) is not str
                        or type(payload_length) is not int
                        or type(payload_sha) is not str):
                    return False
                payload_bytes = base64.b64decode(payload_b64, validate=True)
                if (len(payload_bytes) != payload_length
                        or hashlib.sha256(payload_bytes).hexdigest() != payload_sha):
                    return False
                payload = json.loads(payload_bytes)
                if not isinstance(payload, dict):
                    return False
                if route == "source.batch.v1":
                    if payload.get("materializer_sha256") != HISTORICAL_GRAPH_REPLAY_PACKET_PIN:
                        return False
                elif "materializer_sha256" in payload:
                    return False
                route_counts[route] = route_counts.get(route, 0) + 1
                expected_sequence += 1

            return (expected_sequence == accepted + 1
                    and route_counts == HISTORICAL_GRAPH_REPLAY_ROUTE_COUNTS)
    except Exception:
        return False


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
