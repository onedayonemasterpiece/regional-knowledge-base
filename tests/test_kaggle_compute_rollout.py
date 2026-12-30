import base64
import hashlib
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from regional_knowledge import kaggle_compute_rollout as rollout
from regional_knowledge import kaggle_source_batch_legacy as legacy


class HistoricalGraphReplayProofTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.queue = self.root / "queue.sqlite"
        self._create_queue()

    def _create_queue(self):
        routes = (
            ["source.stage.v1"] * 334
            + ["source.batch.v1"] * 510
            + ["source.catalog.v1"] * 27
            + ["source.finish.v1"] * 3
        )
        with sqlite3.connect(self.queue) as db:
            db.execute(
                "CREATE TABLE rkb_control_spool_meta(id INTEGER, accepted_sequence INTEGER)"
            )
            db.execute(
                "INSERT INTO rkb_control_spool_meta VALUES(1, ?)",
                (rollout.HISTORICAL_GRAPH_REPLAY_ACCEPTED_SEQUENCE,),
            )
            db.execute(
                "CREATE TABLE rkb_dataset_recovery_store(checkpoint_json TEXT, latest_json TEXT)"
            )
            checkpoint = json.dumps({
                "base_sequence": rollout.HISTORICAL_GRAPH_REPLAY_BASE_SEQUENCE
            })
            db.execute(
                "INSERT INTO rkb_dataset_recovery_store VALUES(?, ?)",
                (checkpoint, checkpoint),
            )
            db.execute(
                """CREATE TABLE rkb_control_operations(
                    operation_key TEXT PRIMARY KEY,
                    sequence INTEGER NOT NULL,
                    command_bytes BLOB NOT NULL,
                    command_sha256 TEXT NOT NULL,
                    seal_state TEXT NOT NULL
                )"""
            )
            sequence = rollout.HISTORICAL_GRAPH_REPLAY_BASE_SEQUENCE + 1
            for index, route in enumerate(routes):
                payload = {}
                if route == "source.batch.v1":
                    payload["materializer_sha256"] = (
                        rollout.HISTORICAL_GRAPH_REPLAY_PACKET_PIN
                    )
                payload_bytes = json.dumps(
                    payload, sort_keys=True, separators=(",", ":")
                ).encode()
                command = {
                    "operation_key": f"test-operation:{sequence}",
                    "sequence": sequence,
                    "route": route,
                    "payload_b64": base64.b64encode(payload_bytes).decode(),
                    "payload_length": len(payload_bytes),
                    "payload_sha256": hashlib.sha256(payload_bytes).hexdigest(),
                }
                command_bytes = json.dumps(
                    command, sort_keys=True, separators=(",", ":")
                ).encode()
                db.execute(
                    """INSERT INTO rkb_control_operations
                       (operation_key, sequence, command_bytes, command_sha256, seal_state)
                       VALUES(?, ?, ?, ?, 'ACCEPTED')""",
                    (
                        command["operation_key"],
                        sequence,
                        command_bytes,
                        hashlib.sha256(command_bytes).hexdigest(),
                    ),
                )
                sequence += 1

    def _call_proof(self):
        body = "pinned code"
        relative = "regional_knowledge/proof_fixture.py"
        entry = {
            "role": "code",
            "name": "r-abcdef0123456789/" + relative,
            "size": len(body.encode()),
            "sha256": hashlib.sha256(body.encode()).hexdigest(),
        }
        with (
            mock.patch.object(
                legacy,
                "historical_graph_packet_fingerprints",
                return_value=frozenset({rollout.HISTORICAL_GRAPH_REPLAY_PACKET_PIN}),
            ),
            mock.patch.object(
                rollout,
                "source_bundle",
                return_value=("r-abcdef0123456789", {relative: body}, [entry]),
            ),
            mock.patch.object(
                rollout,
                "digest",
                return_value=rollout.HISTORICAL_GRAPH_REPLAY_CODE_BUNDLE_SHA256,
            ),
        ):
            return rollout.historical_graph_replay_safe(self.queue, self.root)

    def test_exact_accepted_historical_tail_passes(self):
        self.assertTrue(self._call_proof())

    def test_changed_materializer_fingerprint_fails_closed(self):
        with sqlite3.connect(self.queue) as db:
            row = db.execute(
                """SELECT operation_key, sequence, command_bytes
                   FROM rkb_control_operations WHERE sequence=?""",
                (rollout.HISTORICAL_GRAPH_REPLAY_BASE_SEQUENCE + 335,),
            ).fetchone()
            command = json.loads(row[2])
            payload_bytes = base64.b64decode(command["payload_b64"], validate=True)
            payload = json.loads(payload_bytes)
            payload["materializer_sha256"] = "0" * 64
            payload_bytes = json.dumps(
                payload, sort_keys=True, separators=(",", ":")
            ).encode()
            command["payload_b64"] = base64.b64encode(payload_bytes).decode()
            command["payload_length"] = len(payload_bytes)
            command["payload_sha256"] = hashlib.sha256(payload_bytes).hexdigest()
            command_bytes = json.dumps(
                command, sort_keys=True, separators=(",", ":")
            ).encode()
            db.execute(
                """UPDATE rkb_control_operations
                   SET command_bytes=?, command_sha256=? WHERE sequence=?""",
                (command_bytes, hashlib.sha256(command_bytes).hexdigest(), row[1]),
            )
        self.assertFalse(self._call_proof())

    def test_unknown_route_fails_closed_even_with_valid_command_hash(self):
        with sqlite3.connect(self.queue) as db:
            row = db.execute(
                """SELECT operation_key, sequence, command_bytes
                   FROM rkb_control_operations WHERE sequence=?""",
                (rollout.HISTORICAL_GRAPH_REPLAY_BASE_SEQUENCE + 1,),
            ).fetchone()
            command = json.loads(row[2])
            command["route"] = "source.unknown.v1"
            command_bytes = json.dumps(
                command, sort_keys=True, separators=(",", ":")
            ).encode()
            db.execute(
                """UPDATE rkb_control_operations
                   SET command_bytes=?, command_sha256=? WHERE sequence=?""",
                (command_bytes, hashlib.sha256(command_bytes).hexdigest(), row[1]),
            )
        self.assertFalse(self._call_proof())

    def test_frontier_drift_fails_closed(self):
        with sqlite3.connect(self.queue) as db:
            db.execute(
                "UPDATE rkb_control_spool_meta SET accepted_sequence=? WHERE id=1",
                (rollout.HISTORICAL_GRAPH_REPLAY_ACCEPTED_SEQUENCE + 1,),
            )
        self.assertFalse(self._call_proof())


if __name__ == "__main__":
    unittest.main()
