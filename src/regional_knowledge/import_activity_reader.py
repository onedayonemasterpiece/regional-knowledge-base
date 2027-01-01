"""Read-only loopback import activity for a dedicated Launcher service credential.

The existing DevCoveer intake control and accepted-command journal are the
authority. No Kaggle status RPC, model work, private source content or writes.
"""
import asyncio
import base64
from datetime import datetime, timezone
import json
from uuid import UUID

from starlette.responses import JSONResponse

from .projects_hub_reader import PrivateInput
from .source_page_progress import publication_progress,next_unaccepted,enrichment_gaps,unpublished_pages

PATH = "/internal/import/activity"
SERVICE_ID = "launcher-import-watch"


def _uuid(value):
    try:
        return type(value) is str and str(UUID(value)) == value
    except (ValueError, TypeError, AttributeError):
        return False


class ImportActivityReader:
    def __init__(self, *, importer, service_id, credential_id, credential_epoch, current):
        if (service_id != SERVICE_ID or not _uuid(credential_id)
                or type(credential_epoch) is not int or credential_epoch < 1
                or not callable(current) or importer is None
                or importer.startup.importer is not importer
                or importer.startup.config.queue is not importer.queue):
            raise ValueError("existing importer and dedicated service scope required")
        self.importer = importer
        self.provider = importer.startup.config.oauth_provider
        if not callable(getattr(self.provider, "verify_service_credential", None)):
            raise ValueError("existing service credential authority required")
        self.service_id, self.credential_id = service_id, credential_id
        self.credential_epoch, self.current = credential_epoch, current

    @classmethod
    def from_file(cls, path, *, importer):
        config = PrivateInput(path, 4096)
        value = json.loads(config.value)
        if (type(value) is not dict
                or set(value) != {"codec", "service_id", "service_credential_id", "service_credential_epoch"}
                or value["codec"] != "rkb.import-activity-reader.v1"):
            raise ValueError("exact private import activity descriptor required")
        return cls(importer=importer, service_id=value["service_id"],
                   credential_id=value["service_credential_id"],
                   credential_epoch=value["service_credential_epoch"], current=config.current)

    def snapshot(self, ingestion_id, owner_person_id):
        # This method never calls book_ingest(status): native status can progress
        # commands and start Kaggle work. Only bounded local SQLite reads.
        with self.importer.queue.connect(write=False) as db:
            row = db.execute(
                "SELECT ingestion_id,source_id,person_id,phase,last_operation_at,research_json,metadata_json, "
                "(SELECT json_extract(receipt_json,'$.page_count') FROM rkb_original_intakes o WHERE o.ingestion_id=rkb_source_intake_control.ingestion_id) AS page_count "
                "FROM rkb_source_intake_control WHERE ingestion_id=? AND person_id=?",
                (ingestion_id, owner_person_id),
            ).fetchone()
            if row is None:
                if db.execute("SELECT 1 FROM rkb_source_intake_control WHERE ingestion_id=?",
                              (ingestion_id,)).fetchone():
                    raise PermissionError('activity target scope denied')
                return None
            native = db.execute(
                "SELECT phase,pending_operation_key,packet_mode,batch_count,"
                "published_batch_count,enriched_batch_count,rejected_batch_index,"
                "read_completion_requested FROM rkb_native_source_intake_state "
                "WHERE ingestion_id=? AND source_id=? AND person_id=?",
                (ingestion_id, row["source_id"], row["person_id"]),
            ).fetchone()
            warming = db.execute("SELECT 1 FROM control c JOIN runs r ON r.id=c.current_run "
                                 "WHERE c.id=1 AND r.status IN ('starting','draining')").fetchone()
            warming = warming or self.importer.queue._status(db,self.importer.queue.clock())['reason']=='runtime_rest'
            pending = native["pending_operation_key"] if native else None
            # A committed catalog is not an in-flight save; status settles its local cursor later.
            if pending and pending.startswith(f"source-catalog:{ingestion_id}:") and db.execute(
                    "SELECT 1 FROM rkb_control_operations WHERE operation_key=? AND source_id=? AND person_id=? "
                    "AND seal_state='ACCEPTED' AND apply_state='APPLIED' AND outcome_state IN ('NOT_SENT','DURABLE')",
                    (pending,row["source_id"],row["person_id"])).fetchone():
                pending = None
            accepted, text_batches = publication_progress(db,row) if native and native['packet_mode'] else (set(),set())
            completed = accepted & publication_progress(db,row,'semantic')[0] if native and native['packet_mode'] else set()
            missing_semantic = enrichment_gaps(db,row) if native and native['packet_mode'] and (native['phase']=='finalized' or row['phase']=='finalized' or
                native['rejected_batch_index'] is not None and native['rejected_batch_index'] not in text_batches) else set()
            missing_physical = unpublished_pages(accepted,row["page_count"]) if native and native["packet_mode"] and (native["read_completion_requested"] or native["phase"]=="finalized" or row["phase"]=="finalized") else set()
            last_stage = rejected_pages = None
            # Stage commands are already in the existing local journal. Batch
            # count is NOT page count (a reviewed batch can contain four pages).
            if native and native["packet_mode"]:
                entries = db.execute(
                    "SELECT command_bytes FROM rkb_control_operations "
                    "WHERE source_id=? AND person_id=? AND operation_key LIKE ? "
                    "AND command_bytes IS NOT NULL AND seal_state='ACCEPTED' AND (apply_state='APPLIED' OR operation_key LIKE ?) "
                    "ORDER BY sequence DESC LIMIT 10000",
                    (row["source_id"], row["person_id"], "source-stage:" + ingestion_id + ":%",
                     f"source-stage:{ingestion_id}:{native['rejected_batch_index']}:%"),
                )
                for entry in entries:
                    command = json.loads(entry["command_bytes"])
                    stage = json.loads(base64.b64decode(command["payload_b64"], validate=True))
                    if stage.get("ingestion_id") != ingestion_id:
                        continue
                    pages = stage.get("model_payload", {}).get("pages", [])
                    if rejected_pages is None and stage.get('batch_index') == native['rejected_batch_index']:
                        rejected_pages = pages
                    if last_stage is None:
                        last_stage = (stage, pages)
                    if last_stage is not None and (native['rejected_batch_index'] is None or rejected_pages is not None):
                        break
                    # Stage APPLIED without matching source.packet TEXT APPLIED is not publication.
        phase = row["phase"]
        unpublished_rejection = bool(rejected_pages and native['rejected_batch_index'] not in text_batches)
        if phase == "failed" or native and native["phase"] == "failed":
            state, action = "failed", "blocker"
        elif (native and native["phase"] == "finalized" or phase == "finalized") and not (missing_semantic or unpublished_rejection or missing_physical):
            state, action = "finalized", "done"
        elif phase == "acquiring" or warming:
            state, action = "processing", "wait"
        elif native and (pending
              or native["enriched_batch_count"] < native["batch_count"]):
            state, action = "processing", "wait"
        else:
            state, action = "staged", "continue_pages"

        cursor = None
        if state not in ("finalized", "failed"):
            try:
                research = json.loads(row["research_json"]) if row["research_json"] else {}
                cursor = (str(rejected_pages[0]['physical_page_index']) if rejected_pages else
                          research.get("continuation", {}).get("arguments", {}).get("cursor"))
                if cursor is None and last_stage:
                    cursor = last_stage[0].get("research", {}).get("continuation", {}).get("arguments", {}).get("cursor")
                if cursor is None and last_stage and last_stage[1]:
                    cursor = str(last_stage[1][-1]["physical_page_index"] + 1)
            except (TypeError, ValueError, KeyError, IndexError):
                cursor = None
            if type(cursor) is not str or not cursor.isdecimal() or len(cursor) > 4 or int(cursor) > 2499:
                cursor = None
            else:
                cursor = next_unaccepted(cursor,accepted)
        if missing_semantic and not pending and state != 'failed' and (not unpublished_rejection or
                all(page['physical_page_index'] in accepted for page in rejected_pages)):
            cursor = str(min(missing_semantic))
        if missing_physical and not (missing_semantic or pending or unpublished_rejection) and state=='staged':
            cursor=str(min(missing_physical))
        metadata = json.loads(row["metadata_json"]) if row["metadata_json"] else {}
        title = metadata.get("title") if isinstance(metadata, dict) else None
        if not isinstance(title, str) or not title.strip():
            title = None
        else:
            title = title.strip()[:300]
        timestamp = row["last_operation_at"]
        return dict(title=title, state=state, next_action=action,
                    last_operation_at=(datetime.fromtimestamp(timestamp, timezone.utc).isoformat()
                                       .replace("+00:00", "Z") if timestamp is not None else None),
                    total_pages=row["page_count"] if type(row["page_count"]) is int and row["page_count"] >= 0 else None,
                    accepted_pages=len(accepted), completed_pages=len(completed),
                    semantic_pending_pages=len(accepted - completed), next_cursor=cursor)

    def list_snapshots(self, owner_person_id):
        # Owner-scoped inventory for Launcher discovery. It exposes only
        # ingestion IDs and the same redacted per-book progress as the
        # existing single-ingestion endpoint; it never reads source text or
        # starts/reconciles Kaggle work.
        with self.importer.queue.connect(write=False) as db:
            rows = db.execute(
                "SELECT ingestion_id FROM rkb_source_intake_control "
                "WHERE person_id=? AND phase NOT IN ('finalized','failed') "
                "ORDER BY COALESCE(last_operation_at,created,0),ingestion_id",
                (owner_person_id,),
            ).fetchall()
        books = []
        for row in rows:
            ingestion_id = row["ingestion_id"]
            state = self.snapshot(ingestion_id, owner_person_id)
            if state is not None:
                books.append({"ingestion_id": ingestion_id, **state})
        return {"books": books}

    async def __call__(self, request):
        client = request.scope.get("client")
        supplied = request.headers.get("authorization", "")
        token = supplied[7:] if supplied.startswith("Bearer ") else ""
        if (not client or client[0] != "127.0.0.1" or not self.current()
                or request.headers.get("x-rkb-service") != self.service_id
                or request.headers.get("x-rkb-service-credential") != self.credential_id
                or request.headers.get("x-rkb-service-epoch") != str(self.credential_epoch)
                or not 32 <= len(token) <= 128):
            return JSONResponse({"error": "service_scope_required"}, status_code=403)
        params = list(request.query_params.multi_items())
        readiness_requested = params == [("readiness", "1")]
        valid = (readiness_requested or not params or
                 (len(params) == 1 and params[0][0] == "ingestion_id" and _uuid(params[0][1])))

        def authenticate():
            # Credential checks read the encrypted OAuth state file; keep them off
            # the event loop that also carries WSS heartbeats.
            service = self.provider.verify_service_credential(
                token, service_id=self.service_id, credential_id=self.credential_id,
                epoch=self.credential_epoch, operation="import_activity",
            )
            if service is None:
                raise PermissionError
            return service

        try:
            service = await asyncio.to_thread(authenticate)
            if not valid:
                result = "invalid"
            elif readiness_requested:
                # The backend probes only the currently attached WSS/PG worker;
                # it must never call book_ingest(status) or start Kaggle here.
                backend = getattr(self.importer.startup, "backend", None)
                readiness = getattr(backend, "import_readiness", None)
                if not callable(readiness):
                    raise OSError("native import readiness is not composed")
                result = await readiness(service)
            elif not params:
                result = await asyncio.to_thread(self.list_snapshots, service.scope_owner_person_id)
            else:
                result = await asyncio.to_thread(self.snapshot, params[0][1], service.scope_owner_person_id)
            current = await asyncio.to_thread(self.provider.service_credential_current, service)
            if not self.current() or not current:
                raise PermissionError
        except PermissionError:
            return JSONResponse({'error': 'service_scope_required'}, status_code=403)
        except Exception:
            return JSONResponse({"error": "activity_unavailable"}, status_code=503)
        if result == "invalid":
            return JSONResponse({"error": "invalid_ingestion_id"}, status_code=422)
        if result is None:
            return JSONResponse({"error": "ingestion_not_found"}, status_code=404)
        return JSONResponse(result, headers={"Cache-Control": "no-store"})
