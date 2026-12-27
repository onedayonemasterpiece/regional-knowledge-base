# Incident: PG Dataset checkpoint coupled to the oversized recovery journal

**Date opened:** 2026-12-27  
**Status:** OPEN — production data durability at risk until a new PG checkpoint is verified.  
**Severity:** SEV2 working classification; revisit against actual recovery-point exposure.  
**Canonical incident timeline:** `inc_03be1a0ac1836f94e28e6aac` (RKB PG checkpoint / native restore incident).  
**Related, not the owner:** `inc_1f6a2a96d6532556259f36a1` (Launcher mass-import outage).  
**Do not confuse with:** `inc_5f4e10379e99c863e550f9d6` (MCP OOM) or `inc_459f4e2ee5f46335428fb9dd` (old writer-generation incident).

## 1. Owner objective and incident impact

Preserve the currently recovered live PostgreSQL state in the existing Kaggle checkpoint Dataset without making that PG snapshot depend on re-exporting and uploading the entire historical recovery journal. The immediate concern is not a theoretical scale limit: the current Dataset contains a 1,769,038,278-byte `journal-control.json` (~1.65 GiB), while the PG archive is 8,666,624,000 bytes (~8.07 GiB). The working target is 1,000+ books, so historical recovery state must not grow into a monolithic JSON that blocks the ordinary PG checkpoint path.

The user's design proposal is the working direction:
- retain the full append-only recovery history in the existing DevCoveer SQLite as the local journal;
- optionally archive that SQLite periodically to a separate Kaggle Dataset, independently of PG checkpoints;
- make the operational PG checkpoint Dataset self-contained for its PG snapshot and include only a compact recovery anchor/tail not already represented by that exact PG snapshot;
- a failure to archive the full journal must not block saving a valid PG snapshot.

No new service, queue, database server or infrastructure is intended.

## 2. Confirmed production observations (read-only, 2026-12-27 09:42–09:43 UTC)

- `regional-knowledge-base.service` active/running, MainPID 3663, started 09:02:26 UTC.
- `regional-knowledge-bge-controller.service` active/running, MainPID 1391, started 09:00:52 UTC.
- Official Kaggle CLI: `zigomaro/rkb-bge-m3-cpu` reports `KernelWorkerStatus.RUNNING`.
- API logs show recovery run `6243deb7-a0d0-4940-86cf-e15f5ef0f347`, connection generation 1, with `recovery_phase=apply` dispatch/receipt/settled events through at least 09:43:17 UTC. Individual phase receipts with `status=accepted` are NOT proof by themselves of a PostgreSQL commit, completed `finish`, verified initialized database, or Dataset Saved.
- Official Kaggle CLI lists current `zigomaro/rkb-pg-checkpoints` files:
  - `base-manifest.json`: 2,769 bytes;
  - `journal-control.json`: 1,769,038,278 bytes (file date 2026-12-25 04:27:48 UTC);
  - PG archive `pg-f804c16bc7bf6e73e969117f6a64d00fc5e342f502ad704af49d1a3cf20ff3dd.blob`: 8,666,624,000 bytes (file date 2026-12-25 04:29:23 UTC);
  - `source-control.json`: 17,798 bytes.
- This proves the visible Dataset still has the large journal artifact; the listing does not prove a new Dataset checkpoint or Saved pointer since then.
- No service was restarted/stopped; no notebook was started/cancelled; no Dataset was mutated; no PostgreSQL data or recovery rows were changed during this inspection.

## 3. Confirmed implementation coupling

Read the incident/runbook first, then inspected the exact worktree source.

1. `_WorkCycleCapture._journal_control()` calls `DatasetRecoveryStore.prepare_control()` (the current working tree's uncommitted streaming change) to export the local recovery store.
2. `SourceDatasetSeed.capture_once()` creates and uploads the PG archive, then creates all three control files: `base-manifest.json`, `source-control.json`, and `journal-control.json`. The control files are uploaded from DevCoveer directly to Kaggle storage using scoped grants. The PG archive is uploaded directly by the native Kaggle worker. The journal is NOT relayed through the notebook; it is an independent DevCoveer → Kaggle storage upload, but the version publication is coupled to it.
3. `_capture_verify()` builds `DatasetCheckpoint` from the exact published package and currently requires `files['journal-control.json']`.
4. `DatasetCheckpoint` has a mandatory `journal: DatasetFile` field.
5. `DatasetRecoveryStore.__init__()` on a fresh control host downloads and imports the complete journal. Its current v1 reader calls `json.loads(journal_bytes)`, decodes every base64 object, and builds an in-memory object map before inserting into local SQLite.
6. `KaggleDatasetPublisher.read_control()` materializes the full downloaded control file in `BytesIO`; `DatasetRecoveryStore.promote()` also reads the full journal again.
7. Current `prepare_control()` writes the full v1 JSON to a disk-backed temporary stream, so it bounds the export writer's RAM but does NOT bound historical journal size, remove the upload, or fix full-file reads/import/promotion.

This is why the PG checkpoint currently requires the large journal. It is not a notebook transport requirement; it is an application-level Dataset package / restore-contract requirement.

## 4. Exact PG boundary already available

The current checkpoint capture requires an exact drained prefix before native capture:
- `accepted_sequence == applied_sequence == _source_covered_sequence`;
- `proof.current()` and no pending/unknown operations for the captured prefix;
- the actual RecoveryJournal head must still equal the proof's head inside the short prefix guard.

The physical PG archive records the database generation, writer generation, `applied_sequence`, immutable applied-prefix fingerprint, and a `journal_head` reference in its base manifest. PostgreSQL `rkb_v4.applied_ops` stores immutable command bytes/hash, sequence, accepted-manifest SHA, database/writer generation, status, outcome bytes/hash and handler hash. The insert is in the same PG transaction as the domain mutation and applied cursor update. The table is protected against UPDATE/DELETE. Do NOT delete or weaken this PG ledger.

The safe rule remains: `APPLIED` in the live PG is not `SAVED`. The recoverable boundary advances only after the exact PG archive and its metadata are published, read back and verified, and the local checkpoint pointer is promoted. Do not prune/reclaim the tail on APPLIED alone.

## 5. Working architecture decision (not yet implemented)

Separate three responsibilities:

### A. Canonical PG checkpoint Dataset — operational recovery
Publish the PG archive, base manifest, compact source-control state, and a bounded recovery delta/anchor only. The delta must contain accepted commands beyond the archived PG prefix, pending/unknown outcomes, and any authority/control metadata that cannot be reconstructed from the PG snapshot. It must not repeat all historical commands/outcomes already represented in that exact PG archive.

The checkpoint anchor is exact, not time-based: database generation, writer generation, `applied_seq=N`, applied-prefix hash, and the manifest's accepted journal-head reference. A candidate restore must verify that the PG archive's `applied_ops` reaches the same N and fingerprint before using the tail.

### B. Full history — independent local journal
Keep the full append-only history in the existing DevCoveer SQLite. It is not a prerequisite for publishing a PG checkpoint. If an independent cold copy is required, periodically create a transaction-consistent SQLite backup (or immutable segments + manifest) and publish it to a separate Kaggle Dataset. That archive has its own identity, hash, version and retention; failure to publish it must not block a PG checkpoint. Do not add a new service or data store.

### C. Restore semantics
A fresh control host must be able to reconstruct the recovery authority from the verified PG base plus compact tail. The current RecoveryJournal verifies accepted membership using immutable manifest/segment objects and accepted sequence/manifest indexes; these are not automatically identical to `applied_ops`. Therefore it is NOT safe simply to omit `journal-control.json` or to export only `covered_version IS NULL` records without a new, explicit base-anchor protocol. The new protocol must either:
- prove and bootstrap a new accepted-history anchor from the immutable PG prefix plus the manifest's exact journal-head reference, then resume the tail after N; or
- retain the minimum exact acceptance evidence needed for that base, while storing historical segments in the independent cold archive.

Preserve a v1 reader for old Dataset versions. New candidate versions use a versioned v2 manifest + compact SQLite/binary tail or bounded framed segments. The full journal archive remains independent.

## 6. Immediate emergency strategy

1. Preserve the current live run `6243deb7-...` and its writer ownership. Do not restart, cancel, rotate, or spawn another notebook while exact phase state and unknown outcomes remain unreconciled.
2. Reconcile the current run's phase ledger until explicit `finish` and fresh `verify_initialized` evidence; record the exact PG database generation, writer generation, `applied_seq`, accepted sequence, prefix hash, and pending/unknown counts. Do not infer this from API ACKs or Kaggle `RUNNING`.
3. Secure a candidate PG checkpoint using the existing ownership/tickets and an explicit, reviewed path that omits the full historical journal while preserving the exact required anchor/tail. No manual delete/overwrite of the current Dataset and no bypass of writer fencing/readback.
4. Publish as a candidate/new version, then independently read back and hash the exact PG archive + manifest + source-control + tail. Restore it in an isolated fresh control context and verify the PG identity, exact cursor/prefix, journal anchor/tail continuity, and no duplicate application.
5. Promote the recovery pointer only after that restore/readback proof. Keep the prior v1 Dataset version and original local SQLite untouched for rollback.
6. Only after the PG checkpoint is safely Saved, implement independent periodic cold journal archival and v2 compaction. Run a scale drill with thousands of books and test publication/read/import/promote memory bounds.

## 7. Unknowns / blockers to resolve before a production mutation

- Current exact recovery run state and completion receipts beyond the last observed apply phase.
- Current live PostgreSQL `database_generation`, `writer_generation`, `applied_seq`, accepted head, and counts of accepted-but-not-applied / pending / unknown operations.
- Exact reconstruction protocol for RecoveryJournal acceptance manifests, segments, accepted-sequence locators and operation outcomes from a PG base anchor.
- Kaggle versioning semantics for retaining unchanged old files without re-upload, and whether such retention can safely support a candidate checkpoint (must be tested/verified; never assumed).
- A verified route to build a PG Dataset version without a full historical journal upload, while keeping existing Dataset pointer and v1 restore path unchanged until candidate validation.

## 8. Worktree preservation and iteration rule

Current investigation worktree: `/home/dev/projects/rkb-native-cause-stack-safe-wt`  
Branch: `chatgpt/fix-dataset-checkpoint-oom-20261227`  
HEAD: `648e0cc4e32b6cb20606b6a13aa144fad338c9e3`  
Tracked workspace digest at inspection: `981c45835165513e5bfa83cd49c6ffb9b683bcd96c655bdc78dd596a1eec9f6f`  
Pre-existing uncommitted edits: `dataset_recovery_store.py`, `kaggle_dataset_checkpoint.py`, `tests/test_kaggle_dataset_checkpoint.py`; pre-existing untracked probes: `tmp_recovery_job_probe.py`, `tmp_recovery_job_results.py`, `tmp_snapshot_phase_probe.py`. Preserve them; do not reset, clean, stash or overwrite blindly.

For every further incident-work iteration:
1. Read this file and compare it with current production receipts before doing work.
2. Make one bounded read-only or explicitly scoped action.
3. Append the new evidence / decision / UNKNOWN to the canonical incident timeline `inc_03be1a0ac1836f94e28e6aac` and update this file before moving to the next step.
4. Never claim an operation is durable from a lost reply, `accepted` ACK, provider `RUNNING`, or a local test alone.
5. No production data cleanup/compaction or checkpoint pointer promotion without exact readback and restore proof.

## 9. Follow-up findings — 2026-12-27 09:48 UTC

- `ControlSpool` is backed by the existing DevCoveer BgeQueue SQLite and retains exact operation intent, predecessor bytes, accepted seal, PG apply receipt/outcome, remote outcome receipt, and compact derived per-source heads. Its state is not all reconstructible from the PG domain tables alone.
- `DatasetRecoveryStore` is the current ConditionalRecoveryStore adapter over `rkb_dataset_recovery_objects` in that same local SQLite. `put_if_absent` and `compare_and_swap` write locally. `remote_durable(key,data)` returns true only for the exact object bytes with non-NULL `covered_version`, which is set after verified Kaggle Dataset readback/promotion. This is the current external-durability boundary.
- Therefore the user's independent journal Dataset idea should become a first-class, independently published recovery checkpoint, not merely an occasional best-effort copy if the application still claims remote durability. It needs its own `journal_version`, stream identity, head/sequence, hashes, exact readback and promoted pointer. It must not be a prerequisite for publishing the PG archive.
- PG Dataset may reach `DB_SAVED` while the overall control plane is `RECOVERY_NOT_READY`; `RECOVERY_READY` requires a compatible Journal checkpoint at/after the PG manifest's exact journal anchor, or a separately implemented and verified PG applied-prefix bootstrap. Do not equate PG Saved with full system restore readiness.
- Proposed join keys: PG manifest `{database_generation, writer_generation, applied_sequence=N, applied_prefix_sha256, journal_head}` and Journal manifest `{stream, head, last_sequence, segment/manifest chain hashes, covered PG anchor}`. On restore, verify both directions, then replay/attach only the post-anchor tail. If journal checkpoint is older than PG anchor, stop recovery unless the PG applied_ops-to-journal anchor bootstrap is implemented and proved.
- Do not require the 1.77GB JSON to be regenerated on every PG checkpoint. The full journal can be archived independently from a transaction-consistent SQLite backup or immutable journal segments with manifest. Initially a full snapshot can seed a separate Journal Dataset; subsequent versions should use bounded immutable segments/tail so the same full file is not recopied on every interval.
- No production changes were made in this follow-up. The recovery apply run remains unresolved; API `phase=apply` was still active through ~09:47:20 UTC, with Kaggle CLI `RUNNING` and controller terminal polling `QUEUED/UNKNOWN` in the observed log slice. Exact PG `applied_seq`, `finish`, and `verify_initialized` remain UNKNOWN.

## 10. Existing streaming work recovered — 2026-12-27 09:52 UTC

- Recovery snapshot found an existing active work binding `work_e0d805d30ecdd868dfabce68` (original goal: stream the checkpoint journal export; no incident id). Continue this same work; do not create a duplicate. Its current next step is focused tests/CI and handoff update.
- Existing uncommitted changes are in `dataset_recovery_store.py`, `kaggle_dataset_checkpoint.py`, and `tests/test_kaggle_dataset_checkpoint.py`. Exact worktree diffs were read; preserve them, do not replay writes.
- The change converts `export_control()` to a compatibility wrapper around disk-spooled `prepare_control()` returning `PreparedControlFile`; `_WorkCycleCapture._journal_control()` now returns the prepared stream; test upload doubles stream `.chunks()`. New test creates ~8 MiB synthetic data, checks spool rolled to disk, exact bytes/SHA and traced peak <4 MiB.
- `job_03dcae82492f0b34128eb7ea` succeeded with 71 tests and exit 0. `job_cfdc4bd6dc069fd197de9691` failed during collection under `/usr/bin/python3.14` because `regional_knowledge` was not on the import path. Exact first job argv was not returned by status; don't infer which suite it covered. Rerun the failed collection with configured project environment before claiming test acceptance.
- This patch solves only export-writer memory. It still emits/uploads the entire historical v1 JSON and does not address `read_control()`/`_import()`/`promote()` materialization or PG checkpoint coupling. It is not the incident resolution and is not approved for production deployment on this evidence.
- Recovery snapshot exposed `op_a8905b3237e55dcdc7c718e2` as started/no finish and `op_e02b5af8d3932922dd9ec9c4` as timeout/outcome_unknown. `operation_get` did not reconcile either; resolve from their native jobs/services/Git state before retrying. Do not replay them.
- No production service, notebook, Dataset version, PG state or recovery rows were changed.

## 11. Live recovery recheck — 2026-12-27 09:57 UTC

- API `regional-knowledge-base.service` continues to process run `6243deb7-a0d0-4940-86cf-e15f5ef0f347`, provider v486, connection_generation=1. New `recovery_phase=apply` jobs were dispatched/settled as `accepted` at 09:57:35–09:57:48 UTC; source-vector/heartbeat activity continued through 09:57:50 UTC.
- No explicit `finish`, `verify_initialized`, verified PG cursor/prefix, Dataset `Saved`, or promoted pointer was present in the inspected tail. Do not equate phase `accepted` receipts with final checkpoint completion.
- Official Kaggle CLI still reports `KernelWorkerStatus.RUNNING`. Controller journal still shows provider terminal probe `QUEUED`/`bge_provider_session_unknown` for v486 from its 09:01–09:05 polling; this conflicts with CLI status and remains UNKNOWN, not evidence of termination.
- Kaggle checkpoint Dataset visible files/sizes/dates remain unchanged from 2026-12-25 (base-manifest 2,769 B; journal-control 1,769,038,278 B; PG archive 8,666,624,000 B; source-control 17,798 B). No new Dataset Saved version is evidenced.
- Both production services remain active. Keep current run/owner untouched; no second kernel and no checkpoint capture during active apply.

## 12. Checkpoint seed/job reconciliation — 2026-12-27 10:01–10:02 UTC

- Read-only local BgeQueue probe confirms `rkb_control_spool_meta.sequence=70040`, `accepted_sequence=70039`; free disk on the BGE queue root is ~18.94 GB.
- Previous provider run `32010d9c-f2d6-4bfd-a715-bebda34aa430` has `snapshot_status=complete` for PG `database_generation=rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50`, `writer_generation=32010...`, `applied_sequence=70039`; result also carries applied-prefix/backup-manifest hashes, blob, inventory, file-count and system-id metadata. Its capture phase result is still `pending` with a handle; source_history is done. This is native snapshot completion only, not Dataset version finalization/readback/promotion.
- Current run `6243deb7-a0d0-4940-86cf-e15f5ef0f347` sampled apply job results show actual PG `status=applied` with sequences 68319–68393 and one `rejected_precondition` at sequence 68386, same database generation. They are below the prior 70039 snapshot sequence, so reconcile run/writer/database generation and exact runtime cursor before any further snapshot; do not infer regression or common PG state yet.
- At least 12 recent `rkb_dataset_seed` entries with operation key `dataset-checkpoint:*` are `state='pending'`. The table schema has `operation_key, provider_ref, state, package_json, version`; exact package metadata has not yet been read safely. This is the next diagnostic target.
- The first allowlisted package-inspection script failed with exit_code=1 because its jobs SELECT referenced nonexistent `jobs.error`; actual jobs schema does not contain that column. The DB was opened `mode=ro` with `PRAGMA query_only=ON`; no data changed. Recovery snapshot confirmed the failed operation as completed/failed, not unknown. The earlier broad `tmp_snapshot_phase_probe.py` operation remains outcome_unknown after timeout and must not be replayed.
- No production service, notebook, Dataset version, PG state or recovery rows were changed in this iteration. This iteration made no production mutation.

## 13. Seed rows are pre-capture intents, not failed uploads — 2026-12-27 10:03 UTC

- The allowlisted read-only seed probe returned the latest 20 `dataset-checkpoint:*` rows for `zigomaro/rkb-pg-checkpoints`; all are `state='pending'`, `version=NULL`, `package_json=NULL`.
- Source code shows `SourceDatasetSeed.__init__` initially inserts a blank pending row with `package_json=NULL, version=NULL`. `capture_once` only builds the package after a verified physical restore exists, and transitions to `publishing` while persisting `package_json`; `published` records the resulting Dataset version. Therefore NULL package rows show the flow had not persisted a package; they are not proof that a large file upload failed.
- Do not retry or remove these pending operations until their operation keys are correlated with native recovery phase jobs and writer/run ownership. An exact job-scoped probe is required; broad `json_extract(identity,...)` scans timed out earlier.
- The corrected seed inspection query succeeded read-only; it excludes untrusted/token-bearing package fields and uses only allowlisted metadata. No production or database mutation occurred.

## 14. Phase summary: v485 snapshot stage vs v486 apply — 2026-12-27 10:05 UTC

- An indexed, read-only BgeQueue query selected up to the 1,000 most recent `recovery_phase` jobs by `run_id`; SQLite was opened `mode=ro` and `PRAGMA query_only=ON`.
- Run v486 `6243deb7-a0d0-4940-86cf-e15f5ef0f347`: all 1,000 latest sampled jobs are `apply`; 910 result statuses `applied`, 89 `rejected_precondition`, 1 not classified by the current parser. Their sequence range is 67598–68596. All sampled identities share database_generation `rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50` and writer_generation `6243...`. Kaggle CLI still reports RUNNING, and the target Dataset listing is unchanged. This establishes ongoing apply phase, not its final PG cursor or successful finish.
- Run v485 `32010d9c-f2d6-4bfd-a715-bebda34aa430`: among the 1,000 latest rows, phases include source_history 348, original_acquire 22, original_caption 47, snapshot_status 90, capture_upload 1, capture 1, verify 3, finish 1, apply 487. Snapshot statuses include one `complete`, 88 `pending`, one `upload_required`; one `capture` result is `pending`; one `capture_upload` result is `started`. Finish and verify receipts still need exact nested payload inspection. The complete native snapshot is at `applied_sequence=70039`.
- Last 200 checkpoint seed rows for the target Dataset are all `pending` with NULL `package_json` and `version`; this is an observed lower bound, not the table total. These are pre-capture attempt rows, not upload receipts.
- This points to a likely stall after native snapshot generation in capture/upload/finalization, but exact `capture_upload`, `finish`, and `verify` receipts are required before assigning the failure cause. No production mutation.

## 15. Seed inventory and v485 blob receipt — 2026-12-27 ~10:06 UTC

- Full grouped `rkb_dataset_seed` inventory for `zigomaro/rkb-pg-checkpoints` (read-only): `pending=1242` (all `package_json=NULL`, no version); `publishing=35` (all package JSON present, no version); `verified=1153` (all have version); `published=1` (legacy seed version 1). Prefix totals: `dataset-checkpoint` pending 1242, `dataset-checkpoint` publishing 35, `dataset-checkpoint` verified 917, `dataset-prune` verified 227, `schema-migrate` verified 9. Thus 35 real package-bearing attempts are stuck in publishing; they are distinct from the 1242 blank pre-capture intents.
- Last verified target checkpoint is Dataset version 1188, operation `dataset-checkpoint:432fdaac...`, base_sequence=66843, database_generation `rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50`, manifest SHA `f86aef0c...`. It contains PG archive `pg-f804c16...blob`, size 8,666,624,000 bytes, SHA `1e450aa2...`; source-control 17,798 bytes; journal-control 1,769,038,278 bytes, SHA `44aca966...`. These hashes/sizes match the current official Kaggle Dataset listing, establishing v1188/66843 as the last verified PG Dataset baseline.
- The v485 candidate native snapshot at applied_sequence=70039 has archive metadata size 8,899,655,680 bytes, SHA `db652014...`, but its matching `rkb_dataset_blob_upload` row remains `state='reserved'`; `grant_json` is present (731 bytes; values were not read). The single `capture_upload` receipt remains `status='started'`. Thus upload completion is NOT confirmed and the archive is not proved to be in a Dataset version.
- The 35 `publishing` package-bearing attempts are historical and predate the current verified baseline; the newest examined package has base_sequence=51652 (and a 1.434GB journal-control). They do not prove v485/70039 reached publishing. The exact v485 operation-key seed row still needs correlation.
- Query used BgeQueue `mode=ro` + `PRAGMA query_only=ON`; no production state changed.

## 16. Exact v485 finish/verify/upload receipts — 2026-12-27 ~10:07 UTC

- Exact primary-key read of eight known v485 `recovery_phase` jobs: all eight have local `jobs.state='done'`.
- Three `verify` receipts (jobs `63975a51...`, `d5bf1246...`, `d7273697...`) each explicitly returned `database.mode=VERIFIED_INITIALIZED`, `applied_sequence=70039`, schema_version=49, for database generation `rkb-v4-587309...` and writer generation v485. The `finish` receipt (`c1a4af7a...`) returned a completed finish reference; its `final_head` ObjectRef is `recovery/v1/.../manifests/da187...`, `last_sequence=70039`.
- Native `capture` returned `status=pending` with a handle. `snapshot_status` first returned `upload_required`, then `complete` with archive metadata as recorded in section 15.
- The crucial `capture_upload` phase (`df8bf9ee...`) has local `jobs.state='done'`, but its actual result payload is only `{status:'started'}`. This means the request was accepted and an asynchronous upload was started; it does NOT mean the blob has finished uploading. The local `rkb_dataset_blob_upload` row remains `state='reserved'`. Actual blob upload completion/readback is therefore unconfirmed.
- No v485 package was persisted as `publishing`, and no Dataset version has been linked to this candidate. The last confirmed version remains 1188 / base_sequence 66843.
- Next: inspect the native uploader/status-poll code and use the exact existing v485 capture handle/operation only if the existing protocol explicitly permits a safe status poll; do not create a replacement upload, capture or kernel.

## 17. Native capture/upload reached `complete`; remaining boundary is Dataset seed/publication — 2026-12-27 ~10:08 UTC

- `RecoveryPhaseDispatch._resolve_io()` proves the native state machine: for a `capture` result `pending`, it polls `snapshot_status`; on `upload_required` it starts `capture_upload` and requires exactly `{status: started}`; then it continues polling until `snapshot_status=complete` and returns the completed descriptor. This is the exact v485 receipt sequence. Therefore the native PG snapshot/capture-upload flow reached its final `complete` state and returned blob SHA/size/key.
- `rkb_dataset_blob_upload.state='reserved'` is not an upload completion marker. `DatasetSnapshotTicketIssuer.reserve()` sets it at grant creation; `uploaded_file()` validates only operation ref + expected name/size/SHA metadata and does not change it to `uploaded`. Do not infer failed blob transfer from this field.
- The snapshot is still not proven to be in a versioned Dataset. The next steps in `SourceDatasetSeed.capture_once()` are: resolve archive metadata with `uploaded_file()`, write `source-control.json`, build/PUT the entire `journal-control.json`, persist `package_json` with state `publishing`, call `publisher.finalize()`, then perform reconcile/readback/promote. For the v485 exact sequence, no matching seed package has yet been found and the currently visible Kaggle Dataset remains version 1188/base_sequence 66843.
- The likely failure boundary is now post-capture: control-file generation/PUT, package persistence, or Dataset finalize. The 1.77GB journal-control path is the leading hypothesis, not a proven exception yet. Next inspect API logs / operation key and exact seed state to locate the specific failing call. No production mutation.

## 18. Bounded seed-key lookup timeout — 2026-12-27 ~10:12 UTC

- A diagnostic script attempted to compute the deterministic v485 checkpoint operation key from `(provider_ref, previous_version=1188, database_generation, applied_sequence=70039)` and inspect its seed row, but also queried the huge `jobs` table by `idempotency`. The tool timed out at 30 seconds; operation `op_bb434ff4a0f091bd6cc2a614` is explicitly `outcome_unknown` according to both `recovery_snapshot` and `operation_get`. Do not replay this request key or operation.
- The script only opened BgeQueue SQLite with `mode=ro` and `PRAGMA query_only=ON`; no production mutation occurred. Its output is UNKNOWN and must not be treated as absence of the seed row.
- The deterministic key was then computed locally from the code expression without querying SQLite again. The exact v485 tuple `['zigomaro/rkb-pg-checkpoints', 1188, 'rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50', 70039]` hashes to `dataset-checkpoint:972d9a1951906af9fe8dda4b06e3724e09e59cc0e6764baf32944fbbba09800d`, exactly matching the first pending seed row in the earlier successful inventory. That row has `state='pending'`, `package_json=NULL`, `version=NULL`. Thus v485 definitely never persisted a publication package; the failure was after native snapshot capture/complete and before the transition to `publishing`. Candidate failure points: descriptor resolution, manifest/source-control generation, full journal-control preparation, or direct PUT of one of the three control files. Dataset finalize/reconcile was not reached for this operation.
- No retry of the unknown script occurred. No production mutation.

## 19. API restart and historical log availability — 2026-12-27 10:13 UTC

- `regional-knowledge-base.service` is active, MainPID 3663, NRestarts=1, ExecMainStartTimestamp 09:02:26Z, WorkingDirectory `/home/dev/.local/share/regional-knowledge-base/releases/b2fad8dc0ae90043463631a7a281c2c9ddb9a73e/source`.
- `regional-knowledge-bge-controller.service` is active, MainPID 1391, NRestarts=0, started 09:00:52Z, release `9f879963...`.
- Host inventory registers only `bge_controller` as a file log; there is no registered API log target. The API user journal returns 251 lines, beginning after the 09:02 process start; system-scope journal has only two lines. No v485-era exception/OOM-kill evidence is available in this retained journal.
- Therefore the exact exception that stopped v485 is UNKNOWN. `NRestarts=1` proves a process restart count, not the cause; do not state OOM as fact. The likely post-capture control serialization/upload path remains a hypothesis based on the exact pending seed row, not a proven exception.
- No service/runtime/PG/Dataset action performed.

## 20. v485 terminal event and v486 dispatch — 2026-12-27 10:14 UTC

- BGE controller journal records v485 run `32010d9c-f2d6-4bfd-a715-bebda34aa430` as `bge_run_expired` at 09:01:22Z: state=ready, age_s=47498.544 (~13h11m), runtime_age_s=41130.928 (~11h25m), heartbeat_age_s=31832.298 (~8h50m), useful_age_s=31825.675 (~8h50m). It is then marked provider phase ERROR/terminal.
- Controller dispatched v486 `6243deb7-a0d0-4940-86cf-e15f5ef0f347` at 09:01:44Z with preflight ready (2 datasets / 4 files). Its early provider terminal polling returned QUEUED/unknown even though the official Kaggle CLI and subsequent PG apply receipts showed active work.
- v485's native snapshot-complete receipt was at ~21:45Z the previous evening. It then ceased useful work for ~8h50m before controller expiration; no new Dataset version appeared. This timeline is consistent with a post-capture stall in the API/control-file/package path, but it does not prove which call failed or prove OOM. API historical logs were unavailable; `NRestarts=1` alone is not a cause code.
- Controller also logged `main_rotation state=deferred error_type=RuntimeError` near 09:01:38Z; exact source/cause unknown.
- Keep v486's live run and ownership intact; do not infer v485's native snapshot became a published Dataset. No production mutation.

## 21. v486 live recheck — 2026-12-27 10:17:43 UTC

- Official Kaggle CLI still reports `zigomaro/rkb-bge-m3-cpu` as `KernelWorkerStatus.RUNNING`.
- API journal shows the same run `6243deb7-a0d0-4940-86cf-e15f5ef0f347`, connection_generation=1, with `recovery_phase=apply` dispatch/receipt/settled accepted plus SOURCE_VECTOR_RESULT and HEARTBEAT_ACK through 10:17:43Z. This is active recovery traffic, not proof of PG commit.
- `zigomaro/rkb-pg-checkpoints` files remain unchanged: base-manifest 2,769 B; journal-control 1,769,038,278 B; PG archive 8,666,624,000 B; source-control 17,798 B. No newer Dataset version evidenced.
- No `finish`, `verify_initialized`, DB Saved or new Dataset version observed. No production mutation; keep live run untouched.

## 22. Recovery store schema inspection — 2026-12-27 10:18 UTC

- Read-only BgeQueue schema inspection confirms `rkb_dataset_recovery_objects(storage,key,data,token,covered_version)` with primary key `(storage,key)` and partial index `rkb_dataset_recovery_pending`. `covered_version IS NULL` identifies entries not yet represented by a verified Dataset promotion; non-NULL rows have an exact covered Dataset version.
- `rkb_control_spool_meta` contains `stream`, `sequence`, and `accepted_sequence`.
- This schema permits aggregate counts and `SUM(length(data))` by `storage` and covered/uncovered class without reading BLOB bodies into Python. Next measure exact hot-tail vs covered-history size, read-only. No rows were changed or BLOB payloads inspected.

## 23. Full recovery-store aggregate timeout — 2026-12-27 10:21 UTC

- A read-only aggregate over all `rkb_dataset_recovery_objects`, grouped by `storage` and covered/uncovered state, timed out after 30 seconds. It used `mode=ro`, `PRAGMA query_only=ON`, and only COUNT/SUM(length(data))/MIN/MAX metadata (no BLOB extraction). No mutation occurred.
- Recovery snapshot marks operation `op_853446951784c0be0bebfefd` outcome_unknown; it MUST NOT be replayed. Its lack of result is not evidence that the store is empty or that the query partially succeeded.
- Next measurement is narrowed to the existing partial index `rkb_dataset_recovery_pending` and `covered_version IS NULL`: first inspect `EXPLAIN QUERY PLAN`, then count/sum only the uncovered hot tail. Do not retry the full-table aggregate.
- Recovery snapshot confirms existing `work_e0d805d30ecdd868dfabce68` remains active and `safe_to_start_new_side_effect=false`; keep using the existing work and do not spawn competing work.

## 24. Indexed uncovered-tail count — 2026-12-27 10:22 UTC

- `EXPLAIN QUERY PLAN` for `covered_version IS NULL` confirms use of partial index `rkb_dataset_recovery_pending`; the query does not scan covered historical records.
- There are exactly 19,394 uncovered objects in storage hash `bd56fbcdf877a3ef75df7fd72d9b26ce24fb4a8ccfd489b7b84d44bca3bb0ba2`; individual data lengths range 389–93,125 bytes and average 3,844.45 bytes.
- Exact `SUM(length(data))` remains to be measured; the count/average suggest a hot tail on the order of 75 MB, but this estimate is not a measured total. This is materially smaller than the 1.77GB JSON that currently contains historical covered entries.
- Query was SQLite mode=ro + query_only; no BLOB values or rows were changed.

## 25. Exact hot recovery delta payload — 2026-12-27 10:23 UTC

- Using the partial index `rkb_dataset_recovery_pending` and predicate `covered_version IS NULL`, exact aggregate result for storage `bd56fbcdf877a3ef75df7fd72d9b26ce24fb4a8ccfd489b7b84d44bca3bb0ba2`: 19,394 uncovered objects; `SUM(length(data))=74,559,239` bytes (71.1 MiB); min 389/max 93,125 bytes. All uncovered object keys share first path segment `recovery`.
- This is an exact measure of the local hot/uncovered object payload, not a proof that every row is sufficient/necessary for the eventual v2 recovery contract. Acceptance-chain anchor semantics still need to be proven.
- The current published v1188 `journal-control.json` is 1,769,038,278 bytes. The hot/uncovered payload is only ~4.2% of that byte size; the rest of the exported file is historical/covered material and serialization overhead. This strongly validates separating PG checkpoint publication from full historical recovery serialization.
- Aggregate was SQLite mode=ro + `PRAGMA query_only=ON`; no BLOB bodies were loaded into Python, no data changed.

## 26. v486 progress and recovery-tail stream — 2026-12-27 10:24 UTC

- Last 300 v486 `recovery_phase` job rows are all `apply`: 250 `applied`, 49 `rejected_precondition`, 1 still `claimed` with no result. Latest confirmed result sequence is 69182; sampled completed result sequences range 68884–69182.
- `rkb_control_spool_meta` still reports stream `rkb-kaggle-v4-rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50`, `sequence=70040`, `accepted_sequence=70039`. v486 has not reached accepted head 70039, so no checkpoint capture yet. Exact live PG cursor and outstanding count remain UNKNOWN until run completion + finish/verify receipts.
- All 19,394 uncovered recovery objects (74,559,239 bytes) are within one namespace: `recovery/v1/8109159ca03ab8f57d1fb263b08ccf0a7fe16a4fc37d93813725fa8c24829283`. The query selected only key and length(data), never BLOB bodies. No production mutation.

## 27. Uncovered tail contents — 2026-12-27 10:25 UTC

- Exact category breakdown (all `covered_version IS NULL`, indexed read-only query): segments 3,174 / 31,294,071 B; commands 3,174 / 29,872,119 B; outcomes 3,174 / 7,846,021 B; manifests 3,174 / 2,105,363 B; accepted/sequences 3,174 / 1,840,920 B; accepted/manifests 3,174 / 1,234,686 B; recovery-intent snapshots 349 / 365,582 B; head pointer 1 / 477 B.
- Counts sum exactly to 19,394 objects and bytes to 74,559,239. This is 3,174 operation bundles (command, segment, outcome, manifest, two accepted indexes), plus 349 recovery-intent snapshots and one head pointer. The tail has clear structure, not an arbitrary untyped set.
- This supports a bounded hot append-only delta after the PG checkpoint, but before use as a v2 contract we still need the exact accepted-sequence range and proof linking it to v1188 base_sequence 66843 and current accepted_sequence 70039. No BLOB body was read and no mutation occurred.

## 28. Initial sequence-range query corrected — 2026-12-27 10:26 UTC

- A covering-PK query by storage + accepted/sequences key prefix returned 70,039 sequence keys, range 1–70,039. Its plan used the PK index and it did not filter `covered_version IS NULL`; therefore this is the full retained history, not the uncovered tail.
- Do not use 1–70,039 as the hot-tail sequence range. Next query must include `covered_version IS NULL` and verify the partial-index query plan before interpreting the result. No rows were changed.

## 29. Exact uncovered accepted sequence range — 2026-12-27 10:27 UTC

- Corrected query includes `covered_version IS NULL` and selects sequence suffixes from the indexed `(storage,key)` range. It returns 3,174 keys, all numeric and contiguous: min=66866, max=70039. This exactly matches the 3,174 uncovered operation bundles and current `accepted_sequence=70039`.
- Last verified PG Dataset v1188 has `base_sequence=66843`; therefore IDs 66844–66865 (22 numbers) lie between PG base and uncovered-tail start. These are marked covered or have no key; exact covered_version values and corresponding Dataset base must be checked before accepting the v2 anchor boundary.
- Query was SQLite mode=ro/query_only and read only key suffixes. No mutation.

## 30. Coverage/base-sequence discrepancy — 2026-12-27 10:28 UTC

- Exact primary-key lookup of numeric accepted-sequence IDs 66844–66865 found all 22 rows and each had `covered_version=1188`. The SQL text range also returned two extra lexical matches `6685` and `6686` (covered_version=276); these are excluded from the numeric range.
- Dataset v1188 seed metadata reports PG `base_sequence=66843`, while its local `covered_version=1188` markers also cover accepted-sequence objects through 66865. This is not yet a proven data-loss defect: `base_sequence` and accepted-journal sequence may have distinct semantics, or the coverage marking may be broader than the PG applied prefix. Do not equate `covered_version` with PG applied-prefix inclusion until clarified.
- The apparent discrepancy is now explained by source code: the PG prefix proof at N is captured under `prefix_guard`, then the guard is released before native physical PG capture; after that capture completes, `_journal_control()` is generated at the then-current recovery head M, which may have advanced beyond N. The base manifest records the proof's `journal_head` at N. `promote()` marks `covered_version` for every exact object included in the subsequently published journal-control file, including the journal tail N+1..M. Thus `covered_version` means “present in that Dataset's recovery journal snapshot”, NOT “inside the PG archive”.
- For v1188 this is consistent: PG base N=66843; journal snapshot additionally covered accepted sequence pointers 66844–66865; its journal head M=66865. The new uncovered tail begins at 66866 and continues through accepted_sequence 70039. This is not a gap or data-loss signal.
- New PG checkpoint should record exact PG base N and base journal head; the concurrently advanced recovery journal snapshot records its own tail head M2. Only the delta after the base head needs to be packaged, while operations <=N are reconstructed/verified through the PG `applied_ops` prefix. Do not equate Dataset `covered_version` with PG prefix membership.

## 31. Meaning of `covered_version` and the two-cut checkpoint — 2026-12-27 10:29 UTC

- `SourceDatasetSeed.capture_once()` obtains drained `proof` under `prefix_guard` at PG applied prefix N and records `proof.head` in the base manifest, then releases the prefix guard before slow physical PG backup/upload. This deliberately allows new accepted commands to arrive during native capture.
- After native archive capture completes, it calls `_journal_control()` and serializes the recovery store at the then-current journal head M (M may exceed N), then uploads control files and publishes the version.
- `DatasetRecoveryStore.promote()` reads back the exact journal-control file and marks every included object with matching key/data/token as `covered_version=dataset_version`. This field means “exact bytes included in this Dataset's recovery-journal snapshot and promoted”, not “operation is physically inside that Dataset's PG archive”.
- Therefore v1188 is consistent: its PG archive base is N=66843, while its journal snapshot includes accepted pointers 66844–66865 (tail N+1..M). Its journal head is effectively M=66865. The new uncovered tail starts at 66866 and continues through accepted_sequence 70039. This is not a gap/loss signal.
- For v2, preserve two exact cuts: PG base `{N, database_generation, writer_generation, applied_prefix_sha256, base_journal_head}` and recovery tail snapshot `{M, tail_head, hashes}`. The PG archive's `applied_ops` verifies history through N; the journal tail contains only accepted/control records after the base head through M. A subsequent snapshot may have N=M=70039, leaving an empty or tiny post-base tail. Never infer PG inclusion from `covered_version` alone.
- Finding was cross-checked against source order in `kaggle_dataset_seed.py` and exact marking logic in `dataset_recovery_store.py`; no production mutation.

## 32. Exact acceptance pointer chain samples — 2026-12-27 10:30 UTC

- Read-only samples of accepted pointers 66844, 66865, 66866, 70039 all report stream `rkb-kaggle-v4-rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50`, codec `rkb.accepted-sequence.v1`; all equal `rkb_control_spool_meta.stream`.
- Pointer 66844 references manifest `5236...` with `last_sequence=66844`; pointer 66865 references manifest `645d...` with `last_sequence=66865`; pointer 66866 references manifest `f253...` with `last_sequence=66866`; pointer 70039 references manifest `da187...` with `last_sequence=70039`.
- Coverage: 66844 and 66865 have `covered_version=1188`; 66866 and 70039 are uncovered. Therefore v1188 contains PG base N=66843 plus a contiguous accepted-journal tail N+1..M=66865. The new uncovered tail starts at M+1=66866 and ends at accepted head 70039. No gap exists in the recovery acceptance chain.
- An earlier diagnostic's `stream_matches=false` was a probe bug: it compared the actual stream string with the hashed storage namespace. Corrected probe compared it to the spool meta stream and all four matched. No data mutation.

## 33. v486 still active; operational boundary confirmed — 2026-12-27 10:32 UTC

- Kaggle CLI still reports `zigomaro/rkb-bge-m3-cpu` as RUNNING. API service journal shows the same v486 run `6243deb7-a0d0-4940-86cf-e15f5ef0f347` dispatching/settling `apply` jobs through 10:32:54Z. Target PG Dataset remains unchanged at v1188. No `finish`, `verify_initialized`, or new Dataset version observed. Do not stop or rotate v486.
- The two-cut semantics are now source-proven: the PG archive cut N is taken under a short prefix guard; native backup/upload runs without holding that guard; the recovery journal snapshot is then cut at current head M. Existing v1 Dataset thus stores PG base N plus a bounded tail N+1..M in the same journal file, but also redundantly includes all history <=N.
- Correct v2 should retain this temporal safety while removing only the redundancy: manifest anchors PG base N and base journal head; a compact tail file contains exactly the journal entries after that anchor up to M, plus its own head/hash. A restore validates the PG applied_ops prefix through N and then the tail chain from the exact base ObjectRef through M. Operations accepted after M remain local/uncovered and are not silently discarded.
- Full local SQLite remains append-only; an optional cold Kaggle Dataset snapshot of that SQLite is independent and can lag without blocking PG Dataset publication. This does not require new infrastructure.

## 34. Tail-only v2 requires a coordinated anchored restore protocol — 2026-12-27 10:34 UTC

- Current v1 `RecoveryJournal.head()` always calls `read_segment(ref)`. `verify_chain()` can stop at an ObjectRef but no caller currently binds that stop to a verified PG prefix. `_published()` checks accepted indexes or walks manifests; `verify_accepted()` delegates to `_published`; `locate_accepted()` resolves accepted-sequence pointer to exact segment; `_occupied_command()` requires accepted-manifest proof and exact segment; `bootstrap_indexes()` walks to genesis.
- `NativeSourceHistoryVerifier._verify()` reads the live head, walks every manifest/segment to genesis, requires contiguous sequence 1..head, and compares each exact command and accepted manifest SHA to PG `applied_ops` through `applied_seq`, then classifies the un-applied tail. Fresh-host restore therefore cannot use a tail-only journal under current code.
- V2 needs one explicit base-anchor `{stream, base_ref, base_sequence=N, database_generation, writer_generation, applied_prefix_sha256}`. Validate it against the immutable PG `applied_ops` prefix restored from the same physical archive; then verify only the journal suffix after `base_ref`.
- For accepted operations <=N, `verify_accepted`/`locate_accepted` must consult the immutable PG ledger (sequence, operation key, exact command bytes/hash, accepted manifest SHA, status/outcome) instead of requiring old remote accepted indexes. For operations >N, normal tail objects/indexes remain authoritative.
- `head()` must treat the exact base ref as the effective head when the tail is empty and allow the first post-base segment to chain from it. `_published()` and `bootstrap_indexes()` must stop at that verified base and never crawl beyond it. `NativeSourceHistoryVerifier` validates the PG prefix/fingerprint once, then verifies and classifies only tail >N.
- Preserve the v1 restore path for all old Dataset versions. This is a coordinated restore/authority protocol, not a one-file format conversion. No production mutation.

## 35. Skill install and writer test verification — 2026-12-27 10:36 UTC

- Read and installed the full local `kaggle-warm-debugging` skill catalog (SKILL.md plus five references) into `/home/dev/.codex/skills/kaggle-warm-debugging`. Source pin is `2102f08478e532b44f2b0e0dfcba8fb11565ac63`; SKILL.md and five references match pin. The current RKB profile contains two later owner-approved runtime notes; only this profile was updated in the installed copy to current SHA256 `0f6df8f2...`. Previous pinned profile preserved at `references/rkb-profile.md.bak-2102f084` SHA256 `29969f56...`.
- Re-ran focused writer test with explicit Python environment: `PYTHONPATH=src pytest tests/test_kaggle_dataset_checkpoint.py -q` under `/usr/bin/python3`; PASS, 40 tests, exit_code=0, 9.84s. The earlier invocation failed only because Python import path was missing.
- This confirms only the current bounded-memory writer unit suite. Anchored v2, fresh-host restore, whole capture→publish→readback→promote lifecycle and production Dataset remain unverified. No production service/PG/Dataset change.

## 36. Live v486 recheck — 2026-12-27 10:40 UTC

- Re-read this incident before production inspection. Official Kaggle CLI still reports `zigomaro/rkb-bge-m3-cpu` as `KernelWorkerStatus.RUNNING`.
- API logs show the same run `6243deb7-a0d0-4940-86cf-e15f5ef0f347`, connection_generation=1, still dispatching and settling `recovery_phase=apply` with `RESULT_ACK` through 10:40:17 UTC. No `finish` or `verify_initialized` appeared in the inspected tail.
- Controller's last terminal poll still says QUEUED/unknown for v486; it is stale and conflicts with both official Kaggle RUNNING and live API traffic. Treat terminal provider state as UNKNOWN, not ended.
- Target Dataset file list and sizes remain unchanged from 2026-12-25 (base-manifest 2,769 B; journal-control 1,769,038,278 B; PG archive 8,666,624,000 B; source-control 17,798 B). No new Dataset Saved version or pointer advancement.
- Last confirmed checkpoint remains Dataset v1188/base_sequence 66843. Do not stop or rotate v486 or start a competing kernel. No production/service/kernel/Dataset/PG/recovery-row mutation in this inspection.

## 37. v486 exact apply tail — 2026-12-27 ~10:42 UTC

- Read this file before the next operation. A bounded read-only query of the last 1,500 `recovery_phase` jobs for v486 (`6243deb7-a0d0-4940-86cf-e15f5ef0f347`) found all rows in `apply`: 1,322 `applied`, 177 `rejected_precondition`, one UNKNOWN/empty result. Sequence range 68150–69648; latest classified result was `applied` at sequence 69648 (10:42:01Z).
- The UNKNOWN row is job `d86068cf-2b5c-43ef-a20e-b8aeded8a176`; it has an empty result payload and must be reconciled by its original operation/receipt. Do not replay it.
- Local control spool meta remains `sequence=70040`, `accepted_sequence=70039`. This is a separate high-water marker, not proof the live PG cursor is 70039 or 69648; reconcile exact pending/unknown operations and native database cursor before capture.
- Kernel RUNNING and Dataset v1188 remain as in §36. No production mutation; BgeQueue opened mode=ro/query_only.

## 38. v1 restore regression baseline — 2026-12-27 10:37 UTC

- Before prototyping the v2 base-anchor path, ran `PYTHONPATH=src pytest tests/test_recovery_journal.py tests/test_source_history_verifier.py -q` under `/usr/bin/python3` in the same dirty worktree. PASS: 79 tests, exit_code=0, 7.804s.
- This confirms current v1 chain, acceptance, native source-history restore and renewal tests pass before new code. No source was changed by this test; no production mutation.

## 39. Latest v486 progress — 2026-12-27 10:46 UTC

- Official Kaggle CLI still reports `zigomaro/rkb-bge-m3-cpu` as RUNNING. Target Dataset file list remains unchanged from v1188: base-manifest 2,769 B; journal-control 1,769,038,278 B; PG archive 8,666,624,000 B; source-control 17,798 B. No newer Dataset version evidenced.
- API logs show the same run `6243deb7-a0d0-4940-86cf-e15f5ef0f347` dispatching/settling apply through 10:46:43Z.
- A fresh indexed read-only BgeQueue sample of the latest 300 recovery_phase jobs: 266 applied, 33 rejected_precondition, 1 claimed without result; sequence range 69485–69783, latest completed applied sequence 69783. `rkb_control_spool_meta` still sequence=70040, accepted_sequence=70039.
- Run is approaching the accepted head but completion is not yet proved. Do not start checkpoint capture mid-apply, and do not stop/rotate this kernel. No production mutation.

## 41. Compatible delta publication strategy — 2026-12-27 ~10:48 UTC

- Selected the lower-risk transition: retain the v1 `journal-control.json` from last verified Dataset v1188 as an immutable baseline object. For the next PG Dataset versions, reuse the exact already-published Kaggle upload token/url from the verified package and add a new `journal-delta.json` containing only recovery objects whose `covered_version IS NULL OR covered_version > journal_base_version` (currently base v1188). The delta is cumulative relative to this stable base, so all post-v1188 writes remain available after fresh-host restore.
- Why this instead of immediate RecoveryJournal PG-anchor rewrite: this keeps the entire existing v1 segment/manifest chain and current genesis-to-head restore verification intact. It does not change `verify_accepted`, WSS/native worker acceptance or PG ledger semantics. Code already reuses old upload tokens in `_prune_verified()` by reconstructing `DatasetUpload` from a prior verified package and passing it to `publisher.finalize()`; reuse semantics still require an isolated test.
- Next checkpoint package should contain PG archive + base-manifest + source-control + retained original journal baseline token + a fresh cumulative delta upload. Thus 1.77GB remains present as a prior immutable Dataset file but is not retransferred on each PG checkpoint. The actual newly transferred recovery data is the bounded delta, initially estimated ~74.6MB from local object sizes; exact prepared-file bytes/SHA must be measured before publication.
- `DatasetCheckpoint`, fresh-host `_import`, `promote`, publisher read allowlist, and mounted-journal verification must be extended to understand baseline + delta. Old v1 versions remain readable unchanged. Import must apply baseline first and then delta; promote may mark only exact delta objects as covered by the new version. Never reinterpret `covered_version` as PG-applied coverage.
- Keep the stable base at v1188 initially; re-exporting cumulative delta avoids a growing number of file tokens. Later, if its size warrants, compact/rebase the journal baseline via a separately tested cold-archive or SQLite-backup path. A separate Journal Dataset remains an optional later hardening, not a prerequisite for saving PG.
- This is an implementation proposal pending local tests and an isolated fresh-host candidate restore. No production Dataset, PG, services, or live v486 run changed by this decision.

## 40. v486 nearing accepted head — 2026-12-27 10:48 UTC

- Kaggle CLI still reports `zigomaro/rkb-bge-m3-cpu` as RUNNING; target Dataset still matches version 1188.
- API logs show v486 `6243deb7-a0d0-4940-86cf-e15f5ef0f347` dispatching/settling apply through 10:48:14Z.
- Latest 300 BgeQueue phase jobs (read-only): 274 applied, 25 rejected_precondition, 1 claimed/empty; sequence range 69600–69898, latest completed applied sequence 69898. The control spool accepted head remains 70039.
- Approximately 141 accepted sequence positions remain after the latest completed apply sample, plus one claimed phase job. No `finish` / `verify_initialized` observed. Do not start capture or rotate during apply. No production mutation.

## 42. Latest Dataset artifact publication — 2026-12-27 11:12–11:35 UTC

- Fresh official Kaggle CLI read after the owner reported `dataset-checkpoint:972d9a1951906af9fe8dda4b06e3724e09e59cc0e6764baf32944fbbba09800d` as Successful: `datasets files zigomaro/rkb-pg-checkpoints` returned current artifacts with creation times 11:12:14–11:14:33 UTC: `base-manifest.json` 2,769 B; `source-control.json` 19,238 B; `journal-control.json` 1,871,842,809 B; `pg-d12b17167dba8abe1c9c65a2de2ec7e4a74f55149c7b6edda1257455db39754e.blob` 8,899,655,680 B.
- `datasets status` returned `ready`; `kernels status zigomaro/rkb-bge-m3-cpu` still returned RUNNING. The API journal at 11:34 UTC still showed run `6243deb7-a0d0-4940-86cf-e15f5ef0f347` issuing live control/read traffic.
- The current file set still contains one 1.87GB `journal-control.json` and no `journal-delta.json`. This strongly indicates a new artifact set was published, but the CLI file listing alone does not establish exact Dataset version number, seed row state, recovery-pointer promotion, exact PG `applied_sequence`, readback hashes, or successful fresh-host restore.
- The latest observation therefore separates two outcomes: a new PG archive artifact now exists in the visible Dataset, while the architectural dependency on the full oversized journal remains uncorrected. Kaggle CLI 2.2.4 emitted an outdated-version warning. Controller journal showed a transient `SQLITE_BUSY` at 11:29:37 UTC and a recovered tick at 11:29:42 UTC; this is not assigned as the checkpoint cause. No Dataset, PG, kernel, or service mutation was performed.

## 43. Exact v1189 checkpoint verification and remaining publication coupling — 2026-12-27 11:37–11:39 UTC

- Read-only local BgeQueue metadata lookup found the exact owner-reported seed operation `dataset-checkpoint:972d9a1951906af9fe8dda4b06e3724e09e59cc0e6764baf32944fbbba09800d` in state `verified`, Dataset version **1189**, previous_version 1188, database_generation `rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50`, base_sequence **70039**, manifest SHA256 `acc012dcbec9549e4495b6240622b3ed7a5d5e73c4117d5cec958bb8d3b74152`.
- Exact package: PG archive `pg-d12b17167dba8abe1c9c65a2de2ec7e4a74f55149c7b6edda1257455db39754e.blob`, 8,899,655,680 B, SHA256 `192bdafe621901b56f13cffb26fb49bc279b5b567b33286662c0de1172a0f5a5`; base-manifest 2,769 B; source-control 19,238 B, SHA256 `6bf38f862c5ce923aeda5b50131adc12aefe4af07f871fbf462b5a8142deaa5`; journal-control **1,871,842,809 B**, SHA256 `6a40cda2b71e021c25e5e0c71122e01353ffe5d6ca43db8d2d90880a0855411b`. There is no `journal-delta.json` in this verified package.
- The local `verified` state is written only after `_capture_verify()` and `DatasetRecoveryStore.promote()` in the current `_refresh` flow; it is strong local evidence of readback/pointer promotion, but fresh-host restore has not yet been proven in this iteration. Do not equate Dataset seed state alone with successful full recovery.
- A separate `dataset-prune:6341257...` row is currently `publishing` with `previous_version=1189`, `base_sequence=70039`, and no version. Its provider effect remains to be reconciled; do not retry it or infer success. This is post-checkpoint retention/prune and must not be allowed to obscure v1189 evidence.
- A read-only script invocation was denied at the workspace guard due to tracked digest drift before it launched. `recovery_snapshot` confirmed the operation failed precondition, no uncertain operation, and a concurrent edit to `tests/test_kaggle_dataset_checkpoint.py`; HEAD remains `648e0cc4e32b6cb20606b6a13aa144fad338c9e3`, current tracked workspace digest `a007b5f86bdea43e6d3ce5f04f9ad953e0e32a68ad7fbe0505e82fab66d830a6`. No production effect occurred.

## 44. Focused compatibility and checkpoint retry tests — 2026-12-27 11:41–11:43 UTC

- Reconciled the already-running `tmp_run_checkpoint_focus.py` job `job_f038297d92b71871de63559d`; it completed with Python `/usr/bin/python3`, `PYTHONPATH=src`, exit_code=0: **11 passed in 4.04s**.
- Cases include canonical unknown handling, bounded control grouping, retry after upload-ticket expiry, lost finalize/verify ACK recovery, late control CAS retention, writer retirement guards, and reuse of the verified v1 baseline grant with delta/rebase behavior on a clean host.
- This is focused unit evidence for the compatible v1-baseline + cumulative-delta implementation only. It does NOT prove full suite/CI, real Kaggle provider token reuse, complete fresh-host v1→delta restore, or production rollout. No production Dataset/PG/kernel/service mutation occurred.
- Since the test edits were already present and the test job completed, the tracked workspace digest at the prior probe remained `cd36f4373fb52d30c287909c54fa40966d5cce333d03815e15b0522a33c8d73c`; no concurrent tracked modification was observed during that job.

## 45. Continuity and ownership correction — 2026-12-27 11:54 UTC

- Owner explicitly rejects attributing Dataset v1189 to the work performed in this investigation. Treat v1189 only as an observed checkpoint produced by the pre-existing runtime/resources; do not claim it as an implementation, deployment or delivery result by this work.
- The incident remains unresolved. v1189 still packaged the 1,871,842,809-byte full journal-control.json; this does not implement the required decoupling. No verified production rollout of the candidate baseline+delta code or fresh-host restore is recorded.
- The owner requires one persistent incident file plus one persistent working-memory file, and every new session must read both before any diagnosis/action. The canonical pair is this incident file and docs/restore-context/rkb-pg-checkpoint-journal-20261227.md.
- Registry readback for inc_03be1a0ac1836f94e28e6aac still returns a top-level title/summary about the older Herrmann/SEM/BGE startup episode, although its timeline contains the 2026-12-27 PG checkpoint observations recorded here. Treat the checkpoint document and its explicit scope as authoritative; do not switch to the Launcher, MCP OOM or old writer-generation sibling incidents. Registry metadata/scope mismatch remains an item to reconcile, not grounds to invent a new incident.
- The documentation branch is chatgpt/fix-dataset-checkpoint-oom-20261227. At this read, remote HEAD is 692a832142a2151d4368635d102e74ed2c9206ac, three commits ahead of local worktree HEAD 648e0cc4e32b6cb20606b6a13aa144fad338c9e3. The current local worktree has pre-existing uncommitted implementation edits; preserve them and reconcile the branch before any Git write. No production service, Kaggle kernel, Dataset, PG data, or recovery pointer was mutated by this documentation action.


## 46. Canonical document pair published and read back — 2026-12-27 11:55 UTC

- Published this incident file and the single working-memory document on branch `chatgpt/fix-dataset-checkpoint-oom-20261227`; both were then fetched from GitHub by exact path and verified present.
- Working memory: `docs/restore-context/rkb-pg-checkpoint-journal-20261227.md`. It records the owner's correction that v1189 is not an agent-delivered fix, the exact production/code boundary, architecture choices, known tests, unresolved UNKNOWNs, side-effect restrictions and mandatory continuation protocol.
- The remote copies are now the canonical pair for new windows. Read this incident file first and the memory file second before any further work. Keep updating these same two files; do not create parallel handoffs.
- The local investigation worktree remains dirty and behind the remote branch; no attempt was made here to reconcile or overwrite it. No production service, Kaggle kernel, Dataset, PG data or recovery pointer was mutated.


## 47. Owner clarification: project memory tool policy — 2026-12-27 12:08 UTC

- Owner clarified that the instruction must be persisted in the **project memory file**, not merely in ChatGPT account memory.
- Updated `docs/restore-context/rkb-pg-checkpoint-journal-20261227.md` with an explicit rule: do not use Codex/OpenCode as agents/executors for incident work. Use direct DevCoveer project_probe, host_probe, direct_ops_v2, typed project/host actions, official Kaggle CLI through DevCoveer and durable jobs.
- This is a project-level execution constraint and applies until incident closure. The incident and memory documents remain the only canonical pair.
- No production runtime, Kaggle Kernel/Dataset, PostgreSQL data or recovery pointer was changed.


## 48. Проверка реальных Direct Ops job receipts и continuity-gap — 2026-12-27 12:06–12:23 UTC

- Продолжена работа в точном проекте rkb-native-cause-stack-safe-wt, cwd /home/dev/projects/rkb-native-cause-stack-safe-wt, существующий work binding work_e0d805d30ecdd868dfabce68. Никакой Codex/OpenCode task не запускался; решение ведётся прямыми DevCoveer Direct Ops.
- job_list(work_id=work_e0d805d30ecdd868dfabce68, limit=100) вернул 25 сохранённых jobs. Первый запрос с дополнительным incident_id=inc_03be1a0ac1836f94e28e6aac получил incident_conflict; идентификатор инцидента не добавлять в job/work запросы, пока не выяснена фактическая привязка work binding.
- Повторный git_fetch через Direct Ops: операция op_4bdf9a208902df21b82047ec, branch chatgpt/fix-dataset-checkpoint-oom-20261227, fetched SHA ca43c489d2cf1a427be8f04208b60112d390d37d, checkout_updated=false. До этого fetch op_a8f11d49c75daa175dd054ad получил более ранний SHA 710a8a47011530ca2d48a79f1e63f60bd83fddb2. Локальный branch HEAD не переключался и не fast-forward-ился.
- Локальный git_state на 12:21:33Z: HEAD 648e0cc4e32b6cb20606b6a13aa144fad338c9e3; tracked workspace digest a5b848600ba88b5794d87675596158846b8bddef11da6aca3802ec0591772b55; staged пусто; unstaged: dataset_recovery_store.py, kaggle_dataset_base.py, kaggle_dataset_checkpoint.py, kaggle_dataset_publisher.py, kaggle_dataset_seed.py, test_dataset_recovery_store.py, test_kaggle_dataset_base.py, test_kaggle_dataset_checkpoint.py. Untracked: локальная копия incident-файла и множество tmp_*.py probes. docs/restore-context/rkb-pg-checkpoint-journal-20261227.md в этом worktree отсутствует; локальный incident-файл untracked и не является канонической копией remote.
- После fetch remote branch SHA подтверждён как ca43c489d2cf1a427be8f04208b60112d390d37d; локальный checkout остался на 648e0cc. Не делать reset/clean/stash, не checkout/merge-ить remote поверх dirty worktree и не push-ить старый HEAD. Сначала сохранить и reconcile обе стороны. Remote canonical files на момент чтения: incident blob 4f8b35150504d08467af85a9542874c7a6b96e30, memory blob b994d01a10ba351b293c99d6d2ada683e7c0d665.
- Уточнено различие идентификаторов: work_e0... — Direct Ops work binding, а не Codex task ID. read_task(task=work_e0...) ответил not_found, list_tasks(project=regional-knowledge-base, search="dataset checkpoint") вернул 0 tasks. Это не опровергает существующий work binding: его jobs находятся через direct_ops_v2(operation="job_list", payload={work_id: ...}). Не использовать Codex/OpenCode для «возобновления» этого binding.

### Job receipts, прочитанные в этой итерации

- PASS job_f038297d92b71871de63559d: tmp_run_checkpoint_focus.py, /usr/bin/python3, PYTHONPATH=src, exit 0; 11 passed / 4.04 s. Покрыты grouped control bytes, recovery после lost finalize/verify ACK, late control CAS, quiet-window restart, writer retirement/overlap guard, reuse v1 baseline grant + rebase.
- PASS job_1803e013f18ef55ab49eace4: 5 passed / 7.26 s. Проверены export только объектов за baseline, fresh Dataset restore с v1 baseline + streamed delta в двух вариантах, v2 promotion с baseline reuse/cumulative delta, workcycle baseline grant/rebase.
- PASS job_a7d81ea8805508ba2779d7b8: 2 passed / 5.40 s, fresh Dataset import v1 baseline + streamed delta (False и True).
- PASS job_c288a55e5786da5d4cbf8fbc: 1 passed / 5.05 s, v2 promotion reuses baseline and covers only cumulative delta.
- PASS job_47ce040276660743a119705e: 1 passed / 3.24 s, workcycle reuses verified journal baseline grant and rebases after clean host.
- PASS job_1608e5e58cfdd067cc9ce417: export-delta test, exit 0.
- PASS job_c3066ad364a169c4f78d4bd8: recovery-store script tmp_run_recovery_store_tests.py, exit 0; точный test count не surfaced — не придумывать число.
- PASS job_c78a8bf11bbd3cbfe5a5d3d0: Dataset base script tmp_run_dataset_base_tests.py, exit 0; точный test count не surfaced.
- FAIL job_49e81869b66426bc68d56885 и повторный FAIL job_b1d6830466e7007921f691f9: focused spool test test_work_cycle_serializes_dataset_journal_to_bounded_disk_spool. Actual PreparedControlFile.size=11,203,648, expected serialized bytes length 11,204,148; точное расхождение 500 bytes. Actual spool rolled to disk; object_count=128; SHA256 actual output a6a95946b9a2f217c8b7f468cf6094bcef714b0dcdc1beacc9bbea8d1718e3cc. Assertion failed; причина 500-byte difference пока не локализована. Это реальный failing test, нельзя маскировать как успешный streaming test.
- FAIL job_bc71cd70de6836c95ff9583b: pytest collection error, ModuleNotFoundError: No module named 'regional_knowledge', Python 3.14 invocation без PYTHONPATH=src; exit 4. Классификация — environment/import-path invocation failure, не свидетельство дефекта тестируемого кода.
- Ранее сохранённые базовые результаты из §§35,38,44 остаются: checkpoint suite 40 passed; recovery journal/source history 79 passed; focused checkpoint 11 passed. Они не доказывают real Kaggle provider token reuse, end-to-end candidate publication или production rollout.

### Вывод и следующий шаг

- Unit evidence теперь поддерживает локальный compatibility path v1-baseline + cumulative delta на уровне export/import/promote/workcycle. Но provider-backed Kaggle token reuse и полный fresh-control-host restore реальным Kaggle Dataset остаются UNKNOWN.
- Немедленный кодовый blocker — понять точное расхождение 500 bytes в spool test: сравнить writer serializer и fixture serializer, установить, какой формат является контрактным, исправить источник несовпадения, сохранить проверку exact SHA/size, затем запустить связанные tests с PYTHONPATH=src. Не менять production.
- После этого — безопасно reconcile remote branch ca43c489... с dirty checkout 648e0cc..., сохранив перечисленные восемь tracked diffs и все untracked probes. Затем проверить реальный Kaggle candidate path, token reuse, exact readback и чистый restore.
- В этой итерации production service, Kaggle kernel, Dataset version, PostgreSQL, recovery rows и pointer не менялись.


## 49. Readback после обновления continuity-файлов — 2026-12-27 12:24 UTC

- Section 48 и расширенный memory context опубликованы последовательными изменениями GitHub Contents API в этой же feature branch; exact readback подтвердил incident blob 85831a8944ce055358584927b4a7a202b36ebd52 (70,770 chars / 433 lines) и memory blob b57795951e75527370f48cc62abd4f0291e1a4da (28,053 chars / 283 lines).
- Последующий Direct Ops remote_head показал branch HEAD 13be9e9b83e57263a09d48f07e5c2abb8dcecaf5, а локальная tracking ref пока ca43c489d2cf1a427be8f04208b60112d390d37d. Локальный checkout всё ещё 648e0cc4e32b6cb20606b6a13aa144fad338c9e3. Для продолжения сначала снова выполнить git_fetch и затем сравнить состояние; не считать tracking ref свежей.
- Никаких source/production данных это обновление не меняло.


## 50. Уточнение moving branch tip для следующего окна — 2026-12-27 12:25 UTC

- После §49 канонические файлы ещё раз последовательно обновлялись; следовательно SHA 13be9e9... из §49 является промежуточным наблюдением, а не гарантированным текущим tip после всех записей.
- Remote branch следует считать движущимся; локальная tracking ref в worktree отставала. Следующее окно обязано начать с Direct Ops git_fetch точной feature branch и нового remote_head/git_state, а не использовать SHA из старых заметок для checkout/push.
- Зафиксированные рабочие receipts и failing test из §48 сохраняют силу; эта коррекция касается только указателя на состояние Git. Production не изменялся.


## 51. Streaming reader quadratic fallback fixed; affected suites green — 2026-12-27 12:53–13:01 UTC

### Root cause and implementation change

- The exact large regression tests/test_dataset_recovery_store.py::test_control_journal_over_64_mib_and_10000_objects_restores_byte_for_byte repeatedly blocked full-suite runs. Before the fix, full three-suite job job_43efd15016da3ef35c04d0e0 timed out after 240 s with 18 dots; isolated recovery-store job job_5d6b64f35c75bb7755b9ac48 timed out after 120 s at the same test. The first job's user systemd journal records 4m02s wall, 58.053s CPU, 431.4 MiB peak memory, exit 1/-9.
- Source diagnosis in DatasetRecoveryStore._journal_objects(): for the compatibility publisher API returning bytes, the parser created iter((source,)), causing the complete >64 MiB envelope to be decoded into one large string. It then sliced the remaining string once per object. With 10,001 objects, this made repeated large copies and near-quadratic work. The native provider stream path already supplied chunks.
- Applied guarded direct edit op_8d2e1f78c40ae866cbcb82f5 to src/regional_knowledge/dataset_recovery_store.py: bytes fallback now yields memory slices in 65,536-byte chunks, and both bytes and native providers use the same bounded parser path. Old file SHA256 8f192f06507de5c06f5587cda578aeabfccab13d59a3c21880cd034271752570; new file SHA256 d4e4831e19770c4387920e069d27ada769991383e72e851d511c48abb5c0aaec.
- After this change the exact >64 MiB / 10,001-object test passed in 29.99 s (job job_6f6eea675edc0753a7da92a0, pytest exit 0). This is a material fix to legacy bytes fallback behavior, not a production deployment.

### Verified test receipts after the change

All runs used Direct Ops durable jobs, /usr/bin/python3, PYTHONPATH=src, and the selected local worktree:

| Job | Suite | Result |
|---|---|---|
| job_1da3734a037d26791f7dacae | tests/test_dataset_recovery_store.py | **28 passed**, 32.10 s, exit 0 |
| job_b628797f45b0dfb7b07b25b0 | tests/test_kaggle_dataset_base.py | **20 passed**, 2.61 s, exit 0 |
| job_fb3fcd25442da722d28a03bd | tests/test_kaggle_dataset_checkpoint.py | **41 passed**, 12.20 s, exit 0 |
| job_6a5717b14ca467bdb5717dcf | tests/test_kaggle_dataset_seed.py, tests/test_kaggle_dataset_publisher.py, tests/test_recovery_journal.py, tests/test_source_history_verifier.py | **101 passed**, 33.73 s, exit 0 |

Total: **190 passing tests** across the four suites. The 64 MiB / 10,001-object test is included in the 28-test recovery-store suite; do not count it twice.

- Diagnostic test edit op_dcdcb14cfa34e043a3e8dbde changed test_work_cycle_serializes_dataset_journal_to_bounded_disk_spool to compare actual spool bytes against independently constructed expected bytes, and then compare size/SHA against the actual bytes. Its earlier 500-byte size discrepancy did not reproduce on rerun: job_b90e02371caa9791486f5293 passed. This does not identify a proven 500-byte root cause; retain the exact byte equality assertion, do not paper over a mismatch by changing the expected length.
- Earlier missing-PYTHONPATH collection failure job_bc71cd70de6836c95ff9583b remains classified as invocation/environment error (Python 3.14 without PYTHONPATH=src), not application failure.

### Current production and source boundary (read-only)

- Official DevCoveer-routed Kaggle CLI at approximately 12:57 UTC, profile zigomaro:
  - datasets files zigomaro/rkb-pg-checkpoints: base-manifest 2,769 B; source-control 19,238 B; PG archive pg-d12b17167dba8abe1c9c65a2de2ec7e4a74f55149c7b6edda1257455db39754e.blob 8,899,655,680 B; full journal-control.json 1,871,842,809 B; no journal-delta.json.
  - datasets status -> ready.
  - kernels status zigomaro/rkb-bge-m3-cpu -> KernelWorkerStatus.RUNNING.
  - CLI reports installed kaggle 2.2.4 (2.2.6 available); no upgrade attempted.
- This remains v1189/full-journal package, not the new candidate. No datasets version, upload grant, Dataset publication/prune, PG query/write, recovery row update, pointer CAS, kernel/service action, or production mutation was performed.
- Provider-backed reuse of the exact old v1188 journal-control.json upload token remains UNKNOWN. Unit tests cover reuse of the stored DatasetUpload grant and fresh-host fixture import/rebase; they do not prove Kaggle accepts the old opaque token when creating a real new version. A fresh-host full restore/readback through the actual provider also remains UNKNOWN.

### Working tree checkpoint

- Current checkout remains /home/dev/projects/rkb-native-cause-stack-safe-wt, branch chatgpt/fix-dataset-checkpoint-oom-20261227, HEAD 648e0cc4e32b6cb20606b6a13aa144fad338c9e3.
- Latest local git_state at 13:00 UTC: tracked workspace digest 75f50816f71402514c52574375a7af8797da87689ce79b5e30a429f6fdc122a2; staged empty; same eight tracked source/test files remain modified; probes remain untracked. No commit/push/reconcile has yet occurred.
- Remote feature branch remains at 2ac0b4cda7ec176b8f0a1198118075521f3ba8a8; local branch has not advanced. Local dirty candidate still contains baseline+delta, streaming import/promote, parser fix and tests not present on remote; preserve it.
- Incident remains OPEN / NOT RESOLVED. Next work: resolve provider-backed token reuse in an isolated/controlled candidate without modifying the live v1189 Dataset until safe; then read back exact version files and restore in a fresh control context. Also safely reconcile/commit/push local candidate without reset/clean/stash. No deployment claim until actual live runtime uses the tested code.


## 52. Delta coverage index, green CI, and current production boundary — 2026-12-27 13:56–15:35 UTC

### Code delivery

- The streaming baseline+delta implementation (v1 baseline file reused as immutable DatasetUpload plus cumulative journal-delta.json, streaming baseline/delta import/readback/promote, legacy v1 compatibility, and bounded 64 KiB parser fallback) was merged through PR #983 into this incident branch.
  - Candidate commit: a3a48045fd74f664af12594d10d576aa05886969.
  - PR #983 was merged after its Python 3.12/3.13 matrix and required metadata/launch-envelope checks succeeded.
- A second production-scale regression was found and fixed: baseline-relative export queried covered_version directly over the existing 4.28 GB queue SQLite object table. SQLite selected the main (storage,key) index rather than the partial pending index and the query timed out, so the first actual read-only prepare_control(base_version=1190) probe was killed at 60 s.
- Added rkb_dataset_recovery_delta_coverage(storage,key,covered_version) to the same existing SQLite. Only keys actually published in cumulative deltas are recorded there. Import registers delta rows; promotion records them only after the exact bytes/readback are validated. Rewritten CAS rows are filtered by their current covered_version, so stale coverage entries cannot resurrect old bytes.
- Baseline-relative export is now split into:
  - pending rows from the existing partial index rkb_dataset_recovery_pending, forced explicitly with INDEXED BY;
  - previously published delta rows from the compact coverage table, using CROSS JOIN from that table and exact recovery-object PK lookup by (storage,key);
  - the v1 full export branch remains unchanged.
- Query-plan receipt job_9a8bee47c21dbb6b05dab698 shows SEARCH command USING INDEX rkb_dataset_recovery_pending, then compact delta coverage index and exact (storage,key) object lookup. No scan through the old multi-GB history is selected.
- New tests cover 10,000 saved baseline rows, delta promotion/import, and a post-publication CAS mutation. Focused four-case run job_70e24744504ffd8883613719: **4 passed in 6.37 s**.

### Production-sized read-only evidence

- Actual existing DevCoveer queue SQLite file size: **4,284,284,928 bytes**; it was opened read-only for probes.
- Read-only prepare_control(base_version=1190) after the forced-index query fix completed in **3.8 s** (job_8574587eba94a7a1dbfea92e):
  - stream rkb-kaggle-v4-rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50;
  - spool sequence=70040, accepted_sequence=70039;
  - 349 objects / 365,582 B are uncovered, but every one belongs to snapshots/..., which the existing v1 journal-control export intentionally excludes;
  - uncovered non-snapshot objects: 0;
  - actual prepared delta: **0 objects, 47 bytes**, SHA256 933d129d80942031972e22c13ce55d398c680db9d808277b644f5bd595060c54.
- Thus a repeatable checkpoint at the same PG/journal head would not need to upload a large recovery delta. This is a calculation against the current local queue, not yet a new Dataset publication.

### CI and merge of coverage-index fix

- Local full affected regression after the coverage-index change: job_1b69d15c817719c6c50df2c8, **196 passed in 85.99 s**, exit 0. Suites: recovery store, Dataset base, checkpoint lifecycle, seed, publisher, RecoveryJournal, SourceHistoryVerifier and queued checkpoint retention.
- PR #984 head cf0ff1804e77edb6e98854ebc1117fc334483f9c; GitHub Actions:
  - Python 3.12: success, completed 2026-12-27 14:18:36 UTC;
  - Python 3.13: success, completed 2026-12-27 14:18:11 UTC;
  - actual-metadata: success;
  - rkb-first-book-launch-envelope: success.
- PR #984 merged into this incident branch at **2026-12-27 15:28:44 UTC**, merge commit 7a4405462aca109b393b3fc89c5aaf6259fef4d6. The two relevant PRs are merged into the incident branch, but not yet into main.

### Reconciled v486 production receipts (read-only)

- Run 6243deb7-a0d0-4940-86cf-e15f5ef0f347, database generation rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50, writer generation v486, remains the current observed runtime owner. Kaggle kernel zigomaro/rkb-bge-m3-cpu is still KernelWorkerStatus.RUNNING; API logs continue to show SOURCE_READ frames at 15:28 UTC. Do not restart or rotate it while it is serving current work.
- Exact apply/finish/verify receipts, selected from the last 2,000 recovery-phase records:
  - 729 apply rows: 664 applied, 65 rejected_precondition; last applied sequence **70039**.
  - finish job 352b302c-896a-4c58-9e3e-30d1558bec05: final head sequence 70039, manifest SHA256 da187ad57aca0ded3130e15aaa18655668dab4a626accc165840b7e8d26ae08b.
  - verify jobs 07b27021-c40e-4904-a780-a5c2012f6728, 6fdc29bc-add4-4c8c-91e1-962b40274215, de811c62-317d-4ede-b179-cc7962e78e46: each reports VERIFIED_INITIALIZED, applied_sequence 70039, schema 49, exact same DB/writer generations.
  - native snapshot status job 13bd6f74-4551-4e09-8ad5-b12e393083d1: complete, Dataset version 1190, base_sequence 70039.
  - the prior capture_upload job 0b72f9d4-0913-42e3-82aa-2dd1bfd3d41a itself says only started; associated dataset_verify rows for v1189/v1190 remain pending. Do not infer this older full-journal capture as the new delta path.
- Current Kaggle CLI read (official DevCoveer profile zigomaro): Dataset ready, kernel RUNNING; visible files still exactly:
  - base-manifest.json 2,769 B;
  - journal-control.json **1,871,842,809 B**;
  - PG archive 8,899,655,680 B;
  - source-control.json 19,238 B;
  - no journal-delta.json.
- Existing v1190 provider reconcile proved same Dataset old upload grant reuse when the exact old file pins are re-finalized by the existing prune path. This was an unchanged-pin prune/version operation, not a new PG checkpoint with delta. It does NOT prove candidate delta publication or a fresh real control-host restore.
- No production Dataset, PG state, recovery row, kernel, service or pointer was mutated in this iteration. Incident remains **OPEN / NOT RESOLVED**.

### Delivery to main — explicit divergence to preserve

- Incident branch after PR #984: 7a4405462aca109b393b3fc89c5aaf6259fef4d6.
- Main at the read: 75c338875eedc31f844425a76420b99258a37ca5; compare is diverged (merge base ec8bb825211a0d644b8a4ee90bbbc2ce7b1ec041).
- Main has two extra commits that must not be discarded:
  - b2fad8dc0ae90043463631a7a281c2c9ddb9a73e: valuable streaming journal publication writer in kaggle_dataset_seed.py, disk-backed sorted listing index, exact streaming upload verification and associated tests;
  - 75c338875eedc31f844425a76420b99258a37ca5: AGENTS.md instruction to use the exact RKB Kaggle CLI route/project/profile.
- Do not open a broad incident-branch PR to main or overwrite main's streaming writer. Next Git work: create an isolated branch from current origin/main, transplant only the baseline+delta/checkpoint/parser/coverage changes and merge them with main's streaming uploader. Keep the incident docs on the incident branch only. Run affected suites and full CI on that mainline candidate before opening a narrow PR to main.
- Main's required Kaggle route is mcp__Codex_DevCoveer__kaggle_cli with project="regional-knowledge-base", profile zigomaro; do not use events-bot* project routing.



## 53. Narrow mainline transplant and PR #986 — 2026-12-27 15:38–15:49 UTC

### Mainline candidate

- Current main base was fetched and verified at 75c338875eedc31f844425a76420b99258a37ca5. A new isolated branch was created from that exact commit: chatgpt/pg-checkpoint-baseline-delta-main-20261227.
- The integration patch was generated as a direct tree diff between origin/main and the tested integration branch, restricted to nine source/test paths. It applied with git apply --3way --index:
  - patch bytes: 66,601;
  - CHECK_EXIT=0, APPLY_EXIT=0;
  - staged paths exactly the nine intended files;
  - unmerged paths = 0;
  - git diff --cached --check = 0.
- The transplant preserves the mainline streaming Dataset journal writer (disk-backed sorted-key index, PreparedControlFile chunk upload and exact upload size/SHA verification), plus main's AGENTS.md route instructions. No incident or restore-context documents were included in the mainline patch.
- Mainline commit pushed: b95cc9d2c6747acdf6d2c6c31ccc657d43303987; exactly nine changed source/test paths.
- Narrow PR #986 opened: https://github.com/onedayonemasterpiece/regional-knowledge-base/pull/986
  - base main at 75c338875eedc31f844425a76420b99258a37ca5;
  - head chatgpt/pg-checkpoint-baseline-delta-main-20261227 at b95cc9d2c6747acdf6d2c6c31ccc657d43303987;
  - only nine source/test files, no incident docs.
- Mainline local affected-suite regression: job_b6da6996bd6fe238f02ebb20, **196 passed in 75.80 s**, exit 0.
- GitHub Actions for PR #986 as of 2026-12-27 15:49 UTC:
  - actual-metadata: success;
  - rkb-first-book-launch-envelope: success;
  - Python 3.12 and Python 3.13 full pytest: both still in_progress.
  - Do not merge until both matrix jobs complete successfully.

### Required debugging skill verification

- Read repository AGENTS.md, the complete kaggle-warm-debugging SKILL.md and its RKB profile, lifecycle, evidence, and transfer references.
- Guarded installer job_23c5bacdb903aad830740fec returned already_installed_exact for source pin 2102f08478e532b44f2b0e0dfcba8fb11565ac63; installed path /home/dev/.codex/skills/kaggle-warm-debugging; all six package files present and byte-identical to current repository sources. The RKB profile is a newer project-local revision than the immutable skill pin; the installer observed that difference and did not overwrite the existing install.
- Future Kaggle CLI calls must use project=regional-knowledge-base, profile/user zigomaro, cwd /home/dev/projects/regional-knowledge-base.

### Latest production readback (read-only; no change)

- Exact RKB CLI route receipts at 2026-12-27 15:41 UTC identify project regional-knowledge-base, profile zigomaro, username zigomaro, cwd /home/dev/projects/regional-knowledge-base.
- Dataset zigomaro/rkb-pg-checkpoints is ready; visible files remain:
  - base-manifest.json: 2,769 B;
  - journal-control.json: 1,871,842,809 B;
  - PG archive: 8,899,655,680 B;
  - source-control.json: 19,238 B;
  - no journal-delta.json.
- Kernel zigomaro/rkb-bge-m3-cpu remains KernelWorkerStatus.RUNNING.
- API journal at 15:43:23–15:43:27 UTC continues to send SOURCE_READ for run 6243deb7-a0d0-4940-86cf-e15f5ef0f347, runtime incarnation CE6CNN9KPdgY6XbJksa-oW-pe5mofAab, connection_generation=1. The same slice contains CANCEL_QUERY for individual requests; that is not execution terminal/Stop proof.
- Read-only phase summary job_b00a74c7c620fe8b4db8e808 (max phase created 2026-12-27 15:45:16 UTC) shows latest apply sequence remains 70039, spool sequence 70040 / accepted_sequence 70039. Latest capture_upload receipt remains started; the two dataset_verify receipts remain pending; snapshot_status complete for v1190 still refers to the previous full-journal pin set. The run is actively generating source_history receipts, so do not rotate/stop it or overlap another capture.
- No production Dataset publication, PG write, queue/recovery mutation, pointer CAS, kernel/service restart or cleanup was performed.

### Open production acceptance

The source/test implementation is now available in the mainline PR, but production is still **OPEN / NOT RESOLVED**. The next safe operational boundary is a real checkpoint with journal-delta.json, exact Kaggle version/readback reconciliation, a fresh control-host baseline+delta restore, and only then pointer promotion. Until the live runtime owner drains or an explicitly verified handoff exists, do not trigger this sequence on top of it.



## 54. Mainline merge complete; production still on v486 — 2026-12-27 15:58 UTC

- PR #986 merged to main at 2026-12-27 15:58:29 UTC. Merge commit: 4028e800efa54b36790b2199f4767a9d9160b6b9. Head commit: b95cc9d2c6747acdf6d2c6c31ccc657d43303987.
- Required CI on PR #986 all succeeded:
  - Python 3.12: 161200381997, success, completed 15:56:27 UTC;
  - Python 3.13: 161200381577, success, completed 15:52:42 UTC;
  - actual-metadata: 161200381482, success;
  - rkb-first-book-launch-envelope workflow 52131866381, success;
  - main CI workflow 52131866412, success.
- Merge method was standard merge; no deployment or runtime update is implied by main merge.
- Live production remains unchanged: Kaggle Dataset zigomaro/rkb-pg-checkpoints ready, still has 1,871,842,809-byte full journal-control.json, no journal-delta.json; kernel zigomaro/rkb-bge-m3-cpu remains RUNNING. Current v486 run continues serving SOURCE_READ traffic at connection_generation 1. No service restart, kernel push, new capture, PG mutation or pointer promotion was performed.
- Next: use the existing guarded DevCoveer rollout path to deploy changed Dev-side code without interrupting v486 if the selected boundary is stateless and has exact hash/readback. Notebook mounted-file verifier changes require a versioned notebook delivery/readback; keep it separate from Dev API code. First identify the actual live code/bundle hashes and current run owner; do not hot-swap stateful restore/promotion semantics under the active v486. Obtain a safe owner handoff/drain before a fresh checkpoint capture. Then publish a real Dataset version with delta, verify exact files via Kaggle provider and restore from a clean control host; only then pointer promote. Incident remains **OPEN / NOT RESOLVED**.



## 55. Rotation deferred: fixed drop-in pins diverge from the effective systemd configuration — 2026-12-27 16:15–16:34 UTC

### Mainline and provider state

- Mainline remains at merge commit `4028e800efa54b36790b2199f4767a9d9160b6b9`; the candidate release was successfully materialized at `/home/dev/.local/share/regional-knowledge-base/releases/4028e800efa54b36790b2199f4767a9d9160b6b9/source`.
- After the guarded idle-drain of v486, controller logs positively recorded provider phase `COMPLETE` at 16:16:03 UTC for run `6243deb7-a0d0-4940-86cf-e15f5ef0f347`. At 16:16:14 UTC the existing pre-launch helper logged `main_rotation state=deferred error_type=RuntimeError`.
- Controller then dispatched run `98ee150b-0b45-47c4-b649-d1bc2161a907`, provider version 487. Its provider phase remained `QUEUED` in the observed log window; official Kaggle CLI at 16:33:06 UTC also returned `KernelWorkerStatus.QUEUED`. Controller emitted repeated `bge_provider_session_unknown` while polling QUEUED. No evidence that v487 had entered RUNNING was observed.
- API service was active with MainPID 1068818, NRestarts=2, start timestamp 16:17:12 UTC, effective WorkingDirectory / release `b2fad8dc0ae90043463631a7a281c2c9ddb9a73e`. Controller was active with MainPID 1391, NRestarts=0, release `9f879963396b2f069ecbda1695d3c42351283f26`.

### Exact preflight failure

- Read the deployed `deploy_story_registry.py` from controller release `9f879963396b2f069ecbda1695d3c42351283f26`, function `refresh_main_for_rotation()`, lines 440–492.
- With `XDG_RUNTIME_DIR=/run/user/1001`, both ancestry checks passed:
  - API release `b2fad8dc0ae90043463631a7a281c2c9ddb9a73e` is an ancestor of target `4028e800efa54b36790b2199f4767a9d9160b6b9`;
  - controller release `9f879963396b2f069ecbda1695d3c42351283f26` is also an ancestor.
- Target release materialization succeeded. The `kaggle_source_materializer` fingerprint matched exactly between API and candidate: `a7e16d59ec4503047669ab68a0c9d68cc08803ef73fa0b00a60214febe9e2792`. Compiler checkpoint preflight passed. Both service processes were resolved through systemd; the three selected files were readable; `release_environment()` returned successfully.
- The actual guard at deployed helper lines 469–470 checks that the new release path appears after replacing the currently running release path inside two fixed drop-in files. A read-only reproduction computed:
  - helper-selected API file `/home/dev/.config/systemd/user/regional-knowledge-base.service.d/zzzzzzzzzzzzzzz-kaggle-source-acceptance.conf` currently pins release `311880b895cd586e117403e8adf70736e8640156`, not the live API release `b2fad8dc0ae90043463631a7a281c2c9ddb9a73e`; therefore replacement is a no-op (`api_replaced=false`);
  - helper-selected controller file `/home/dev/.config/systemd/user/regional-knowledge-bge-controller.service.d/90-kaggle-bootstrap.conf` currently pins release `44296f964692fa313c140c26133e74828a702061`, not the live controller release `9f879963396b2f069ecbda1695d3c42351283f26`; therefore replacement is a no-op (`controller_replaced=false`).
- The helper then raises its explicit `RuntimeError("installed release pins do not match running services")` and logs only the exception type as `main_rotation state=deferred`. This is the reproduced cause of the 16:16 deferred rotation, not a Git ancestry failure or a materializer fingerprint mismatch.

### Why editing those two files is not a safe repair

- `systemctl --user show ... -p DropInPaths` and a read-only enumeration of both drop-in directories show a long stack of later overrides. The effective API path is supplied by `zzzzzzzzzzzzzzzzzzzzz-runtime959-allocated-first.conf`, whose WorkingDirectory is the live `b2fad8...` release and whose EnvironmentFile is under `releases/62d9700.../runtime959-regional-knowledge-base.service.env`.
- The effective controller path is supplied by its `zzzzzzzzzzzzzzzzzzzzz-runtime959-allocated-first.conf`, whose WorkingDirectory is the live `9f879...` release and whose EnvironmentFile is the corresponding `runtime959-regional-knowledge-bge-controller.service.env`.
- The helper's fixed API drop-in also selects a different `source-release-311880...` environment file. Updating only its two fixed drop-in paths would neither update the effective runtime959 overrides nor necessarily update the environment files actually loaded by systemd. Do NOT rewrite the stale files or run a deploy/restart until the intended owner/configuration boundary is resolved.
- Controller PID 1391's initial `/proc/1391/environ` did not expose `XDG_RUNTIME_DIR` or `DBUS_SESSION_BUS_ADDRESS`. A standalone Direct Ops subprocess without XDG failed `systemctl --user show`; setting `XDG_RUNTIME_DIR=/run/user/1001` made it work. The exact rotation-helper reproduction with XDG set still failed later at the stale pin guard. Treat the environment issue as a separate robustness concern, not the demonstrated cause of the RuntimeError.

### Separate live observation and side-effect boundary

- API logs at 16:31–16:33 UTC repeatedly report `target_source_routing state=closed reason=SnapshotError code=restore_current_attachment_unavailable` while the importer checks existing ingestion activity. This is a separate observed API/import-routing blocker; root cause and relation to this checkpoint incident remain UNKNOWN.
- Diagnostic jobs: `job_f0240b5512fc965c302bd759` read the controller process environment; `job_307b0a8c8d93516f76c98cc2` proved systemctl succeeds with XDG; `job_57a93f35506324511dcd3fef` traced exact rotation-helper stages; `job_2c42b18f91fa780c136d521a` compared helper-selected and live release pins; `job_6bb1abfc73fec26079a4f714` enumerated effective systemd DropInPaths.
- No systemd drop-in, EnvironmentFile, service, Kaggle kernel, Dataset version, PostgreSQL state, recovery row or checkpoint pointer was changed by these diagnostics. Project `origin/main` tracking was fetched and the immutable candidate release directory was materialized; runtime diagnostic scripts were written only under untracked `.devcoveer/runtime-tmp/`.
- Last exact Dataset file listing remains the 15:58 read documented in §54; do not assume a fresh 16:34 Dataset listing or a v487 run until separately read back.

### Next safe action

1. Resolve the real owner/management contract for the effective `runtime959-allocated-first.conf` files and EnvironmentFile pair. Determine whether the correct rollout path is an existing managed deploy action or a narrowly guarded extension of `refresh_main_for_rotation()` that reads the effective `DropInPaths` and updates the actual owner-controlled files.
2. Do not repair by editing the currently ineffective fixed drop-ins, do not add another arbitrary override layer, and do not manually restart either service.
3. Keep v487 as QUEUED/UNKNOWN until a new provider phase receipt; do not drain or cancel it merely because it is queued. Preserve importer/API availability while diagnosing the independent `restore_current_attachment_unavailable` warnings.
4. Only after a safe rollout route is proven, deploy the mainline baseline+delta code and separately verify notebook source delivery, then require a new real Dataset delta publication, exact Kaggle readback, fresh-control-host restore and pointer promotion.
5. Incident remains **OPEN / NOT RESOLVED**.


## 56. Guarded fix for effective runtime959 rotation paths — 2026-12-27 16:55–17:00 UTC

### New production observation: v487 is now active

- Official Kaggle CLI route (`profile=zigomaro`, project `regional-knowledge-base`) returned `zigomaro/rkb-bge-m3-cpu` status RUNNING at 16:58:42 UTC. This supersedes the earlier QUEUED observation in §55; it does not mean the save/checkpoint is complete.
- Controller remains PID 1391, release `9f879963396b2f069ecbda1695d3c42351283f26`, NRestarts=0; API remains PID 1068818, release `b2fad8dc0ae90043463631a7a281c2c9ddb9a73e`, NRestarts=2. No service restart/deploy was performed.
- API logs show active BGE traffic for run `98ee150b-0b45-47c4-b649-d1bc2161a907`, provider version 487, runtime incarnation `_AKtPwvmnubAn4SQ3kxC4uYdTg2qvY3b`. Read adapter terminal events are `status=ok`; recovery phase receipt `job_id=2dc2aa60-e2ce-4763-a28e-1407151981f3` reached `phase=original_caption status=accepted`; controller-channel SOURCE_READ/RESULT_ACK frames were emitted.
- This is active work. Do not restart API/controller or drain/cancel v487 while it is doing work. Reconfirm exact provider phase and queue pending/claimed state before selecting a safe idle-drain boundary.

### PR #987: code fix in progress, not deployed

- Branch: `chatgpt/rkb-runtime959-rotation-fix-20261227`, base main `4028e800efa54b36790b2199f4767a9d9160b6b9`, current head at last read `4b07d094f8963daef598cde3d90556186a2f6d21`.
- PR: https://github.com/onedayonemasterpiece/regional-knowledge-base/pull/987; open, mergeable, 2 files, last metadata read +156/−52. Current required CI run `52141515251` was still running dependency installation at last observation; no test result is asserted. Earlier per-commit runs `52141058643`, `52141208840`, `52141499031` were also in progress; they are not the current branch head.
- `deploy_story_registry.py` now extends the existing `configuration_plan()` / `configure()` / rollback path with opt-in `with_bge_controller`. It selects the BGE controller's effective release-backed WorkingDirectory pin and last EnvironmentFile, fails closed if either is absent, preserves the runtime959 BGE options, and updates the controller's absolute `ExecStart` script path in both the base bootstrap and effective runtime pin.
- `refresh_main_for_rotation()` no longer hard-codes obsolete API acceptance/controller bootstrap paths. It uses the same effective-pin plan, sets `XDG_RUNTIME_DIR` and the matching user D-Bus address as the normal `run()` path, then checks the effective API and BGE WorkingDirectory and BGE ExecStart before self-exec. Any failed write/readback rolls back using the existing CAS helper.
- The normal deploy function also has an opt-in BGE controller selector so first deployment can restart and verify API and controller as one release; it now verifies the effective BGE ExecStart before any service restart. API-only, indexer, and graph-worker defaults remain unchanged.
- Tests now model the superseded API acceptance pin plus active runtime959 pins/envfiles, controller base and active ExecStart; assert preservation of BGE config, stale-pin nonmutation, partial-write rollback, preflight fail-closed without EnvironmentFile, and single-release API+BGE deployment. The test fixture explicitly redirects the BGE override constant into its temp tree.
- No production configuration or service was changed by PR work. The root repository worktree remains untouched; code changes are GitHub branch commits only.

### Deployment gate

1. Let v487 finish its productive work; confirm provider terminal/idle and queue pending=0, claimed=0 before guarded drain.
2. After CI green and PR #987 merge, fetch the exact main commit into the root Git object database without checkout/reset/clean. The root working tree was already stale and dirty; preserve it.
3. Run the new merged release helper in dry-run mode with `with_bge_controller=True`. Read the full exact eight-file plan, effective systemd paths, each current SHA, planned SHA, modes, and verify SQLite online-backup free-space precondition. Do not proceed if a current pin or envfile differs from the planned snapshot.
4. Only when v487 is terminal and queue idle, use the existing `run(..., apply=True, with_bge_controller=True)` transaction: consistent local SQLite online backup, exact config CAS, systemd daemon-reload, both service restarts, health, both PIDs/cwds/release env verification and controller ExecStart verification. Preserve rollback behavior.
5. After deploy, separately re-check provider/kernel and run the real checkpoint save with immutable v1 baseline plus cumulative `journal-delta.json`; exact Kaggle listing/readback/hash and fresh-host restore remain mandatory before pointer promotion.
6. Keep the separate API `restore_current_attachment_unavailable` observation from §55 open until a fresh log/route readback explains whether it persists. Do not conflate it with rotation.
7. Incident remains **OPEN / NOT RESOLVED** until PG delta Dataset/readback/fresh-host restore/pointer proof completes.


## 57. CI head and idle-but-running v487 checkpoint — 2026-12-27 17:00–17:05 UTC

- PR #987 latest head is now `4e01932d9b9a816320155ea27eb70b8968053032`, base `4028e800efa54b36790b2199f4767a9d9160b6b9`, open and mergeable. Scope remains 2 files; GitHub reports +158/−54.
- The latest Actions run associated with this exact head is `52141822156` (run 3540). Both Python 3.12 and 3.13 jobs are still in `pytest` at last observation; no pass/failure result yet. Older runs correspond to prior commits and do not satisfy current-head CI.
- A further test isolation correction placed the synthetic API and BGE release directories beneath the test's patched `RUNTIME` path. This makes the exact release-root guard exercise the production contract without ever writing outside the test temp tree. Last commit for this fix: `4e01932d9b9a816320155ea27eb70b8968053032`.
- Fresh Kaggle CLI read at 17:04 UTC: provider kernel `RUNNING`. The current local BGE queue summary (read-only SQLite, job `job_5fd2acc2518f797acb489de4`) shows current run `98ee150b-0b45-47c4-b649-d1bc2161a907`, provider version 487, runtime incarnation `_AKtPwvmnubAn4SQ3kxC4uYdTg2qvY3b`, run `status=ready`, `launch_state=dispatched`, `successor=null`; 136 jobs state `done`, and no other states or unfinished kind/state rows in this query. Spool meta `sequence=70040`, `accepted_sequence=70039`. Interpret only as current queue snapshot; do not infer provider terminal.
- Service status remains controller PID 1391 at release `9f879963396b2f069ecbda1695d3c42351283f26`, NRestarts=0; API PID 1068818 at release `b2fad8dc0ae90043463631a7a281c2c9ddb9a73e`, NRestarts=2. Neither has restarted.
- No production configuration, systemd drop-in, service, Kaggle Dataset, PG pointer, or recovery rows were changed during PR/CI work.

### Next

1. Poll Actions run `52141822156` for both Python versions on exact head `4e01932d...`; require both success.
2. Keep v487 RUNNING/ready until the deploy code is merged and full production dry-run is validated. It is idle in the local queue snapshot but not terminal; do not stop merely from the word `ready`.
3. After merge, fetch main object refs without changing dirty root worktree; materialize candidate; run exact merged helper `run(sha, False, with_bge_controller=True)`, inspect all eight planned config files and disk/backup preconditions. Only once a guarded safe boundary is confirmed use existing transaction to restart API+BGE and verify.
4. Then run the real immutable-v1-plus-cumulative-delta PG publication/readback and fresh-host restore; no pointer promotion before proof. Incident remains OPEN.


## 58. Old-head CI failure diagnosed; current head has local regression pass — 2026-12-27 17:12–17:14 UTC

- Exact old-head workflow `52141822156` ran Python 3.12 and finished with `1 failed, 4616 passed, 42 skipped`; Python 3.13 matrix job was cancelled by fail-fast. The only test failure was `tests/test_deploy_story_registry.py::ReleaseConfigurationTests::test_rotation_updates_effective_api_and_bge_pins_before_exec_without_stopping_runtime`.
- Exact assertion at old head `4e01932d...` compared unquoted `PYTHONPATH=<path>`, while the existing `release_environment()` deliberately writes canonical `PYTHONPATH="<path>"` and `RKB_RELEASE_SHA="<sha>"`. The implementation produced the correct environment file; only the new test expected the wrong serialization. No product behavior change was required.
- Fixed both assertions to require the canonical quoted values. Current PR head became `34e331c1788cb5956364f1ae10b09c585b1ce256`; source file remains unchanged, only test assertions changed in this commit.
- Re-materialized exact current PR head into untracked `.devcoveer/runtime-tmp/rotation-pr987-localtest/` and ran its isolated deploy tests using project `.venv`: **15 passed in 2.83 seconds**, exit code 0. Source blob `727005d0b2fa0504aad366a12c93e5eb62fd9af7`; test blob `0368d559c064f8709da5deb6284791207d263480`.
- Current-head CI run `52143194817` (run 3541) is in progress on exact SHA `34e331c...`; both Python 3.12 and 3.13 jobs are inside pytest, no failure at last read. Do not equate old failure with current head; require both fresh jobs to succeed.
- Production state remains unchanged: kernel v487 RUNNING, queue snapshot from §57 ready/136 done/no unfinished rows, services are old API PID 1068818 and controller PID 1391. No drain or deployment performed.

### Next

1. Poll run `52143194817` both jobs; capture exact success/failure conclusion.
2. On current head green, merge PR #987; then fetch merged main objects, dry-run exact effective eight-file plan, validate local SQLite online-backup/free-space, and deploy at safe v487 terminal boundary only.
3. Continue to require actual `journal-delta.json` Dataset readback and fresh-host restore before pointer promotion. Incident remains OPEN.


## 59. Live effective-pin planner rehearsal and backup headroom — 2026-12-27 17:17–17:22 UTC

### Exact live configuration plan — read-only

- Imported the exact current PR #987 planner from the temporary isolated copy of head `34e331c1788cb5956364f1ae10b09c585b1ce256`; invoked `configuration_plan(source, sha, with_bge_controller=True)` directly against real host systemd directories and EnvironmentFiles.
- For shape rehearsal only, target/source was the already materialized `4028e800efa54b36790b2199f4767a9d9160b6b9` main release. This is NOT the final deploy target: #987 has not yet merged, and the final post-merge SHA will be different. The result establishes the planner selects the right files, not that any changes were applied.
- Planner returned exactly 8 files, all changed, with old/new byte counts identical and modes preserved:
  1. `/home/dev/.local/state/regional-knowledge-base/story-registry-release.env` — 180 B, mode 0600; old SHA `8893257dfeb3a1290885e11cd0a2fe7cca16b43502ed8a36d36bea5793075620`; planned SHA `291c5fb400598aed8f8689910873e57f53e9b2bbeee5d85e2aa2b85ea05d3ee8`.
  2. API `90-story-registry.conf` — 313 B, 0644; old `d98eee3e6700ccd4b619c9f3882563cd088841f38d6c6d97903d4c2544bf7dbd`; planned `1d8427289dfd3f81beb6039f61f101820affa6bf0db0c08f3f00bf8ffcae10ae`.
  3. API `zzzzzzzzzzzzzz-local-archive-20261018.conf` — 262 B, 0644; old `10cbac822f5636334a54bc5c2b7ff7e073869370d80b114676a919454131af70`; planned `0840a14ee098f65efd5a5b6bc8e8a2e4abde421fa5305a5dc6f0551bda5a7cff`.
  4. Effective API `zzzzzzzzzzzzzzzzzzzzz-runtime959-allocated-first.conf` — 291 B, 0600; old `035ca8db967bac95398777268d2b8242b767c064c6c4cede1d705f6dcb122054`; planned `e7b61f1038a22943d516487fb7adc834da23aa627e0b6302f5cc177ceeb0c74f`.
  5. API runtime959 EnvironmentFile `runtime959-regional-knowledge-base.service.env` — 387 B, 0600; old `6335c7b15974b3e2785c580a40db6213c4afd5c1318c6dc5e3f6c01ea3624075`; planned `23604bc507497d25e876fb11c4753c79b289fa35a338ddafaa46b15d45b0df4e`.
  6. BGE base `90-kaggle-bootstrap.conf` — 1,070 B, 0600; old `ecc586d8faad61f1894cff8b4451da284ff980d42f6c71000c53c45f0a719dcd`; planned `31da82a9a8a44527e6129014e59c2bcd821be44b89c7449400874200ba807df1`.
  7. Effective BGE `zzzzzzzzzzzzzzzzzzzzz-runtime959-allocated-first.conf` — 487 B, 0600; old `c4d9a2a306d26ac45da880d460b8d77dd154dce2bb72cb35201f64eeb99de819`; planned `369576463de089d54fc93610b88853cfe0afe791d466a2f10cf7641d22130f66`.
  8. BGE runtime959 EnvironmentFile `runtime959-regional-knowledge-bge-controller.service.env` — 180 B, 0600; old `52a630cfbc1a006d6c5caef64c77fc5071cfe32e916cebc02ae8a8a16707e2ca`; planned `291c5fb400598aed8f8689910873e57f53e9b2bbeee5d85e2aa2b85ea05d3ee8`.
- Stale API `kaggle-source-acceptance.conf` and stale non-effective controller assumptions are not in the plan. Existing base BGE transport/queue directives are retained; controller ExecStart is retargeted.
- Job `job_dfb99c9c8153055c67c2a697` returned success in 1.30s. It only invoked the config planner; no systemd reload, atomic write, backup, restart, or Kaggle call occurred.

### Backup preflight and host capacity

- Existing deploy `offline_backup()` reads `RKB_SQLITE_CORPUS_PATH` from current service env and requires free disk >= current corpus SQLite file size + 128 MiB. Read-only preflight `job_103466be8ecb4a162977c0ca`:
  - authoritative local corpus DB `/home/dev/.local/state/regional-knowledge-base/corpus.sqlite3`: 114,794,496 B;
  - state volume free: 18,428,628,992 B;
  - exact required free: 249,012,224 B;
  - spare headroom above requirement: 18,179,616,768 B; preflight PASS.
- No backup was created. Note the backup is of the 115 MB corpus DB, not the 4.28 GB BGE queue SQLite.
- Host at 17:17:19 UTC: MemAvailable 1,491,890,176 B, SwapFree 1,751,916,544 B, load 9.18/7.65/7.13. Avoid heavy local full-suite runs or large parallel tasks while production is loaded.

### CI and provider

- PR #987 exact head `34e331c1788cb5956364f1ae10b09c585b1ce256`; latest workflow `52143194817`, both Python 3.12/3.13 still running pytest at 17:17 UTC. Earlier head `4e01932d...` failed only the now-fixed quoted-env assertion.
- Local targeted tests for current exact head: 15/15 pass in 2.83 s with project `.venv`.
- Kaggle v487 still RUNNING; local queue read remains 136 done/no unfinished categories, status ready/launch_state dispatched. No provider terminal receipt and no drain/deploy performed. Services remain API PID 1068818 / release b2fad... and controller PID 1391 / release 9f879....

### Next

1. Poll exact-head CI `52143194817` until both Python versions conclude success.
2. Merge #987 only after both exact-head jobs pass.
3. Fetch merged main object without touching dirty tracked root worktree; materialize final commit, then repeat full planner against its exact immutable release path/SHA (all eight current old-file SHAs must still match; atomic CAS fails closed otherwise).
4. Confirm v487 terminal and guarded idle drain before `apply=True`; then use the existing backup/CAS/daemon-reload/two-service restart/health/PID+ExecStart validation and rollback path.
5. Produce actual Dataset `journal-delta.json`, exact provider readback/hash, fresh-host restore and pointer promotion proof. Incident remains OPEN.


## 60. Effective-pin rotation fix merged to main — 2026-12-27 17:26 UTC

- PR #987 merged successfully with expected-head guard. PR head was confirmed exactly `34e331c1788cb5956364f1ae10b09c585b1ce256`, open and mergeable, and both jobs of workflow `52143194817` were completed success immediately before merge.
- Merge commit: `f9376803ded112e9537c9c6dc399b53a2255d2d4`. Mainline now contains the existing effective-pin BGE/API rotation repair.
- CI evidence on exact PR head:
  - Python 3.12 job `161236695934`: success; pytest summary `4617 passed, 42 skipped, 5 warnings in 527.90s`.
  - Python 3.13 job `161236696259`: success.
  - Targeted local deploy regression suite from exact PR contents: 15/15 passed in 2.83 seconds.
- Change is limited to `scripts/production/deploy_story_registry.py` and `tests/test_deploy_story_registry.py`. It reuses existing config planner, backup, CAS, rollback, health and systemd deploy operations; no new service/queue/database/override.
- Production services were not changed at merge time. Last known API PID 1068818 remains release `b2fad8dc...`; controller PID 1391 remains release `9f879963...`. v487 kernel was RUNNING at 17:24 UTC with read traffic and an accepted `source_history` result.
- **Critical next step:** fetch merge commit objects into root repository without touching dirty tracked files, materialize immutable release `f937680...`, inspect its release marker/code SHA, and invoke its `run(merge_sha, False, with_bge_controller=True)` preflight. Compare all eight planned old-file SHA/modes and disk/backup preconditions. This is read-only except fetching Git objects and materializing the immutable release directory.
- Do NOT apply/restart until v487 has positive provider terminal proof and the existing guarded idle-drain gate accepts it. The recent 309-done/zero-unfinished queue snapshot is not terminal proof; API continued dispatching SOURCE_READ and accepted recovery history.
- Once deployment safely applies, re-verify both service PIDs/release SHA/effective WorkingDirectory/BGE ExecStart/health. Then verify notebook source delivery separately and publish/read back the real cumulative `journal-delta.json` on the existing Kaggle Dataset. A fresh-host restore with matching db/writer generation, applied sequence, prefix SHA and journal head must pass before pointer CAS/promotion.
- Incident remains **OPEN / NOT RESOLVED**.


## 61. Merged release dry-run passed; provider v487 remains productive; Dataset still full-journal only — 2026-12-27 17:31–17:33 UTC

### Mainline materialization and preflight

- After PR #987 merge, performed Git fetch of `origin main` object/ref only. `origin/main` exactly equals merge `f9376803ded112e9537c9c6dc399b53a2255d2d4`. Root working checkout HEAD remained `2fe836d741b45c821fbc4ebca245c6e269e0855f`; tracked dirty status remains 3 entries, status SHA256 `f68785cafa11275cbb0d6e879dbfd174ffa19e5b1f206f1285c7271364129f8a`. No tracked file changed and no checkout/reset/clean/pull occurred.
- Exact immutable release materialized at `/home/dev/.local/share/regional-knowledge-base/releases/f9376803ded112e9537c9c6dc399b53a2255d2d4/source`, marker matches full merge SHA. Deploy helper SHA256 `63ac97ffd19402ebbc2b59d12518519f18c9e6f78dcab1fb290b5ac289cce7df`.
- Ran exact merged release `run("f9376803ded112e9537c9c6dc399b53a2255d2d4", False, with_bge_controller=True)`: exit 0, `preflight=passed`, `sqlite_runtime=3.46.1`, intended restart units were only API and BGE controller. Import checks and compiler checkpoint preflight passed. `apply=False`: no backup, no config writes, no daemon-reload, no service restart.
- Final merge SHA planner re-evaluated all 8 active files, all changed, old SHA values still match §59 and file modes/sizes unchanged. Planned SHA (new merge release values):
  1. `story-registry-release.env` old 180B SHA `8893257d...`, new SHA `f28df811decc30dab47b23917c702ad760f282ded50deeaf8d88b42141444ba7`, mode 0600.
  2. API `90-story-registry.conf` old 313B SHA `d98eee3e...`, new `b0000aed582b8163f9309036c3f2e45047808c2da8a58c5c9f2fefe14c994986`, mode 0644.
  3. API `zzzzzzzzzzzzzz-local-archive-20261018.conf` old 262B SHA `10cbac82...`, new `9999a78636f98ae25af6f7ca04fde2148ba5373197999a9fe2fb063b390e0acf`, mode 0644.
  4. Effective API runtime959 pin old 291B SHA `035ca8db...`, new `e640e28fdc0b6197e4f0151746e8f36a264bc6ae2dee4ff14255471caf4a093d`, mode 0600.
  5. API runtime959 env old 387B SHA `6335c7b1...`, new `4ce536c0499d72f0cb2aa4c7fbc0eb41ae59ac3cad512cccfcf320082ff93623`, mode 0600.
  6. BGE bootstrap old 1070B SHA `ecc586d8...`, new `5fa67f5e03c75e713def6e851a55d326ba6f561d29b8d43123b23e2620e36b9e`, mode 0600.
  7. Effective BGE runtime959 pin old 487B SHA `c4d9a2a3...`, new `75f0f985288adb663d03b685135c0c92f15953ef41d881b16011327afccea25c`, mode 0600.
  8. BGE runtime959 env old 180B SHA `52a630cf...`, new same canonical environment SHA `f28df811decc30dab47b23917c702ad760f282ded50deeaf8d88b42141444ba7`, mode 0600.
- Exact job `job_98b9ec8a8618817099072510` succeeded in 22.05s. Final plan count=8 / changed_count=8; all old file hashes match the rehearsal snapshot, so no drift between rehearsal and merged-release preflight.

### Live v487 and Dataset state

- Official Kaggle CLI read at 17:32 UTC: `zigomaro/rkb-bge-m3-cpu` remains `KernelWorkerStatus.RUNNING`.
- Current v487 run `98ee150b-0b45-47c4-b649-d1bc2161a907`, incarnation `_AKtPwvmnubAn4SQ3kxC4uYdTg2qvY3b`. At 17:31:46 UTC local read-only queue summary: 338 done; no pending/claimed/other states; successor null; run ready/dispatched; sequence 70040, accepted_sequence 70039.
- API PID 1068818 still serves v487 traffic; controller PID 1391 unchanged. API logs at 17:31:29–17:31:34 UTC show continued SOURCE_READ/RESULT_ACK transport; emitted count reached 8396, dropped=32, failed=0; new adapter terminal reads were `status=ok`; recovery processing continues. Queue-empty instant therefore is not provider terminal.
- Official Kaggle Dataset read at 17:33 UTC:
  - `base-manifest.json` 2,769 B
  - `journal-control.json` 1,871,842,809 B
  - `pg-d12b17167dba8abe1c9c65a2de2ec7e4a74f55149c7b6edda1257455db39754e.blob` 8,899,655,680 B
  - `source-control.json` 19,238 B
  - still no `journal-delta.json`.
- No checkpoint publication/new Dataset version, no services/drop-ins writes, no backup file, no PG state/pointer update during this phase.

### Next safe gate

1. Preserve v487 while it continues read/recovery work; recheck official provider status and controller terminal receipt. Do not equate queue count states=done or run status ready with provider terminal.
2. When v487 has positive provider COMPLETE/terminal and guarded idle-drain accepts exact run/version with no pending/claimed work, perform coordinated apply with merged helper `run(merge_sha, True, with_bge_controller=True)`.
3. Capture/verify SQLite online backup receipt; apply exact eight-file CAS, systemd daemon-reload, restart both services, prove health/PIDs/effective release paths/controller ExecStart. Rollback automatically on any failure.
4. Only after service deployment verify notebook source revision; trigger actual PG baseline+delta publication, exact Kaggle readback/hash, fresh-host restore and pointer promotion.
5. Incident remains **OPEN / NOT RESOLVED**.


## 62. Production baseline/delta release deployed; current PG ledger clean; no redundant save required — 2026-12-27 19:50–20:05 UTC

### Guarded production deployment

- Applied exact immutable main release `f9376803ded112e9537c9c6dc399b53a2255d2d4` using the existing `deploy_story_registry.py` `run(sha, True, with_bge_controller=True)` path. Durable Direct Ops job: `job_6d87d340188e105d57576799`; exit code 0.
- Exact pre-apply `apply=False` plan had passed against the eight effective API/BGE systemd/EnvironmentFile pins; backup preflight passed. No dirty root checkout reset/clean/pull and no worktree was created.
- Backup created: `pre-story-20261227T195031Z-1435741.sqlite3`, 114,794,496 bytes; SQLite `integrity_check=ok`, `foreign_keys=ok`. Disk preflight: 18,290,106,368 bytes free against 249,012,224 bytes required.
- Post-deploy direct `systemctl --user show` + `/proc/<pid>/cwd` + release marker and process-environment audit:
  - API PID 1436890, working directory and `.rkb-release-sha` exactly `f9376803ded112e9537c9c6dc399b53a2255d2d4`.
  - BGE controller PID 1436897, same exact release SHA.
  - `RKB_RELEASE_SHA` in both process environments matches; `public_health=ok`.
- Controller attachment survived API/BGE restart: same existing run `40de845b-5c7b-47cb-9e3c-6139ef68d6f4`, provider version 488, same runtime incarnation, `connection_generation=2`, `channel_active=1`, `attachment_conflict=0`. Kaggle CLI remained RUNNING; post-restart WELCOME, RESOURCE_PROBE, READY_ACK and SOURCE_READ were observed. No duplicate provider run was created.
- Note: the older scratch `pg_checkpoint_live_release_audit_20261227.py` is hard-coded to the prior b2/9f release paths and is stale after deployment. Use `pg_checkpoint_postdeploy_audit_v2_20261227.py` for direct systemd/proc verification.

### Deployed code and production delta preparation

- Exact release code audit confirms:
  - `dataset_recovery_store.py`: cumulative delta-coverage side table and forced pending partial index are present.
  - `kaggle_dataset_checkpoint.py` and `kaggle_dataset_base.py`: journal delta and baseline-version fields are present.
  - `kaggle_dataset_seed.py`: control file uses disk-backed chunk iteration (1 MiB chunks); `_put_control` rechecks byte count and SHA while streaming.
- Ran `tmp_prepare_v1190_delta_from_deployed_release.py` in the existing safe worktree, explicitly importing `DatasetRecoveryStore` from the deployed f937 release and opening the production BGE SQLite in read-only mode. Direct Ops operation `op_b9690db29691635fe0027e0f`, exit 0, 1.985 s:
  - baseline Dataset version 1190;
  - spool sequence 70040, accepted_sequence 70039;
  - 351 uncovered recovery objects / 367,678 B, all under `snapshots/`;
  - uncovered non-snapshot objects: 0;
  - prepared cumulative delta: 0 objects, 47 B, SHA256 `933d129d80942031972e22c13ce55d398c680db9d808277b644f5bd595060c54`;
  - read-only; no publication or pointer mutation.
- Independent read-only dirty-tail probe `tmp_checkpoint_dirty_tail_probe.py`, Direct Ops operation `op_d1106075190d746c00aa0922`:
  - uncovered outcomes=0; uncovered control=0; uncovered snapshots=351;
  - accepted operations through base 70039: 65,410 APPLIED + 4,629 REJECTED_PRECONDITION, all `outcome_state=DURABLE`;
  - unsettled accepted/applied operations at or below base sequence: 0;
  - after base sequence 70039: one sequence row, 70040, but `seal_state=NOT_SENT` and `apply_state=NOT_SENT`;
  - current writer control is active on run 40de845b..., database generation `rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50`.
- Latest verified Dataset seed is v1190 (`dataset-prune`) over the same base as v1189 (`dataset-checkpoint`), base_sequence 70039. v1190 still contains the legacy 1,871,842,809-byte `journal-control.json` and the 8,899,655,680-byte PG blob; no `journal-delta.json` has yet been published.

### Why there is no newer Dataset version yet

- The deployed `DatasetCheckpointManager._refresh()` deliberately returns without capturing when the provider proof's applied sequence equals the latest verified base sequence and there are no pending outcomes/control. This is the current state: accepted sequence is still 70039, all accepted outcomes are durable, and there is no post-base accepted mutation.
- This is not a stuck or failed upload: v1189 is the last actual PG checkpoint and v1190 is a verified prune of that checkpoint. The last PG data state remains covered; creating a fresh 8.9-GB PG archive with no new database data would be a redundant snapshot. The 47-byte empty delta is a read-only preparation result, not a published file.
- Do not force a no-op checkpoint or drain v488 merely to increment the Dataset version. Keep v488 available for read traffic. On the next real accepted PG write, the deployed checkpoint path should publish a new version referencing baseline 1190 and a cumulative `journal-delta.json`, then exact provider readback/verification and fresh-host restore must pass before pointer promotion.

### Status

- Production baseline/delta and effective-pin rotation code is deployed and live.
- Current PG ledger is clean against verified base sequence 70039.
- No new Dataset/delta was published in this phase because there was no new accepted PG write.
- Incident remains OPEN until an actual post-base PG write causes publication of the delta version and the new artifact passes exact Kaggle readback, fresh-host restore and pointer promotion.

### Empty pending seed placeholders

- The seed-state aggregate has 1,241 `pending` rows, all with `package_json=NULL` and `version=NULL`; these are not provider Dataset versions or completed uploads.
- Exact indexed seed lookups for baseline v1190 and sequences 70039, 70040 and 70041 returned no row. The corresponding candidate operation keys were respectively `dataset-checkpoint:b6b057a6c8f190d4a4f471d37f31b68729bafd4c7653da52ef4f1519da1047d4`, `dataset-checkpoint:2e38d78ad6c209e8c468852a3c4e861131d32445bc05eeb2b5be255b371b1ea7` and `dataset-checkpoint:676ec55dbf30a0b88281b2856ef7f0ca53b063107d1a133786d03f5ddd06cade`.
- A broad job-idempotency crosswalk scan timed out; individual provenance of all 1,241 placeholders remains UNKNOWN. Do not repeat the broad scan or classify every row as stale. Exact candidate keys are clear, so these rows are not currently blocking the next eligible checkpoint.


## 63. First post-fix PG checkpoint v1191 published; control readback verified; Saved pointer still v1190 — 2026-12-27 21:08–21:31 UTC

### Unblocked real PG write

- Found one orphaned source-intake command: `source-stage:ce108ad0-ba50-460c-ab7d-ce092daa0105:10:0`, batch 10, four already-reviewed physical pages 15–18. It existed locally as `NOT_SENT/NOT_SENT/NOT_SENT` after spool reservation, while the compact intake state still showed only ten batches. `book_ingest(status)` returned `next_cursor=15` and did not recover the orphan by itself.
- Replayed the exact frozen payload through `book_ingest(stage)` with the same operation key; no page text, chunk, image receipt, or operation key was regenerated. The public schema rejects internal `frontier_id`; that internal field was omitted from the public `source_import.research` object as expected by the existing comparison contract.
- The command moved to `ACCEPTED/APPLIED` on sequence 70040. Further ingestion traffic advanced accepted/applied control sequence; read-only production probe later observed 70244/70244. This produced actual post-v1190 PG changes and triggered checkpoint work.

### Kaggle Dataset version 1191

- Official Kaggle CLI `datasets files zigomaro/rkb-pg-checkpoints` now shows the first new PG checkpoint version, v1191. File list:
  - `base-manifest.json`: 2,769 B, creation 2026-12-27 21:08:16 UTC.
  - `source-control.json`: 19,358 B, creation 21:08:16 UTC.
  - `journal-delta.json`: 4,899,679 B, creation 21:08:16 UTC.
  - PG archive `pg-0842d831f9d1c5e0d9b4e8f65e0c3f13cfe...` (provider filename recorded in local seed package): 8,903,096,320 B, creation 21:10:43 UTC.
  - `journal-control.json`: baseline v1190 reused unchanged, 1,871,842,809 B, SHA256 `6a40cda2b71e021c25e5e0c71122e01353ffe5d6ca43db8d2d90880a0855411b`.
- Local immutable seed row for v1191 is `state='published'`, not yet `verified`; `base_sequence=70086`, `journal_base_version=1190`, same database generation `rkb-v4-587309a3-a972-4084-89c3-f0f7ef54fe50`.
- Published PG archive SHA256: `abfa72e844ef3abb90430163b86c3c0a26bdbb2b71b3861e3cda5377dfbe33a7`.
- Published journal delta SHA256: `2651755260220a284dbdbb93224dc3b2d0704281221878a80366a6d9b08b8e58`; 779 objects, 4,899,679 bytes. It references immutable baseline v1190; it does not retransmit the 1.87-GB journal baseline.

### Provider control-file readback

- Official Kaggle CLI downloaded `journal-delta.json`, `base-manifest.json` and `source-control.json` from exact Dataset version 1191 into the existing root `.devcoveer/runtime-tmp/pg-checkpoint-v1191-*` directories.
- Read-only hash checker `.devcoveer/runtime-tmp/pg_checkpoint_v1191_control_readback_hashes_20261227.py` compares each downloaded file against the immutable v1191 package (name, byte count and SHA256). Delta independently decoded as `rkb.dataset-journal.v1`, 779 objects, and matched package SHA/size.
- The 8.9-GB PG archive is not downloaded to the DevCoveer host. Its provider download/check is delegated to the current native `dataset_verify` phase; do not claim that phase complete while it reports pending.

### Current verification and pointer state

- Capture jobs observed for expected sequences 70046 and 70086. The 70046 attempt produced an archive blob/temporary reservation but no Dataset version; its outcome remains an unverified/unused capture attempt. The 70086 attempt produced Dataset v1191.
- The v1191 `dataset_verify` native phase is still returning `pending`; Kaggle kernel v488 remains RUNNING. Do not infer completion from the provider file list.
- At the last exact local pointer audit, `rkb_dataset_recovery_store.latest_json` still pointed to Dataset v1190 / base_sequence 70039, while seed v1191 was `published`. No pointer promotion receipt was observed.
- Code review: the checkpoint manager promotes only after its `_capture_verify()` returns from `dataset_verify` and native readback matches expected Dataset ref/version/base sequence/archive SHA/size. Full fresh-runtime restore of the v1191 base plus delta remains a separate acceptance requirement; do not mark the incident resolved on `published` or file-list evidence alone.
- Multiple expired/unused blob upload reservations remain in `rkb_dataset_blob_upload`. Do not bulk-delete or replay them; two recent capture attempts had different expected sequences and need to remain separately reconciled.

### Next exact gate

1. Poll the existing v1191 `dataset_verify` operation/status for the exact checkpoint (version1191, base_sequence70086, archive SHA above) until a terminal success/failure receipt. Do not start another capture while its status is pending.
2. On success, require local seed state `verified` and exact Saved pointer readback at v1191/base_sequence70086. If it fails, reconcile the exact capture/verify operation and upload grant before retrying.
3. Separately prove a fresh runtime can mount v1191, restore the PG archive, import baseline v1190 + delta, and match database/writer generation, applied sequence, prefix SHA and journal head. This remains open; the present code path's `dataset_verify` alone is not yet a recorded fresh-host restore receipt.
4. Only then close the incident. v488 remains RUNNING; no forced drain/duplicate kernel launch was performed.

Status: **first post-fix Dataset checkpoint v1191 published and control artifacts read back; not yet verified/promoted; incident OPEN**.
