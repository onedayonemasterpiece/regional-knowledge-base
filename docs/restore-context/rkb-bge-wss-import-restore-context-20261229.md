# RKB — restore context: BGE WSS failures + blocked mass import (2026-12-29)

**Read this first in a new ChatGPT/Codex window.** This is a continuation checkpoint, not proof that production has recovered. Start by reconciling live identities; do not repeat already completed reads blindly or create a second active notebook.

## 1. Canonical incident and documents

- Incident ID: `inc_d5b7e6bded2de7a9f7a37b7b` (open; registry severity currently unknown).
- Incident: [rkb-bge-wss-reconnect-import-degradation-20261229.md](../incidents/rkb-bge-wss-reconnect-import-degradation-20261229.md)
- This restore context: `docs/restore-context/rkb-bge-wss-import-restore-context-20261229.md`
- Earlier related incident: [BGE startup stall, 2026-12-25](../incidents/rkb-bge-startup-stall-20261225.md)
- Related checkpoint-journal incident: https://github.com/onedayonemasterpiece/regional-knowledge-base/blob/chatgpt/fix-dataset-checkpoint-oom-20261227/docs/incidents/rkb-pg-checkpoint-journal-coupling-20261227.md

## 2. Main outcome to deliver

Restore **end-to-end RKB import and read service**, not merely a green Kaggle notebook.

The owner reports:
- versions #501 and #500 of `zigomaro/rkb-bge-m3-cpu` failed consecutively;
- in that same period, many book pages showed import blocked;
- current Kaggle UI showed `RKB PostgreSQL checkpoints` updated about 15 hours ago.

Treat BGE/WSS instability and blocked mass import as coupled product impact with distinct diagnostic threads. Do not state that stale checkpoint age caused the WSS failures. Do not assume the lack of a new checkpoint is itself a bug: if no pages were accepted/applied and PG had no dirty state, the normal checkpoint trigger may not have had anything new to save. Prove this against exact counters/cursors.

## 3. Exact execution evidence already retrieved

Use the RKB-specific official Kaggle CLI route:
`mcp__Codex_DevCoveer__kaggle_cli({project:"regional-knowledge-base", argv:[...]})`.
It ran as profile/username `zigomaro` from `/home/dev/projects/regional-knowledge-base`; executable `/home/dev/.local/bin/kaggle`.

Version #500:
- provider run_id `5d4ca565-2969-49e4-af24-0581672ad533`;
- full logs obtained, 2,181 output rows, 1.4–2,624.0 s; Kaggle result Failed after 2,625.6 s;
- snapshot 9,315,246,080 bytes, HTTP 200, ETag matches, complete, digest_verified;
- archive hash 34.842 s, unpack 93.997 s, pg_verifybackup 30.281 s;
- PostgreSQL startup `ready` around 562 s;
- 836 apply phases plus finish + 4 verify operations; native recovery ready wait completed around 1,724.4 s; native_pg_probe succeeded around 1,736.2 s;
- after that: source batch materialization rejected at sequence 76627 (`native_source_packet_input_invalid`, ValueError), SOURCE_GRAPH_READ timeout (`deadline_exceeded`) around 1,938 s, psycopg warnings `another command is already in progress`;
- WSS session first failed around 1,966 s with ConnectionError / underlying ValueError / failure_line 477; reconnects later obtained WELCOME generations 2–14 but repeatedly reset/closed; terminal `BgeChannelStopped: bounded channel reconnect exhausted` around 2,610 s.

Version #501:
- provider run_id `8690c52c-27a4-4812-b735-3a9a03a2047b`;
- full logs obtained, 1,170 output rows, 1.4–1,543.0 s; Kaggle result Failed after 1,544.4 s;
- snapshot 9,315,246,080 bytes, HTTP 200, ETag matches, complete, digest_verified;
- archive hash 29.244 s, unpack 79.003 s, pg_verifybackup 41.903 s;
- PostgreSQL startup `ready` around 448.5 s; 343 apply phases completed;
- WSS session closed 1012 around 921 s; three handshake attempts returned HTTP 502; later reconnects obtained WELCOME then closed/reset every ~40–65 s; no finish/verify phases; `BgeChannelStopped: bounded channel reconnect exhausted` around 1,530 s.

Important distinction: #501 did not finish native recovery; #500 did. Both downloaded and validated snapshot bytes and started PostgreSQL. Therefore “the DB snapshot is corrupt” is not supported by these logs.

Version #502:
- exact version-qualified CLI status was `KernelWorkerStatus.RUNNING`;
- exact `kernels logs .../502` returned empty because the session was still queued/running and had no saved log yet at check time.
- Recheck #502 before any push/retry/cancel. Do not spawn a parallel notebook just because #500/#501 failed.

## 4. Checkpoint Dataset evidence

Official CLI `datasets files zigomaro/rkb-pg-checkpoints` succeeded. Visible files and timestamps (UTC):
- `base-manifest.json`: 2,769 B, 2026-12-28 19:43:56.878
- `source-control.json`: 19,478 B, 2026-12-28 19:43:56.861
- `journal-delta.json`: 189,262,373 B, 2026-12-28 19:44:00.026
- `journal-control.json`: 1,871,842,809 B, 2026-12-28 19:44:19.597
- `pg-3eb13d3d20de2115a8c14f0034abea4d6a3ff592baaf6e7c1abb241bee0f6ada.blob`: 9,315,246,080 B, 2026-12-28 19:46:03.294

The UI showed “Updated 15 hours ago”. The snapshot downloaded by #500/#501 has the exact same size as this PG blob and `digest_verified=true`; external SHA equality to the dataset blob has not yet been independently compared.

Decision rule: checkpoint recency must be compared with its `applied_sequence` and the live accepted/applied/dirty frontier. No accepted pages may mean no new PG checkpoint was due. But accepted/applied or dirty work after the manifest means freshness/publication must be investigated. Blocked ≠ accepted.

## 5. Strong next questions / evidence required

### A. Keep #502 safe
1. Run `kernels status zigomaro/rkb-bge-m3-cpu/502` and capture exact receipt.
2. Run `kernels logs zigomaro/rkb-bge-m3-cpu/502`; if still running, use `-f` only as read-only observation. Preserve run_id and provider version.
3. Do not push another version, cancel, restart, or start a parallel notebook until exact #502 status/run ownership/terminal state is reconciled.

### B. Explain WSS disconnects, not just retries
1. Obtain generated notebook/source bundle and exact source hash for versions #500/#501. Map `failure_line=477` to that exact deployed source, not the current worktree file.
2. Correlate each timestamp, run_id and connection_generation with server-side logs for `/bge-worker/channel`, ASGI exceptions and controller/queue.
3. Determine whether HEARTBEAT_ACK arrived after the 30s stable-session threshold. In inspected source `scripts/production/bge_wss_transport.py` at selected worktree HEAD 576de7e, reconnect budget resets only on HEARTBEAT_ACK after 30s; absent ACK can make short repeated sessions accumulate toward the 600s grace.
4. First #500 post-recovery failure is `ConnectionError` wrapping `ValueError`, not a pure socket handshake failure. Inspect source command/materializer/dispatch error path. Historical audit `docs/audits/rkb-simplification-followup-20261025-opus.md` described an earlier pattern where unexpected source_command exceptions caused reconnect loops; analogy only, not proof it recurred.
5. Inspect #500 source batch sequence 76627 and SOURCE_GRAPH_READ request_ref `88d8db52566a1df7e8ef85a361bb8a02e7ef7310f5a9419790a199a338dc6184`; correlate operation key, claim, SQL duration, async PG connection ownership and rollback.

### C. Restore blocked book imports
1. Capture exact blocked page/book IDs and reason codes from the existing importer/control plane.
2. Measure registered unfinished books, queued/claimed/blocked/errors, accepted pages and applied pages, plus page advancement in last 10 minutes.
3. Count effective productive readers by pool; use accepted page progress, not active slots.
4. Owner's mass-import target remains ~22 effective streams (11 Маяк + 11 Фрегат; ≥20 minimum). Report current actual number and blocker preventing dispatch/progress; do not present slot count as effective concurrency.
5. Distinguish source fetch, BGE/vectorization, SEM/materialization, admission/capacity, PG apply and finalization blockers. One source-packet rejection does not explain every blocked page without matching IDs/reasons.

### D. Decide whether a new PG checkpoint was due
1. Read exact `base-manifest.json` and reconcile checkpoint DB/writer generation + `applied_sequence`.
2. Read live `accepted_sequence`, `applied_sequence`, pending, outcome-unknown and dirty state.
3. Compare last checkpoint capture/publish/readback receipts and last applied page after checkpoint.
4. If there were no accepted/applied changes and no dirty tail, a 15h-old snapshot may be expected during an import stall; do not fabricate a new checkpoint.
5. If accepted/applied changes exist, reconcile why no exact snapshot/publish happened. Do not weaken the existing capture prefix/drain/fence or Saved semantics.

## 6. Workspace and rules for the next window

Selected inspection worktree:
- project: `rkb-original-page-deadline-wt2`;
- path: `/home/dev/projects/rkb-original-page-deadline-wt2`;
- branch: `chatgpt/rkb-wss-reprobe-after-release-20261229`;
- HEAD at inspection: `576de7e903d2c7eb870018200c65c645c5f962f9`;
- tracked tree had no staged/unstaged changes; many untracked diagnostic scripts and runtime inspection files existed. Preserve them; do not clean/reset/stash or overwrite blindly.
- Branch exists on GitHub.

Mandatory skill was read from:
`.agents/skills/kaggle-warm-debugging/SKILL.md`
SHA256 `3d00bc722e05d7294d5519d7db72982fcf928bbebeacdfb0f5cd39a78513fe44`.
Also read `.agents/skills/kaggle-warm-debugging/references/rkb-profile.md`, `lifecycle.md`, `evidence.md`, and project AGENTS.md. Follow their launch/recovery discipline: prefer existing warm run; exact version/run identity; no duplicate side effects; never infer provider termination from socket loss or Failed UI alone; no BGE inference on DevCoveer; Kaggle-only BGE remains a hard boundary.

No production data, notebook, checkpoint Dataset, PG state, writer generation, secrets, ACL or credentials were modified while opening this incident and collecting logs. Documentation and incident timeline are the only intended mutations.

## 7. Do not close until

- WSS failure mechanism established from exact deployed source + server-side receipts and corrected.
- #502 and any successor have reconciled terminal/ownership states.
- Verified native PostgreSQL READY + real search/read confirmed.
- Blocked import pages have exact reasons addressed and page progress sustained; effective streams measured against owner target.
- Accepted/applied/Saved receipts reconcile without lost or duplicated operations.
- Checkpoint freshness explained against actual accepted/applied/dirty state; new checkpoint only when due, then exact readback and restore proof.


---

## 8. Live continuation handoff — 2026-12-29 18:33 UTC

This is the current cross-window state. It supersedes the older "selected inspection worktree" as the active implementation location; historical workspace evidence above remains useful.

### 8.1 Canonical links and relationship

- Incident (keep OPEN): [rkb-bge-wss-reconnect-import-degradation-20261229.md](../incidents/rkb-bge-wss-reconnect-import-degradation-20261229.md) — [GitHub branch link](https://github.com/onedayonemasterpiece/regional-knowledge-base/blob/chatgpt/rkb-wss-reprobe-after-release-20261229/docs/incidents/rkb-bge-wss-reconnect-import-degradation-20261229.md).
- This restore/handoff file: [GitHub branch link](https://github.com/onedayonemasterpiece/regional-knowledge-base/blob/chatgpt/rkb-wss-reprobe-after-release-20261229/docs/restore-context/rkb-bge-wss-import-restore-context-20261229.md).
- Incident registry ID: inc_d5b7e6bded2de7a9f7a37b7b.
- Keep the two files cross-linked. Append new dated state; do not erase historical receipts when the active provider version or checkout changes.

### 8.2 Exact workspace to reuse

The just-completed implementation work is in the existing project checkout:
- project hint: rkb-materializer-rejection-targeted-wt;
- path: /home/dev/projects/rkb-materializer-rejection-targeted-wt;
- HEAD 9dfb4e018dd26af247f97439a0b886bf20881016, detached and clean when checked;
- PR #1002 already merged into main as cbce85663228ed3b03741385e30d6e3d5c960fa7 (17:46:01 UTC); CI green for Python 3.12, Python 3.13 and actual-metadata.
No new checkout was created. Do not create another checkout for the same work. The separate WSS branch's remote head was e898fa01b13447567deaa082498c133431685b7c, not the old local inspection ref 576de7e... Preserve the other dirty/untracked diagnostic worktrees.

PR #1002 implements the correct fail-closed behavior for incompatible old accepted packet formats: durable rejected_precondition / needs_review, without rewriting accepted source bytes. This is merged code, not verified production deployment.

### 8.3 Latest production state

Official Kaggle CLI (zigomaro) was used through the RKB-specific DevCoveer route.

- #515 ERROR, run d3ba3b7d-0558-4a1f-ad8c-3039c6e57aee; #516 ERROR, run 93d3de2c-eb18-4124-956f-b7e7ba0b5540.
- Current run #517 is RUNNING, run_id 7c08ecac-a138-41aa-afe0-c706c658eb84, runtime incarnation lFJx4do6UYFQelMts7jGHZSuZfaDGlUp, WSS generation 1 attached at 18:26:14 UTC.
- Existing restore prepare job d01ea819-b639-4f1b-91d2-392713153346 was restored and dispatched. Existing snapshot download ticket is 9,315,246,080 bytes. HEARTBEAT_ACK observed at 18:26:34, 18:26:54, 18:27:14, 18:27:34, 18:28:14 UTC.
- Reuse the exact startup ref: rkb:startup:v1:36b95893-e322-4855-bf66-7a7e89e12f0a. Last status at 18:32:03 UTC: pending, target_warming, ETA 960 sec, notebook starting, launch_state dispatched, provider 517, generation 1, heartbeat age 19.894 s, read_ready=false. Do not treat the WSS attach or provider RUNNING as PostgreSQL ready.
- Four original ingestion IDs (Baltic 9719f91b-1c1f-4f22-a04d-457c410e9ff9, e193 e193a73e-3a2b-423f-bad8-bbd3bd5201e2, Statistisch ce12c452-c692-4977-a295-f7482f112525, Beiträge a4d881b1-72a1-40e5-a595-0d580b20c5f1) returned processing / Target warming / next_action=wait and no cursor. Baltic and e193 were reconfirmed at 18:32 UTC. Do not resubmit pages or create new ingestions while target is warming.

### 8.4 Release wiring that blocks confident rollout

MCP process PID 1631525 has CWD release c0978b75f2b8c837d17cf3da6a1f24f7732cee13, while systemd configuration points PYTHONPATH at release 577fd83c7b6d8f97a4b85549079d6de0c2e4516b/source/src and EnvironmentFile at release 0e79496a600ceaefead46b58bd73a11401719ab0/runtime-source.env. RKB_RELEASE_SHA and RKB_IMPORT_ACTIVITY_CONFIG are null. The BGE controller CWD/script is also from c0978b75.... Process module origin/hash was not observable, so the exact imported MCP code SHA is UNKNOWN.

The controller logs main_rotation state=deferred error_type=RuntimeError. The existing deployment preflight compares materializer fingerprints and refuses rollout when the checkpoint's saved prefix is behind accepted sequence unless a strict runtime/packet compatibility receipt exists. Do not bypass that guard. The previously reported applied_seq=76652, projection_seq=76652, saved_seq=75790 is stale context only; collect a fresh same-time queue/PG/checkpoint receipt before acting.

### 8.5 Import throughput evidence

Task Launcher activity at 18:33:30.472 UTC, previous 60 minutes:
- 18 book_import jobs: 16 sent, 1 blocked, 1 queued.
- 17 target books / 17 active / 0 productive during the last 8 minutes.
- Mayak and Fregat both online, same installed/active revision 90eadd5943cb5a012596c2a46dd844cd922dbf61; Mayak has 6 slots, Fregat 11.
- Both report shared_book_queue_eligible=0; Fregat is idle. Shared queue enabled, outbox_pending 0.
This is a distinct import dispatcher/eligibility symptom. Do not conflate active registry rows or open slots with productive page streams. Capture per-book accepted/completed page deltas and exact eligibility/block reasons before editing Launcher logic.

### 8.6 Continuation sequence for the next window

1. Reuse this exact checkout and run git_state before any source edit. Do not touch the dirty regional-knowledge-base root checkout or the diagnostic files in rkb-original-page-deadline-wt2.
2. Recheck the existing #517 startup ref above; do not start a parallel notebook or push another Kaggle version while it is active. When read_ready=true, capture full PostgreSQL readiness and sequence fields before retrying any existing page.
3. Recheck all four original book_ingest(status) records; follow each returned next_action. wait means wait and check the same ingestion, not stage a guessed page. Preserve accepted page IDs and operation keys.
4. Obtain one exact PG durability snapshot with accepted/applied/projection/saved sequence, pending and outcome-unknown counts, dirty state, checkpoint ID, and capture/publish/readback receipts. Compare all values at the same timestamp.
5. Resolve MCP release CWD/PYTHONPATH/EnvironmentFile/RKB_RELEASE_SHA and module origin using the supported deployment path. Keep deploy_story_registry.py's accepted-prefix compiler preflight intact; first produce a legitimate compatibility/checkpoint proof.
6. Diagnose Launcher zero-eligibility separately: target/books, queued/claimed/blocked reasons and last page advancement for each of the 17 active books; preserve the user's goal of 22 productive readers (11 Mayak + 11 Fregat; 20 minimum).
7. Only then resume the already-existing rejected/unfinished page operations on the same ingestion IDs. Verify exact TEXT APPLIED, search/read, PG durable apply and checkpoint Saved/readback before reporting success.

### 8.7 Page cache reminder

The current native original-page path lazily renders the requested PDF/DjVu page to a worker-local page-{index}.jpg; repeated reads use that file and worker teardown removes the temporary directory. Do not pre-render an entire book. A byte-bounded LRU is still an improvement candidate because the cache may grow until worker close; treat this as a separate scoped change after the production restore is stable.

---

## Production deployment checkpoint — 2026-12-29 19:07 UTC

This section supersedes earlier deployment-state observations above. It records the MCP rollout of PR #1002, but it does **not** close the incident or prove that PostgreSQL/BGE/WSS/book import has recovered.

### PR #1002 and exact deployed source

- PR: https://github.com/onedayonemasterpiece/regional-knowledge-base/pull/1002
- Title: `Reject incompatible accepted packets as durable review outcomes`.
- Head: `9dfb4e018dd26af247f97439a0b886bf20881016`, branch `chatgpt/rkb-legacy-materializer-rejection-20261229`.
- Merged to `main`: `cbce85663228ed3b03741385e30d6e3d5c960fa7` at 2026-12-29 17:46:01 UTC.
- PR checks passed: Python 3.12, Python 3.13, actual-metadata; main CI passed Python 3.12 and 3.13.
- GitHub compare `9dfb4e0... -> cbce856...`: ahead_by=1, behind_by=0, files=[]; the merge commit has the identical source tree, with only merge-history difference.
- The already existing checkout `/home/dev/projects/rkb-materializer-rejection-wt` was reused; branch `chatgpt/rkb-legacy-materializer-rejection-20261229`, HEAD `9dfb4e018dd26af247f97439a0b886bf20881016`, clean and upstream-equal. No new checkout was created.
- `src/regional_knowledge/bge_channel.py` SHA256: `82ec7c43e0713aeb2604fe6f862d4859c841d0603df2af9b1a99c985fea6db3b`; `bge_resource_probe_coalesced` is present.
- Treat this checkout as a **pinned shared production source** while the release symlink references it. Do not edit it, switch its branch, or pull future commits in place. Any later source update needs an independently verified immutable release target.

### Production deployment receipt

- Release root: `/home/dev/.local/share/regional-knowledge-base/releases/cbce85663228ed3b03741385e30d6e3d5c960fa7`.
- Release `source` is a symlink to the existing clean checkout above. Root marker `RKB_RELEASE_SHA` contains `cbce85663228ed3b03741385e30d6e3d5c960fa7`; `runtime-source.env` records the release `PYTHONPATH` and SHA.
- A full archive extraction first failed with `Disk quota exceeded`. No space cleanup was performed. The partial extracted source was preserved as `source.partial` (1,160 entries); it is not used by the running service.
- Added systemd drop-ins `runtime963-merge-cbce856.conf` and `runtime964-release-env-cbce856.conf`. All previous drop-ins and EnvironmentFiles were preserved. Runtime964 explicitly sets `WorkingDirectory`, `PYTHONPATH`, and `RKB_RELEASE_SHA`; this was required because older explicit `Environment=PYTHONPATH=...` took precedence over the new EnvironmentFile.
- MCP user service restarted once after the override correction. PID changed `1763250 -> 1770092`; service active, `NRestarts=0`; WorkingDirectory, PYTHONPATH and RKB_RELEASE_SHA were checked in systemd and `/proc/1770092/environ`, and all resolve to `cbce856...`.
- Imported module origins for `regional_knowledge.server` and `regional_knowledge.bge_channel` resolve under `.../releases/cbce856.../source/src`.
- `GET http://127.0.0.1:8000/fast-tier/health` returned HTTP 200, but body was `{"configured":false,"ready":false,"retrieval_mode":"lexical_only"}`. Process-level MCP deployment is confirmed; BGE/retrieval readiness is **not**.
- BGE controller was not restarted: PID `3325359`, active, `NRestarts=0`.

### Current WSS/provider and import state

- Previously observed run `a03d35c2-75d9-4cec-bdf8-bf651ca79f2c`, provider version 518, was already terminal `ERROR`/expired before the MCP restart (controller journal at 2026-12-29 18:58:03 UTC). Do not use it as post-deploy reconnect evidence.
- The controller later reported new run `816255b5-857a-476e-a097-c930c67e9f02`, provider version 519. Latest observed phase remained `QUEUED` with `bge_provider_session_unknown`; no fresh `HEARTBEAT_ACK` was present in the complete 5-minute controller-journal search. WSS recovery remains **UNKNOWN / not yet confirmed**.
- Health response is not ready, and no new book page TEXT APPLIED / durable PG acceptance was verified. Do not claim import recovery from `/internal/import/activity` GET 200s.
- No exact same-time PostgreSQL accepted/applied/projection/saved/dirty/checkpoint receipt has been obtained in this deployment step. Checkpoint freshness and durable page outcome remain open.

### Workspace and continuity protection

- Primary checkout `/home/dev/projects/regional-knowledge-base` remains untouched. It is dirty on local `main` HEAD `2fe836d741b45c821fbc4ebca245c6e269e0855f`: tracked modifications include `AGENTS.md`, `src/regional_knowledge/server.py`, `tests/test_rkb_contour_import_mcp_contract_20261023.py`; untracked Hippel runtime artifacts are also present. Their owner/relationship is not established here; preserve them, do not clean, reset, stash, switch, or overwrite.
- Do not touch `/home/dev/projects/rkb-probe-burst-dedupe-targeted-wt`.
- The WSS incident docs branch was found to have a stale local ref (`576de7e...`) and a different fresh remote head (`45da6eefde39db4e0ffdfcf232d3fab61b8bf13c`); there was no dedicated local worktree in the registered worktree list. This documentation update is applied to the existing GitHub branch directly; do not checkout or push the stale local ref.
- Deployment task continuity: DevCoveer task `dvt_d78d3d5989b749dcb8ab747b46c64e1a`, completed 2026-12-29 19:07 UTC. Evidence SHA256 `fcdaba76cbaa8f3eb2ac5a8958f6e81661ed68aca602aa9f7323f65de3a0a909`. It is pending review, not product/incident closure.

### Next required actions

1. Reconcile provider version 519 and exact run `816255b5-857a-476e-a097-c930c67e9f02` through the existing controller/Kaggle ownership path. Do not restart the controller or create a parallel notebook just to force progress.
2. Establish WSS HEARTBEAT_ACK and PostgreSQL `read_ready=true` + same-time accepted/applied/projection/saved/dirty/checkpoint evidence. The 200 health response above is explicitly not sufficient.
3. Reconcile exact blocked/queued/claimed/accepted page outcomes for existing ingestion IDs, then verify TEXT APPLIED, PG durable apply, search/read, and checkpoint Saved/readback. Do not replay accepted pages or mint new ingestion IDs.
4. Only after target readiness, resume prior rejected/unfinished operations with their original ingestion and idempotency identities.
5. Keep incident OPEN until WSS stability, PostgreSQL readiness/durability, and sustained productive page advancement are independently verified.


---

## 9. Live continuation handoff — 2026-12-29 19:17 UTC

This section supersedes earlier provider and release state where a newer receipt exists. Keep the incident OPEN.

### 9.1 PR #1003 and the narrow preflight exception

- PR #1003: https://github.com/onedayonemasterpiece/regional-knowledge-base/pull/1003
- Branch chatgpt/rkb-prefix-checkpoint-safe-rejection-20261229, exact head 6bf2fe6b998015e6ffd0fc4ed12f10724ac78180.
- Existing focused checkout reused: /home/dev/projects/rkb-materializer-rejection-targeted-wt; no new checkout was created. Only the five listed code/test files changed.
- Local tests: 25 deploy/gate/packet tests passed; 10 worker typed rejection tests passed, including accepted_native_materializer_unavailable; 2 PG rollback/UNKNOWN tests passed; git diff --check exit 0.
- GitHub checks at 19:17 UTC: actual-metadata success; first-book launch-envelope success; Python 3.12 and 3.13 still in progress. Do not merge until both are green.
- The exception is not a general compiler/checkpoint bypass: it accepts the exact complete 154-file notebook code bundle + exact critical worker/executor/recovery module hashes + controller-side launch/controller pins + proof helper SHA. Any code drift reverts to the existing strict checkpoint/runtime guard.

### 9.2 Release alias and deployment bootstrap

The release configuration is only partially trustworthy until the old symlink is replaced through the guarded deploy path:

- Systemd MCP WorkingDirectory/env points at release SHA cbce85663228ed3b03741385e30d6e3d5c960fa7; PYTHONPATH and env RKB_RELEASE_SHA are set for that SHA.
- The release source path is a symlink to /home/dev/projects/rkb-materializer-rejection-wt (clean branch chatgpt/rkb-legacy-materializer-rejection-20261229, HEAD 9dfb4e018dd26af247f97439a0b886bf20881016). os.path.samefile confirmed alias and target are identical.
- The target checkout lacks .rkb-release-sha. deploy_story_registry.py::materialize() requires exact file marker in source/.rkb-release-sha; an existing source directory without exact marker raises release path exists with a different marker. Setting systemd env RKB_RELEASE_SHA is not a substitute.
- This explains the recurring automatic main_rotation state=deferred error_type=RuntimeError. Do not create marker by hand, replace symlink manually, or mutate the pinned production checkout.
- The deployment script has a standard guarded path (materialize immutable Git archive, validate imports, preflight, create SQLite authority backup and integrity-check it, update MCP and BGE controller together, health/PID/module verification, rollback). Run the new script from the PR #1003 focused checkout only after merge, using the merged exact SHA and --apply --with-bge-controller. The script's ROOT is the dirty primary checkout used only for Git object lookup/archive; git fetch refs only, preserve all worktree changes. Never use a manual systemctl bypass.
- The primary root /home/dev/projects/regional-knowledge-base remains dirty at local HEAD 2fe836d741b45c821fbc4ebca245c6e269e0855f, including modified AGENTS.md, src/regional_knowledge/server.py, tests/test_rkb_contour_import_mcp_contract_20261023.py, plus numerous untracked Hippel artifacts. Do not switch, reset, clean, stash or overwrite. Its .venv/bin/python exists and resolves to /usr/bin/python3.14.

### 9.3 Exact #519 state to reconcile

- Official Kaggle run #519: RUNNING, run_id 816255b5-857a-476e-a097-c930c67e9f02.
- Startup ref rkb:startup:v1:fcf33422-0c44-4b16-a299-beecb1068d35 at 19:17:31: pending, target_warming, provider 519, generation 1, heartbeat age 14.153s, read_ready=false.
- MCP host journal HEARTBEAT_ACK at 19:15:33, 19:15:53, 19:16:13, 19:16:33 UTC. This is channel liveness only.
- #519 notebook manifest still has stale kaggle_source_batch.py=f334d8a6... and kaggle_source_materializer.py=b1d97573...; this will reproduce the exact failure once the replay reaches the affected accepted packet. Other executor/runtime/recovery code is the same newer generation. It was generated by the old controller at c0978b75.
- #517 full log previously proved archive digest verification and pg_verifybackup passed, PG started, then recovery apply terminated with PermissionError: accepted_native_materializer_unavailable. PR #1002 alone did not repair the notebook artifact mix.
- Do not interrupt #519 or push a duplicate kernel while this run is active. Reconcile its precise run/startup/heartbeat/recovery receipts first.
- Original ingestion IDs remain the same four from §8; last status at 19:13 UTC all Target warming/wait/no cursor. Never stage/resend accepted pages during warming.

### 9.4 Exact workspaces to preserve/reuse

- Continue PR #1003 in rkb-materializer-rejection-targeted-wt, branch and head above. Its commit is already pushed. Do not recreate another checkout.
- Preserve pinned production source checkout rkb-materializer-rejection-wt, clean at 9dfb4e018dd26af247f97439a0b886bf20881016; while the systemd release symlink points there, do not edit or switch it.
- Preserve root regional-knowledge-base dirty worktree; only Git fetch of origin/main references after PR merge is allowed, and verify the tracked workspace digest before/after.
- Documentation branch remains chatgpt/rkb-wss-reprobe-after-release-20261229; update both files via GitHub contents API using the freshly fetched blob SHA, not a local stale branch/worktree.

### 9.5 Ordered continuation

1. Continue watching PR #1003 Python 3.12/3.13 CI; inspect logs if failure and merge only after success.
2. Preserve #519 until terminal/reconciled; no parallel Kaggle push or controller restart while it is active.
3. Once #519 is safe to hand over, fetch only Git refs in the dirty root so the merged commit object exists. Do not alter root files.
4. Invoke scripts/production/deploy_story_registry.py from the PR #1003 focused checkout against the merged SHA, --apply --with-bge-controller. Keep backup, materialization, preflight and rollback logic; no symlink or marker hand-edit.
5. Verify actual materialized release source marker, both service WorkingDirectories/ExecStart/PYTHONPATH/RKB_RELEASE_SHA, exact loaded module origins, PIDs and health. Verify new notebook artifact hashes match complete pinned bundle.
6. Get read_ready=true and a single coherent PG durability receipt (accepted/applied/projection/saved, dirty/pending/UNKNOWN, checkpoint ID plus capture/publish/readback, schema, writer/snapshot generation, heartbeat).
7. Resume original four ingestion IDs and rejected operations only with original idempotency identity. Verify TEXT APPLIED, PG durable apply, search/read and Saved/readback. No duplicate ingestion.
8. Independently address the Launcher queue eligibility symptom and restore the target of 22 productive streams (11 Mayak + 11 Fregat; at least 20 accepted), counting page advancement.

Related incident: [rkb-bge-wss-reconnect-import-degradation-20261229.md](../incidents/rkb-bge-wss-reconnect-import-degradation-20261229.md).
