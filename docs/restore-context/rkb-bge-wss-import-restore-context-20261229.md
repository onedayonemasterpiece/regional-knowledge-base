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
