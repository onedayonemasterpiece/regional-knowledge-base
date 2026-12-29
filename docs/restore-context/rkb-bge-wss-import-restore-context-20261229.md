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
