# RKB import repair — Worklog

Canonical continuation record for the RED import incident. Update this file after every material action; do not rely on transient chat summaries.

## Current checkpoint
- Updated: 2026-12-28 19:18 UTC
- Checkout: `/home/dev/projects/rkb-original-page-deadline-wt2`
- Branch: `chatgpt/rkb-import-eof-and-page-diagnostics-20261228`
- HEAD: `1c56408a9b492077394f17c280c0bdc6c39a7a59`
- Tracked workspace digest at checkpoint: `9dc85185e36bb137bffb5abeed8127fdd4e068608466a69aca94e3f2a98474f0`
- Working tree is intentionally dirty. Existing modified tracked files and untracked `scripts/production/diag_*` evidence files must be preserved. Never `git clean`, reset, checkout another branch, or replace the worktree.
- No Codex/OpenCode agent tasks are authorized for this continuation. Use direct MCP operations, deterministic bounded repository reads/edits and explicit receipts.
- Incident: `inc_1f6a2a96d6532556259f36a1` (SEV2, OPEN); related OOM incident `inc_5f4e10379e99c863e550f9d6` (OPEN).

## Evidence log
### 2026-12-28 19:18 UTC — direct RKB status reads
- `a4d881b1-72a1-40e5-a595-0d580b20c5f1` (Beiträge Bd.4): staged / cursor 385 / continue_pages / verified archive / `native_source_packet_requires_review`.
- `0d10035e-96fa-4833-b08a-67a98f6e5fbd` (Beiträge Bd.6): staged / cursor 592 / continue_pages / verified archive / `native_source_packet_input_invalid`.
- `96f97dae-b49d-46cf-a245-18585f3aaf52` (Liv-, Esth- Bd.11): staged / cursor 49 / continue_pages / verified archive / `complete_native_input_exceeds_512_tokens:chunk_key=p49_c37:tokens=513`.
- `9719f91b-1c1f-4f22-a04d-457c410e9ff9` (Балтийские судьбы): needs_review / cursor 58 / continue_pages / verified archive; exact accepted TEXT and identities must be retained for SEM-only correction.
- All four statuses state that previously accepted pages remain searchable / retained. None currently reports the old exact-pending-apply message.
- Direct incident timeline append succeeded: operation `op_86ace9ddfd5ae0124391878a` (this operation created the incident note? This is the incident note operation; record its id as the durable receipt).

## Prior release context (do not mistake for full resolution)
- Backend release `1c56408a9b492077394f17c280c0bdc6c39a7a59`, PR #990, merged and production-read-back in earlier evidence.
- It improved SQLite busy handling, deterministic orphan pending-operation recovery, and durable accepted-page reads after raw retirement.
- A prior 10-minute production window recorded 12 APPLIED TEXT pages across 8 productive ingestions, 6 SEM APPLIED batches. This is real progress but below the 22 productive-stream target and not a sustained acceptance window.
- The current worktree has uncommitted changes spanning admission/WSS/original intake/importer/controller/server and associated tests. They were created in the existing checkout before this checkpoint; preserve and inspect them before any additional change. A previous broad pytest job was manually stopped by the user; do not restart that broad job. Focused results already reported: admission 38/38, WSS 25/25, native-original intake 22/22. The combined importer/controller run had not completed when stopped; do not claim it passed.

## Next actions (ordered)
1. Read exact current diffs for all modified import-related files and inspect the existing diagnostics scripts; no edits until their intent and dependencies are understood.
2. Use production log/operation receipts to correlate latest native original page errors, rejected packet keys, payload hashes, page/cursor, and pending/durable outcomes.
3. Read exact issued page(s) only for the existing ingestions that require a content-level correction; do not stage without visually reviewing the exact source image.
4. Identify and fix shared backend defects first; preserve existing accepted TEXT, stage receipts and SEM identities.
5. Run narrow reproductions and bounded test suites; no detached test jobs left running.
6. Use guarded release path, deploy exact SHA, verify services and production runtime version.
7. Resume existing ingestion IDs only; prove accepted TEXT progress and zero SEM backlog for books claimed finalized.
8. Measure sustained 22 productive streams (11+11), not configured slots or raw active tasks.

## Prohibited shortcuts
- No Codex/OpenCode agents.
- No new ingestion IDs as a workaround.
- No blind stage replay, unknown-operation retry with changed payload, cursor skipping, or premature finalize.
- No launcher rewrite or extra coordination infrastructure.
- No production restart/deploy without exact source diff, checks, release guards and post-deploy readback.
- No closure until production acceptance gates in `docs/incidents/2026-12-28-rkb-book-import-red-incident.md` pass.

## Per-action receipt template
For every subsequent action append: timestamp UTC; checkout/HEAD/digest; exact tool/action; operation_id/receipt_id; input identifiers and hashes; outcome; durable APPLIED/DURABLE evidence; remaining UNKNOWNs; next safe action.
