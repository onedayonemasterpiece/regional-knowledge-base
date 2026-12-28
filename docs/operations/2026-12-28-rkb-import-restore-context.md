# RKB import repair — Restore Context / Handoff

Read this before continuing the import repair. This is the durable state pointer, not a claim that the incident is resolved.

## Objective
Restore reliable native original-page reads, correct TEXT packet acceptance and independent SEM completion for mass book imports, then deploy the verified fix to production. Final acceptance requires sustained 22 productive streams (11 desktop/Маяк + 11 fregat/Фрегат) and authoritative page-level APPLIED/SEM receipts.

## Exact workspace
- Project binding: `regional-knowledge-base`
- Tool-addressable checkout: `rkb-original-page-deadline-wt2`
- Physical path: `/home/dev/projects/rkb-original-page-deadline-wt2`
- Branch: `chatgpt/rkb-import-eof-and-page-diagnostics-20261228`
- HEAD: `1c56408a9b492077394f17c280c0bdc6c39a7a59`
- Last observed tracked digest: `9dc85185e36bb137bffb5abeed8127fdd4e068608466a69aca94e3f2a98474f0`
- This worktree is dirty by design. Modified paths: `scripts/production/bge_wss_transport.py`, `src/regional_knowledge/bge_admission.py`, `src/regional_knowledge/kaggle_compute_contract.py`, `src/regional_knowledge/kaggle_importer.py`, `src/regional_knowledge/kaggle_native_source_intake.py`, `src/regional_knowledge/kaggle_original_native.py`, `src/regional_knowledge/original_intake_controller.py`, `src/regional_knowledge/server.py`, and related tests. Numerous untracked `scripts/production/diag_*` files contain prior diagnostic work. Preserve all of it.

## Current truth
- Incident `inc_1f6a2a96d6532556259f36a1` is OPEN SEV2. Do not close.
- Related `inc_5f4e10379e99c863e550f9d6` (RKB MCP OOM during mass import/read load) is also OPEN.
- Production release `1c56408...` was deployed previously and improved some write-recovery cases. It did not establish mass-import resolution.
- The old report `Exact native command pending apply and durable outcome` is not the current status for the four IDs below; the live status snapshots now show packet validation and semantic issues.

## Existing blocked ingestions — continue these exact IDs
| Title | ingestion_id | Current RKB status |
|---|---|---|
| Beiträge Bd.4 | `a4d881b1-72a1-40e5-a595-0d580b20c5f1` | staged, cursor 385, `native_source_packet_requires_review` |
| Beiträge Bd.6 | `0d10035e-96fa-4833-b08a-67a98f6e5fbd` | staged, cursor 592, `native_source_packet_input_invalid` |
| Liv-, Esth- Bd.11 | `96f97dae-b49d-46cf-a245-18585f3aaf52` | staged, cursor 49, chunk `p49_c37` has 513 tokens (>512) |
| Балтийские судьбы | `9719f91b-1c1f-4f22-a04d-457c410e9ff9` | needs_review, cursor 58, SEM-only correction required; preserve exact accepted TEXT and identities |

## First steps on resume
1. Re-read `git_state` for this exact worktree and compare HEAD/digest. If it differs, stop and reconcile; never silently switch checkout.
2. Inspect all existing diffs and diagnostic scripts before changing code. Do not reset or clean.
3. Fetch latest production operation and service logs correlated by ingestion ID, operation key, page/cursor, payload hash, and result state.
4. Classify each failure into: original source read/unavailable; pending operation/durability; TEXT packet validation/token limit; SEM-only rejection; process OOM/deadline. Avoid collapsing them into one generic retry.
5. Fix shared backend causes with tests. Keep TEXT and SEM retry paths separate and preserve durable receipts.
6. Deploy only through existing guarded production path, verify exact deployed SHA and active service PIDs/restart counts.
7. Resume exact existing ingestions; record page APPLIED and SEM outcomes.
8. Verify sustained productive stream counts by pool and accepted pages over at least 10 minutes plus a longer stability window.

## User constraints
- Do not use Codex or OpenCode agents.
- Continue in this same checkout; do not create another worktree or re-invent previous work.
- Do not change Launcher unless fresh evidence proves a Launcher-specific cause.
- No accepted-page replay, no new ingestion, no cursor skipping, no fabricated text, no premature finalize.
- Keep the incident open until actual production acceptance.

## Last known focused test evidence
- `tests/test_bge_admission.py`: 38/38 passed.
- `tests/test_bge_wss_worker.py`: 25/25 passed.
- `tests/test_kaggle_original_intake.py`: 22/22 passed.
- Combined importer/controller run was interrupted before completion; no green claim. Re-run only the necessary bounded tests after reviewing the current diff.
