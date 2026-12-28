# RKB import repair — Restore Context / Handoff

Read this before continuing the import repair. This is the durable state pointer, not a claim that the incident is resolved.

## Objective
Restore reliable native original-page reads, correct TEXT packet acceptance and independent SEM completion for mass book imports, then deploy the verified fix to production. Final acceptance requires sustained 22 productive streams (11 desktop/Маяк + 11 fregat/Фрегат) and authoritative page-level APPLIED/SEM receipts.

## Exact workspace
- Project binding: `regional-knowledge-base`
- Tool-addressable checkout: `rkb-original-page-deadline-wt2`
- Physical path: `/home/dev/projects/rkb-original-page-deadline-wt2`
- Branch: `chatgpt/rkb-import-eof-and-page-diagnostics-20261228`
- HEAD: `b2aa4975caa7e77e6434d6bf4f06e8d3db560b5c`
- Last observed tracked digest: `255e8e0de2778e1223369b0e988e3f4e8c5ec4f31f8ce221d7a8b4cf01806870` (refresh with `git_state` before any guarded write; every source/doc/test edit changes this digest).
- This worktree is dirty by design. Current accepted-chunk timeout patch paths: `src/regional_knowledge/bge_admission.py`, `kaggle_public_backend.py`, `kaggle_source_read.py`, `kaggle_worker_query.py`, `tests/test_kaggle_public_backend.py`, `test_kaggle_source_read.py`, `test_kaggle_worker_query.py`, and `docs/operations/accepted-chunk-read.md`. Worklog, Restore Context and incident doc also carry this session's updates. Separate unreviewed checkpoint experiment remains dirty in `kaggle_dataset_checkpoint.py` and `tests/test_kaggle_dataset_checkpoint.py`; do not include it in the fetch release. Numerous untracked `scripts/production/diag_*` files and `.devcoveer/runtime-tmp` artifacts are retained and must not be deleted.

## Current truth
- Incident `inc_1f6a2a96d6532556259f36a1` is OPEN SEV2. Do not close.
- Related `inc_5f4e10379e99c863e550f9d6` (RKB MCP OOM during mass import/read load) is also OPEN.
- Production release `cd3ca9ab338b9615aaefe22e16acfac4f013b54c` is deployed (PR #991); exact physical EOF returned `source_eof=true` in production. It does not contain the accepted-chunk fetch timeout repair below, and it did not establish mass-import resolution.
- Accepted-chunk fetch fix is currently in the dirty worktree only; no PR, merge, MCP deployment or live warm-handler activation yet. Do not treat successful focused tests as production acceptance.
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

## Additional confirmed fetch blocker — d09145d6-2a4d-4e80-bcc9-828325e8b99c (2026-12-28 22:01 UTC)
- The exact existing ingestion is `needs_review`, `next_action=continue_tail`, `next_cursor=92`, archive `verified`. Source/document UUID: `73494fd5-9287-49f9-9900-f6c5794c82ae`. Four accepted suffix refs on physical page 90 remain: `r02`, `r01a`, `r03`, `r10`. No new page was staged and no accepted TEXT was replayed.
- RKB search for the exact source succeeds at data/projection sequence 76552. `fetch(page_start=90,page_end=90,limit=8)` and the same request with `limit=1` both hit ~2s deadline; exact-title `book_find` also hit ~2s. This is a bounded accepted-chunk/catalogue read failure, not proof that the verified archive is missing.
- Four independent 2s caps were found: MCP controller exact-read deadline, shared admission deadline validation, worker `KaggleWorkerQuery` request validation and `execute_source_read` native PG deadline. Source-only patch gives `accepted_chunks=10s`, `source_catalog=8s`, keeps `source_unit_pdf` and `original_page_io` at 30s and leaves other exact reads/`SQL_HEALTH` bounded at 2s.
- Final local non-PDF focused suite: `171 passed, 6 deselected`, exit code 0, 75.82 s. It covered the complete `kaggle_public_backend`, `kaggle_source_read`, `kaggle_worker_query`, `source_read_gate`, `bge_admission`, and `warm_read_handler_bundle` suites. Six deselected: four PDF-cold param cases and two PDF-render cases, because this local interpreter has no `pymupdf`; earlier broad run showed only those four direct imports failing with `ModuleNotFoundError: pymupdf`. A no-PyMuPDF builder test verifies helper rebinding. Full PDF cases still require CI/deployed runtime verification. Current implementation is still in the worktree only. It has not been merged, installed in the running Kaggle worker, deployed to MCP, or verified against the live `fetch` yet.
- Existing warm read-handler mechanism is the intended Kaggle update route: inspect current `read_handler_status`; build a source-reviewed `build_warm_read_handler.py` artifact from merged SHA; use same-run authenticated WSS stage/activate/readback; then deploy MCP side through guarded release. Do not push a new notebook or restart the BGE worker as a shortcut.
- Continue exact ingestion `d09145d6-2a4d-4e80-bcc9-828325e8b99c` only after a live fetch returns accepted chunks and exact `region_id/page_id/start/end` provenance. The source has already been archived/verified; never transcribe from web search, replay accepted TEXT or finalize before every SEM suffix is closed.

## Last known focused test evidence
- Historical workstream checks: `tests/test_bge_admission.py` 38/38, `tests/test_bge_wss_worker.py` 25/25, `tests/test_kaggle_original_intake.py` 22/22.
- Accepted-chunk deadline repair: 171 passed, 6 deliberately deselected due missing local `pymupdf`; exact job in the canonical Worklog. GitHub CI must verify the PDF subset with project dependencies before merge.
- The earlier combined importer/controller run was interrupted; no green claim for that old broad run.
