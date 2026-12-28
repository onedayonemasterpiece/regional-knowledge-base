# RKB import repair — Worklog

Canonical continuation record for the RED import incident. Update this file after every material action; do not rely on transient chat summaries.

## Current checkpoint
- Updated: 2026-12-28 22:36 UTC
- Checkout: `/home/dev/projects/rkb-original-page-deadline-wt2`
- Branch: `chatgpt/rkb-import-eof-and-page-diagnostics-20261228`
- HEAD: `f984116f80c8abcab88d9219676d8ad4febd1504`
- Tracked workspace digest at checkpoint: `9f8d2c39ffdfc8c0b3d685d7f9214a8f890ce818e1da4c835f2ffd48d6c405a3` (refresh with `git_state` before the next guarded operation; this value predates this checkpoint edit).
- PR #992 head: `f984116f80c8abcab88d9219676d8ad4febd1504`. The test-only CI correction `tests/test_bge_wss_worker.py` is currently dirty and must be included in the PR follow-up. Parallel edits outside this PR are present in `src/regional_knowledge/kaggle_source_read.py`, `src/regional_knowledge/projects_hub_reader.py`, `tests/test_kaggle_source_read.py`, `tests/test_projects_hub_reader.py`, `src/regional_knowledge/kaggle_dataset_checkpoint.py` and `tests/test_kaggle_dataset_checkpoint.py`; preserve them and exclude them from PR #992. Preserve all untracked `scripts/production/diag_*` and `.devcoveer/runtime-tmp` artifacts. Never `git clean`, reset or replace the worktree.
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
- Backend release `cd3ca9ab338b9615aaefe22e16acfac4f013b54c`, PR #991, is merged and deployed; exact EOF (`source_eof=true`) was verified in production. It is not the accepted-chunk timeout fix.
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

## 2026-12-28 22:01 UTC — accepted-chunk fetch deadline repair (source/test only; NOT deployed)
- Canonical live example: `ingestion_id=d09145d6-2a4d-4e80-bcc9-828325e8b99c`; `document_id=source_id=73494fd5-9287-49f9-9900-f6c5794c82ae`; state `needs_review`, `next_action=continue_tail`, cursor `92`, archive `verified`. Page 90 has four accepted suffix refs (`r02`, `r01a`, `r03`, `r10`). Do not restage page 90 or finalize.
- RKB `search` against that source succeeded (`main_state=ready`, observed data/projection sequence 76552). Native `fetch` for page 90 timed out twice even with `limit=1` (approx 2000 ms); exact title `book_find` also timed out at approx 2 s. The three read attempts have traces `f6ca93e2b1c84fba95c949889d3af3b7`, `0f2d537c944548f9b4996ba64d7eea3e`, and catalogue trace `4cf8431cf93f4a5480308c2ba34cbac1`. No TEXT stage/replay/finalize was sent.
- Root cause reproduced in source: four independent 2-second clamps covered MCP exact-read deadline, `BgeSharedAdmission.begin_read`, `KaggleWorkerQuery` request validation and `execute_source_read` PostgreSQL execution. A page-scoped fetch with `limit=1` still died at 2 s. This is separate from the already deployed original-PDF EOF fix.
- Source changes now share one bounded operation map: `accepted_chunks=10s`, `source_catalog=8s`, `source_unit_pdf=30s`, `original_page_io=30s`, other exact source reads 2s. MCP passes the remaining time after auth/binding; shared admission and worker enforce the same operation ceiling; native PostgreSQL uses the same ceiling. Separate `SQL_HEALTH` remains 2s.
- Focused pytest job `job_ed1a544b5cc7d22916f36613` succeeded, exit code 0; its 52 dots covered source-read SQL/provenance, controller issuance/admission, SourceReadGate and the 2.15-second delayed native read. A later combined job `job_5d9c65dd084d1df8b65357ae` also succeeded, exit code 0, including `tests/test_kaggle_worker_query.py` (worker adapter cap) and the existing warm source-PDF bundle test; output showed 2 skips. Do not claim a full repository suite.
- Edited source files: `src/regional_knowledge/kaggle_source_read.py`, `kaggle_public_backend.py`, `bge_admission.py`, `kaggle_worker_query.py`; tests: `test_kaggle_source_read.py`, `test_kaggle_public_backend.py`, `test_kaggle_worker_query.py`. Updated `docs/operations/accepted-chunk-read.md` with the budget contract.
- Deadline fix source/test/docs were committed and pushed in PR #992 at `f984116f80c8abcab88d9219676d8ad4febd1504`; production still runs previously deployed merge `cd3ca9ab338b9615aaefe22e16acfac4f013b54c`. No MCP deploy, warm read-handler activation or production readback for this deadline patch yet.
- Required release sequence: inspect live `read_handler_status` (actual loaded SHA/generation) for the existing `zigomaro/rkb-bge-m3-cpu` run; build reviewed warm bundle from merged Git SHA using `scripts/production/build_warm_read_handler.py`; stage/activate through the existing authenticated WSS maintenance flow and verify loaded SHA/generation; deploy MCP/controller through the existing guarded release path; then verify `fetch(source_id=73494fd5-9287-49f9-9900-f6c5794c82ae,page_start=90,page_end=90,limit=1)` returns accepted chunk text+regions. Only then resume the same `d09145d6-2a4d-4e80-bcc9-828325e8b99c` tail; no accepted TEXT replay, no new ingestion ID, no finalize until all suffix SEM gaps are closed.
- Worktree still has the earlier unreviewed checkpoint experiment in `kaggle_dataset_checkpoint.py` and its test file. It is unrelated and MUST NOT be staged/committed/deployed with this fetch fix. Numerous pre-existing untracked diagnostics/runtime artifacts remain preserved.
### 2026-12-28 22:07 UTC — warm bundle isolation regression
- Source review found that `build_warm_read_handler.py` isolated the new `execute_source_read` implementation but did not isolate the new `source_read_deadline_ms` helper imported by `KaggleWorkerQuery`. A warm worker could therefore resolve the helper from its old resident module and keep the obsolete cap / fail import.
- Fixed the builder to rebind `source_read_deadline_ms` from `_warm_source_read` as well as `execute_source_read`. Extended `test_warm_source_pdf_uses_reviewed_folio_with_old_resident_renderer` so the resident helper is deliberately monkeypatched to 2 seconds and the compiled reviewed handler must expose/use the isolated 10-second helper.
- Re-ran the complete relevant focused group after this bundle-builder change: `tests/test_kaggle_source_read.py`, `tests/test_kaggle_worker_query.py`, two accepted-chunk controller tests, `tests/test_source_read_gate.py` and the warm-source PDF bundle test. Durable job `job_1b08040a35c01e81dc1376ca`, operation `op_7cbd88bd4012701c6be7a396`, exit code 0; two skips; no full-suite claim.
- Production warm handler not staged/activated yet. Still requires merged reviewed SHA, actual loaded SHA/generation readback, WSS stage→activate→fresh readback, then MCP deployment and live `fetch` acceptance.

### 2026-12-28 22:14 UTC — broader non-PDF regression set
- Final local non-PDF focused suite: `tests/test_kaggle_public_backend.py`, `tests/test_kaggle_source_read.py`, `tests/test_kaggle_worker_query.py`, `tests/test_source_read_gate.py`, `tests/test_bge_admission.py`, `tests/test_warm_read_handler_bundle.py`.
- Job `job_6af2014fe60fd2efc2cb9d12`, operation `op_ac81c042e9a6af04a3f83078`, terminal `succeeded`, exit code 0: **171 passed, 6 deselected**, 75.82 s. Deselect list explicitly excludes four `test_pdf_cold_original_restores_only_after_accepted_unit_and_current_authority` parametrizations and two `test_warm_source_pdf_uses_reviewed_folio_with_old_resident_renderer` parametrizations because this local `/usr/bin/python3` environment lacks `pymupdf`.
- A separate broader run without deselection had four failures, all `ModuleNotFoundError: pymupdf` at `tests/test_kaggle_public_backend.py:824`; no source assertion or deadline assertion failed. The two PDF renderer cases also `importorskip('pymupdf')`. GitHub CI remains required for full dependency-backed verification.
- Added a no-PyMuPDF builder regression `test_warm_source_bundle_rebinds_deadline_helper_from_isolated_module`; it asserts the generated handler binds both `source_read_deadline_ms` and `execute_source_read` from `_warm_source_read`. The PDF-cold live activation path remains an explicit unverified gate until CI and the actual worker readback pass.

### 2026-12-28 22:36 UTC — PR #992 CI first attempt and assertion repair
- CI run `52397552199` at head `f984116f80c8abcab88d9219676d8ad4febd1504`: Python 3.12 executed the full suite and reported `1 failed, 4632 passed, 42 skipped`; the 3.13 job was cancelled by fail-fast. The only failure was `tests/test_bge_wss_worker.py::test_wss_query_validator_allows_thirty_second_original_page_read_only` because it matched the old error text `shared QUERY contract`, while the new Pydantic upper bound correctly rejected `deadline_ms=30001` earlier with `less_than_equal`. This was a brittle exception-message assertion, not a product-code failure.
- Changed only that assertion to require `ValueError` without pinning the validation layer's message. Local targeted test `tests/test_bge_wss_worker.py::test_wss_query_validator_allows_thirty_second_original_page_read_only` passed, job `job_9bb8063100a3d460d43f7c8d`, exit 0.
- Test file `tests/test_bge_wss_worker.py` is currently unstaged and intended for the same PR #992. Current worktree also contains parallel edits in `src/regional_knowledge/kaggle_source_read.py`, `src/regional_knowledge/projects_hub_reader.py`, and `kaggle_dataset_checkpoint.py` plus its tests; those files are outside this commit and MUST be preserved/not staged as part of this test-only follow-up.
- Next: refresh git digest, stage only `tests/test_bge_wss_worker.py`, commit/push to the same PR, and rerun full CI. Do not merge until both Python jobs pass. The live warm-handler SHA/activation and page-90 fetch remain NOT RUN.
For every subsequent action append: timestamp UTC; checkout/HEAD/digest; exact tool/action; operation_id/receipt_id; input identifiers and hashes; outcome; durable APPLIED/DURABLE evidence; remaining UNKNOWNs; next safe action.
