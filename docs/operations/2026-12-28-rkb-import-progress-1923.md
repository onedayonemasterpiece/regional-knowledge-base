# RKB import repair — production evidence update (19:23 UTC)

Workspace: `/home/dev/projects/rkb-original-page-deadline-wt2`, branch `chatgpt/rkb-import-eof-and-page-diagnostics-20261228`, docs commit `4cc8eb6ffb5f61b1c0e7b00a411e95761a727598`. Incident `inc_1f6a2a96d6532556259f36a1` remains OPEN SEV2.

## Confirmed production defect: EOF misclassified as missing original page
For `Beiträge zur Kunde Preußens Bd.6`, ingestion `0d10035e-96fa-4833-b08a-67a98f6e5fbd`, the retained original receipt says:
- PDF physical page_count: 592
- original SHA256: `75e69560445efa816ca6f95402efab81075f8a1090e4acacca3201f6b1ba445e`
- retained native handle present: true
- restore pending: false
- issued image receipts: 592, physical page indexes 0 through 591

Production `book_pages(cursor=592)` returns `native_original_page_unavailable`. This is incorrect: cursor 592 equals verified physical `page_count`, so it is EOF, not an unavailable page. The current production release `1c56408...` lacks the EOF sentinel behavior.

The existing uncommitted code in this same checkout implements the correction:
- `OriginalIntakeController.pages`: exact `index == page_count` with zero subcursor returns empty page batch; `index > page_count` is invalid cursor.
- `KaggleSourceImporter`: converts the empty exact-EOF batch into an explicit `source_eof=true`, `pages=[]`, `next_cursor=null` response. This is read-only and does not stage, finalize, or clear SEM gaps.
- API guidance distinguishes physical EOF from SEM completeness/finalization and forbids using web search to reconstruct missing source text.

Focused regression checks passed at 19:22 UTC:
- `test_book_pages_returns_exact_verified_eof_and_rejects_larger_cursor`
- `test_status_surfaces_semantic_gaps_after_physical_eof_with_rejected_semantic_packet`
- Four focused checks covering controller EOF, 22 original-page admissions, 8 ordinary reads, release receipts and per-book renderer locking.
The code is NOT deployed yet.

## Live throughput snapshot
At 2026-12-28 19:22:37 UTC, 600-second read-only window:
- APPLIED TEXT batches: 11
- distinct TEXT pages: 11
- productive ingestion streams: 7 (target 22)
- SEM APPLIED batches: 6
- missing TEXT/stage pairs: 0

The worker was READY: run `c4bd767b-0c4e-4ae8-b2fb-4893dbb319f4`, provider version 491, connection generation 8. This does not meet 22-stream acceptance.

Latest journal snapshot at 19:22:13 UTC:
- max sequence 75825
- after latest verified base: 210 APPLIED (outcome_state NOT_SENT), 70 REJECTED_PRECONDITION (outcome_state NOT_SENT), 1 SENT_UNKNOWN
- staging phases 31, finalized 123, failed 1

One BGE `role_maintenance` `SQLITE_BUSY` at 18:47:35 UTC recovered at 18:47:43 UTC; it did not restart the worker.

## Current packet-quality failures
The live journal contains repeated rejections including:
- `native_source_stage_requires_review:missing_chunk_coverage` with explicit region keys not covered by chunk `region_refs`/`span_refs`;
- `native_source_packet_requires_review`;
- `native_source_packet_input_invalid`;
- `complete_native_input_exceeds_512_tokens` (one observed chunk has 513 tokens).

These are not all the same backend fault. The model-side packet contract is being tightened in the same checkout: cover every non-empty source region, including marginalia/footnotes/captions/table cells; target ~256 tokens rather than 512; correct rejected semantic packets without replaying accepted TEXT; never use web search to reconstruct physical source content. These prompt changes also remain undeployed.

## Safe continuation notes
- Bd.4 ingestion `a4d881b1-72a1-40e5-a595-0d580b20c5f1`: a read at cursor 385 returned `accepted_page` for physical page 385. No stage/replay was sent. A later direct status advanced to cursor 499; follow current status, not stale cursor 385.
- Bd.6 ingestion `0d10035e-96fa-4833-b08a-67a98f6e5fbd`: keep same ID; after EOF fix, consume `source_eof=true` and then separately resolve SEM gaps/accepted tail before finalize.
- Do not replay accepted pages, create new ingestions, skip unavailable pages, or finalize from EOF alone.

## Next implementation/release steps
1. Review the complete dirty diff in this same checkout; preserve all existing edits and diagnostics.
2. Add/verify exact importer response contract tests for `source_eof=true` and ensure it cannot be confused with empty-but-nonterminal reads.
3. Run targeted original-intake, materializer, source-intake, packet-coverage, SEM continuation and 22-slot admission suites. The previously interrupted combined broad suite is NOT green evidence.
4. Commit the reviewed source changes separately from docs; open PR from this existing branch, merge through normal checks, and deploy using the existing guarded release mechanism.
5. Read back deployed SHA, service PIDs/restart counts, and production `book_pages(cursor=page_count)` response.
6. Resume only existing ingestions; verify APPLIED TEXT and SEM outcomes, then measure sustained productive 22-way throughput.

No production deployment or restart has occurred in this update.
