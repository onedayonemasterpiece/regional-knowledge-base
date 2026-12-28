# RKB book import — RED incident (2026-12-28)

**Status:** OPEN / SEV2. Do not close until production acceptance gates pass.
**Canonical checkout:** `/home/dev/projects/rkb-original-page-deadline-wt2`
**Branch:** `chatgpt/rkb-import-eof-and-page-diagnostics-20261228`
**Baseline HEAD:** `1c56408a9b492077394f17c280c0bdc6c39a7a59`
**Existing incident:** `inc_1f6a2a96d6532556259f36a1` (keep this incident; do not fork a duplicate).

## Executive statement
Mass book import remains degraded. The 2026-12-28 backend release `1c56408` fixed a subset of durable-write/orphan-operation failures and showed real TEXT APPLIED progress, but did not restore reliable page intake or SEM completion across the import pool. The four live ingestion snapshots below demonstrate distinct packet-validation/semantic blockers. This is not a Launcher-only issue. Do not claim resolution based on a running service, verified archive, configured slots, or unit tests alone.

## Current direct RKB status evidence (2026-12-28 19:18 UTC)
All status reads used existing ingestion IDs; no new ingestion was created.

| Book | ingestion_id | RKB state / cursor | Current warning |
|---|---|---|---|
| Beiträge zur Kunde Preußens Bd.4 | `a4d881b1-72a1-40e5-a595-0d580b20c5f1` | `staged`, cursor `385`, `continue_pages`, archive `verified` | `native_source_packet_requires_review` |
| Beiträge zur Kunde Preußens Bd.6 | `0d10035e-96fa-4833-b08a-67a98f6e5fbd` | `staged`, cursor `592`, `continue_pages`, archive `verified` | `native_source_packet_input_invalid` |
| Liv-, Esth- und Curländisches Urkundenbuch Bd.11 | `96f97dae-b49d-46cf-a245-18585f3aaf52` | `staged`, cursor `49`, `continue_pages`, archive `verified` | `complete_native_input_exceeds_512_tokens`, `p49_c37`, 513 tokens |
| Балтийские судьбы | `9719f91b-1c1f-4f22-a04d-457c410e9ff9` | `needs_review`, cursor `58`, `continue_pages`, archive `verified` | semantic-only correction required; retain accepted TEXT and identities |

Earlier user snapshots reporting `Exact native command pending apply and durable outcome` are not the current status for these four IDs. The live statuses now show packet rejection and semantic correction work. The previous accepted pages remain searchable per RKB responses; they must not be replayed.

## Related failure classes to investigate
1. `native_original_page_unavailable` on verified source archives (including Bd.6 cursor 592 in prior observations).
2. Pending native operation / missing durable outcome (`Exact native command pending apply and durable outcome`) where observed in other ingestions.
3. Rejected TEXT packets: `native_source_packet_input_invalid`, `native_source_packet_requires_review`, token limit 513/512.
4. SEM-only rejection or missing semantic packet after TEXT APPLIED; must resume with exact accepted TEXT and corrected semantic input.
5. Prior durable-write/orphan-pointer regression addressed in release `1c56408`; verify no recurrence from production receipts.
6. MCP process OOM/resource pressure is tracked in related incident `inc_5f4e10379e99c863e550f9d6` and remains a possible availability contributor, not a proven cause for every packet rejection.

## Scope and invariants
- Preserve existing ingestion IDs, accepted pages, source image receipts, stage hashes, chunk identities and durable operation receipts.
- Never replay accepted TEXT or blindly retry an unknown pending operation with changed payload.
- For `next_action=wait`, reconcile and retry only the exact same pending operation/payload.
- For SEM-only correction, reuse exact accepted TEXT and identities; change only rejected semantic enrichment.
- Do not skip unavailable source pages, fabricate transcription, or call finalize before physical EOF and zero SEM backlog are authoritatively confirmed.
- No new Launcher queue/lease/registry infrastructure. No unrelated cleanup or dirty-checkout reset.
- Continue in this exact checkout; preserve existing dirty/untracked work. No Codex/OpenCode agent tasks.

## Production acceptance gates (all required)
1. Reproduce and fix original-page read failure on existing verified archives, including retry/reconnect/deadline path.
2. Correctly distinguish source-page unavailable, transient read deadline, invalid cursor, and actual physical EOF.
3. Correct packet validation and token-boundary handling without dropping source text or changing accepted payloads.
4. Reconcile pending native commands to durable outcomes; no indefinite `wait` with hidden payload.
5. Ensure rejected SEM enrichment can be repaired independently without replaying accepted TEXT; zero SEM backlog for finalized books.
6. Demonstrate same-ingestion progress on representative previously blocked books; verify page-level APPLIED receipts and searchable accepted text.
7. Observe sustained production throughput and per-pool productive streams; target 22 effective streams (11 desktop/Маяк + 11 fregat/Фрегат), not merely configured slots or active tasks.
8. Confirm MCP/BGE services remain healthy under import load with no recurrent OOM and no hidden restart loop.
9. Keep incident OPEN until all above gates have production receipts.

## Actions already performed in this continuation
- Confirmed current checkout and branch; retained existing modifications/untracked diagnostics.
- Queried four existing ingestion IDs with direct `book_ingest(status)`.
- Appended current findings to existing incident `inc_1f6a2a96d6532556259f36a1`.
- No page read, stage, replay, finalize, restart, or production mutation performed in this diagnostic pass.

## Next work sequence
1. Inspect the exact current rejected packet receipts and native source read failure logs from production, correlated by ingestion ID, page/cursor, operation key and durable outcome.
2. Inspect existing code and dirty diffs in this checkout before editing; do not overwrite or reset prior work.
3. Fix the earliest shared backend defect, add a focused regression reproducer for each distinct failure class.
4. Run targeted tests; then run the relevant import/native-source suites without leaving detached long-running test jobs.
5. Build and deploy through the existing guarded release path; read back exact deployed SHA and service state.
6. Resume only existing ingestions under the RKB recovery protocol; capture APPLIED receipts and SEM status.
7. Measure a sustained 10-minute and longer throughput window; compare productive streams with the 22 target.

## Unknowns (must remain explicit until measured)
- Exact rejected packet contents and which validator field failed for Bd.4/Bd.6.
- Whether Bd.6 `native_original_page_unavailable` is a durable missing-object condition or a read-path/deadline/transport defect.
- Whether other current ingestions still have unresolved `pending apply` commands.
- Current production OOM frequency and causal relation to original-page read errors.
- Current productive stream count and sustained accepted-page rate.
- Whether the prior 22-way native read test was deployed and is active in the current production worker; do not infer from local tests.
