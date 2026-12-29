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


## Additional production blocker — accepted-chunk fetch deadline (2026-12-28 22:01 UTC)
An additional live ingestion demonstrates that accepted TEXT cannot currently be read back for semantic-tail repair, even though its archive and accepted page are intact.

| Field | Authoritative value |
|---|---|
| ingestion_id | `d09145d6-2a4d-4e80-bcc9-828325e8b99c` |
| document/source_id | `73494fd5-9287-49f9-9900-f6c5794c82ae` |
| status | `needs_review` / `continue_tail` / cursor `92` |
| archive | `verified` |
| accepted source page | physical page `90`, page ID `96b6acc3-bca8-5210-bd91-0f44587cf046` |
| unresolved accepted suffix refs | `r02`, `r01a`, `r03`, `r10` |

RKB source search against the exact document succeeds and reports `main_state=ready`. Page-scoped `fetch` for physical page 90 fails at approximately 2 seconds with `deadline_exceeded` both at `limit=8` and `limit=1`; an exact-title `book_find` also expires at approximately 2 seconds. This is not evidence that the source archive or accepted page has disappeared. No accepted TEXT was replayed, no new page was staged and no finalize was sent.

### Confirmed code root cause
Four independent 2-second clamps existed for the same `SOURCE_READ` accepted-chunk operation: (1) MCP controller exact-read deadline, (2) `BgeSharedAdmission.begin_read` absolute-deadline validation, (3) `KaggleWorkerQuery` request validation and (4) native `execute_source_read` PostgreSQL execution deadline. Increasing only one limit would therefore leave the other layer to reject or time out the request. The catalogue operation also inherited the 2-second controller ceiling.

### Worktree-only correction (not production acceptance)
The current worktree implements one bounded operation-specific deadline map shared by all four layers: `accepted_chunks=10s`, `source_catalog=8s`, `source_unit_pdf=30s`, `original_page_io=30s`, other exact source reads 2s. MCP forwards only the remaining budget after authentication/binding; shared admission and worker apply the same ceiling; native PostgreSQL uses the same ceiling. The separate `SQL_HEALTH` 2-second SLA is unchanged. No SQL migration, new service, new queue or wider retry loop was added.

Focused tests passed with exit code 0, including native source-read/provenance, controller OAuth/gate/admission/issuance, shared admission, a worker-adapter regression delayed beyond 2.15 seconds, and warm source-PDF bundle coverage (two skips). This is source/test evidence only. The accepted-chunk timeout patch has not yet been merged or deployed; the live warmed Kaggle handler SHA has not yet been read back or activated, and MCP has not yet been redeployed with these changes.

### Required next acceptance gate
Inspect the current same-run `read_handler_status`; build the source-reviewed warm bundle from the merged SHA; stage/activate it via the existing authenticated WSS maintenance flow; read back exact module SHA/generation; deploy the MCP/controller release via the guarded release path; then repeat page-scoped fetch and verify the four exact accepted suffix chunks and their page/region/offset provenance. Only then resume the same `d091…` ingestion and continue SEM-only tail repair. Do not stage page 90 again, do not create a replacement ingestion, and do not finalize while any SEM suffix remains open.

Incident remains OPEN / SEV2. The earlier EOF repair is deployed and verified; this accepted-chunk read repair is a separate, still-undelivered fix.

## PR #992 CI first attempt (2026-12-28 22:36 UTC)
- PR #992 head `f984116f80c8abcab88d9219676d8ad4febd1504`; GitHub Actions run `52397552199`: Python 3.12 completed with `1 failed, 4632 passed, 42 skipped`; Python 3.13 was cancelled by fail-fast. The only failure was the existing `test_wss_query_validator_allows_thirty_second_original_page_read_only` matching the old string `shared QUERY contract`; Pydantic's new `deadline_ms<=30000` bound rejects `30001` first with `less_than_equal`.
- Corrected the test to assert `ValueError` without coupling it to the internal validation order. Targeted local test passed (`job_9bb8063100a3d460d43f7c8d`, exit 0). That one-line test correction is not yet in PR HEAD at this checkpoint; it must be committed/pushed and full Python 3.12/3.13 CI rerun.
- Production remains `cd3ca9ab338b9615aaefe22e16acfac4f013b54c`. No warm handler activation or accepted-page `fetch` acceptance has occurred. Incident remains OPEN.
## Local verification and remaining release gate (2026-12-28 22:14 UTC)
- The deadline repair is aligned across controller, shared admission, worker request validation and native PostgreSQL executor. The stateless warm builder also rebinds `source_read_deadline_ms` from `_warm_source_read` so a resident old helper cannot preserve the 2s limit.
- Local non-PDF focused regression job `job_6af2014fe60fd2efc2cb9d12`, operation `op_ac81c042e9a6af04a3f83078`: `171 passed, 6 deselected`, exit code 0, 75.82 s. It covered all tests in `kaggle_public_backend`, `kaggle_source_read`, `kaggle_worker_query`, SourceReadGate, BGE admission and warm-handler bundle except the specifically deselected PDF-dependent cases.
- A broader run without deselection had four failures, all `ModuleNotFoundError: pymupdf` in four variants of `test_pdf_cold_original_restores_only_after_accepted_unit_and_current_authority`. The two warm PDF-render variants use `pytest.importorskip('pymupdf')`. This local environment limitation is explicit; full PDF CI/production runtime remains required.
- The no-PyMuPDF builder test verifies generated source rebinds both `source_read_deadline_ms` and `execute_source_read` from the isolated warm bundle. The actual live worker still needs loaded-SHA/generation readback and WSS stage→activate verification.
- No accepted page was restaged, no new ingestion created, no `fetch` deadline patch deployed, and no finalize sent. Production remains at `cd3ca9ab338b9615aaefe22e16acfac4f013b54c` until the follow-up PR clears CI and the exact guarded deployment flow completes.


## Expanded source-read regression and optional Projects Hub deadline (2026-12-28 22:43 UTC)
- A second independent caller was found: optional `ProjectsHubReader` / expert-evidence receiver invokes the same backend but constrained physical-page `fetch` deadlines to 2.05 seconds. Updated its `knowledge-query.v3` page-range fetch contract to allow at most the shared `accepted_chunks` 10-second budget plus 50 ms tolerance; passage-ID fetch remains 2.05 seconds, and HTTP request-body ingress remains 2 seconds. Added a direct accepted/rejected budget regression.
- Removed the duplicate Pydantic `le=30000` from `SourceReadRequest`; the actual MCP backend, shared admission and WSS worker continue to enforce per-operation budgets. This keeps WSS `_validate_query` as the owner of the stable `shared QUERY contract` rejection for `deadline_ms=30001`. Its original strict test assertion is preserved.
- Expanded local regression run `job_34e5a63c9e26249213f25af9`, operation `op_69eb4aea3a7a463a17ad092a`: `219 passed, 6 deselected`, exit 0, 79.16 s. It covered all Projects Hub, BGE WSS worker, source read, native worker, backend, admission and warm-bundle tests. Only exclusions were 4 direct-PyMuPDF cold-source variants and 2 PDF-render variants due missing local `pymupdf`.
- PR #992 remote head now `39f1c2b951866c8117b7718d82ed5658d7a78c68`; the test assertion correction is committed there. New GitHub workflow run `52400992444` is in progress. The extra Projects Hub/schema-normalization source/test changes and accepted-chunk doc are still uncommitted in the worktree and need a guarded follow-up push to the same PR after review.
- Production remains `cd3ca9ab338b9615aaefe22e16acfac4f013b54c`. No warm handler loaded-SHA readback, WSS stage/activate, MCP deployment or live page-90 `fetch` verification has occurred. Ingestion `d09145d6-2a4d-4e80-bcc9-828325e8b99c` remains untouched; no accepted TEXT replay, no new stage and no finalize.

## Production rollout gate — same-run WSS adapter is not registered (2026-12-28 22:45 UTC)
- Read-only host inventory reports active registered services `mcp` and `bge_controller`, but no registered `runtimes` and only one runtime file, `import_activity_reader`. No warm read-handler status client/adapter/profile is registered in the current host capability inventory.
- MCP service PID 3325355 and BGE controller PID 3325359 are active and both resolve to production release `cd3ca9ab338b9615aaefe22e16acfac4f013b54c`. `RKB_PROJECTS_HUB_READER_CONFIG=null`. The deadline fix in PR #992 is not served by these processes.
- Source runbook `docs/operations/rkb-warm-handler-a2-20261021.md` specifies a same-run authenticated `RecoveryPhaseDispatch.read_handler_status(binding)` path and a trusted adapter in `verify_kaggle_warm_debug.py`. A repository search finds no configured `client_factory` or registered host profile that supplies that adapter. The ordinary Kaggle CLI can report the kernel RUNNING but cannot attest the loaded handler SHA/generation.
- Therefore the fix must not be declared deployed based on merge, bundle generation or kernel RUNNING. Production rollout is blocked until a trusted operator adapter to the existing authenticated WSS owner is made available, then read SHA/generation → stage/activate reviewed bundle with existing ACK/reconciliation → fresh SHA/generation readback → guarded MCP deploy → live fetch readback.
- CI run `52400992444` at head `39f1c2b951866c8117b7718d82ed5658d7a78c68` completed successfully on Python 3.12 and 3.13; each full suite reported 4633 passed, 42 skipped, 5 warnings. `actual-metadata` and launch-envelope job `52400992512` succeeded. Incident stays OPEN / SEV2 because warm-handler activation/MCP deploy/live fetch are not complete.

## CI Python 3.12 and production adapter audit (2026-12-28 22:50 UTC)
- GitHub run `52400992444`, head `39f1c2b951866c8117b7718d82ed5658d7a78c68`: both full dependency-backed pytest jobs passed. Python 3.12 job `162089129440`: 4633 passed, 42 skipped, 5 warnings in 606.08 s. Python 3.13 job `162089128984`: 4633 passed, 42 skipped, 5 warnings in 753.36 s. CI installed `.[dev,ingest,kaggle]` and `djvulibre-bin`; PDF cold-restore and warm renderer tests were included.
- Production inventory contains only runtime file `import_activity_reader`, plus host files `import_activity_descriptor`, `import_activity_reader`, `mcp_service_env`; there is no registered warm read-handler status client/adapter/profile. MCP PID 3325355 and BGE controller PID 3325359 are active and both run release `cd3ca9ab338b9615aaefe22e16acfac4f013b54c`. `RKB_PROJECTS_HUB_READER_CONFIG=null`.
- Runbook `rkb-warm-handler-a2-20261021.md` makes `verify_kaggle_warm_debug.py --client-factory trusted_existing_owner_adapter:factory` an operator-supplied adapter to the existing same-run authenticated `RecoveryPhaseDispatch`, not a public RPC. No such adapter/config/profile was found in the repository or host inventory. This blocks warm handler loaded-SHA readback and stage/activate; no MCP deploy or live fetch verification has been attempted.
- Incident remains OPEN / SEV2. PR #992 is not merged. Both Python CI jobs passed; same-run WSS adapter availability, warm activation readback, MCP deploy, and live `d091…` fetch remain outstanding.
## Unknowns (must remain explicit until measured)
- Exact rejected packet contents and which validator field failed for Bd.4/Bd.6.
- Whether Bd.6 `native_original_page_unavailable` is a durable missing-object condition or a read-path/deadline/transport defect.
- Whether other current ingestions still have unresolved `pending apply` commands.
- Current production OOM frequency and causal relation to original-page read errors.
- Current productive stream count and sustained accepted-page rate.
- Whether the prior 22-way native read test was deployed and is active in the current production worker; do not infer from local tests.

## Continuation 2026-12-29 — queue dispatch and checkpoint follow-up
- PR #992 and PR #994 are merged. Current `main` is `b511a4617f79e496f6acb1e042e40a618608564b`; post-merge GitHub Actions run `52408674256` passed on Python 3.12 and 3.13 (each: 4634 passed, 42 skipped, 5 warnings). This is CI evidence only, not production acceptance.
- Continued in the same physical checkout `/home/dev/projects/rkb-original-page-deadline-wt2`, branch `chatgpt/rkb-import-eof-and-page-diagnostics-20261228`; safely fast-forwarded the local branch from `43e0ec472e6fecfa86d102ae0ed3887d57b05c01` to `f9e701ecfb995c0954a4443c87670995bf07ef0c`. Four dirty tracked source/test files and all untracked diagnostics/runtime artifacts were preserved; no new worktree or agent task was created.
- Production queue snapshot showed 31 unclaimed pending maintenance `recovery_phase` jobs and 7 unclaimed pending `source_command` jobs, all attempt 0. Their run/launch/incarnation/database-generation/writer-generation identity matches the active run; the stale-owner hypothesis is disproved. Shared admission owner also matches the current run. Available host logs show heartbeat ACKs but no observed `RESOURCE_STATE`/resource reconciliation/compute dispatch. Exact in-memory resource state and reason no resource ACK is observed remain UNKNOWN.
- A separate queue lifecycle defect was locally fixed: idle expiry, scheduled rotation, `stop_eligible`, and planned idle drain previously accounted for writer publication / run-assigned jobs but not durable source and maintenance recovery jobs that intentionally have no `run_id` before shared admission grants a claim. Added `_dispatch_backlog_pending` and fenced those transitions while pending/claimed source/recovery work exists. Hard lifetime and heartbeat-loss expiry still apply.
- The uncommitted checkpoint-resume fix from the previous window was preserved: it resumes/read-backs the same durable native capture operation key instead of creating a replacement multi-GB capture. No new capture, import, stage or accepted TEXT replay was initiated.
- Local tests passed in the same checkout: `tests/test_bge_queue.py` + `tests/test_kaggle_dataset_checkpoint.py` exit 0; expanded six-module suite (`bge_queue`, shared channel, WSS worker, controller, cold demand, checkpoint) exit 0 in 72.8s. The suite emitted one Starlette/AnyIO deprecation warning. These four changed files remain local/uncommitted at this checkpoint; they have not passed remote CI and are not deployed.
- Production services still run release `cd3ca9ab338b9615aaefe22e16acfac4f013b54c` (MCP PID 3325355; BGE controller PID 3325359), not current `main`. No warm-handler loaded-SHA readback, WSS stage/activate ACK, MCP guarded deploy or live accepted-chunk fetch was possible: host inventory has no registered authenticated same-run warm-handler adapter/operator profile; managed artifact operation returned `target_denied`. Do not bypass this with an invented endpoint, notebook restart, owner mutation or CLI RUNNING status.
- Latest measured 10-minute window had zero applied TEXT batches/pages and zero productive ingestion streams. Latest verified Dataset version/base remains 1214 / sequence 75790 versus SQLite sequence 76581 (gap 791); eight dataset seed records remain pending. Several native snapshot handles remain `pending` before `upload_required`/upload-ticket; this is a capture/progress issue, not confirmed object-store upload failure.
- Incident remains OPEN / SEV2. Do not mark the import repaired until (1) shared-resource probe/dispatch stall is explained and productive source/recovery jobs resume, (2) checkpoint capture/verify settles durably, (3) exact existing ingestion fetch and TEXT/SEM outcomes are read back, (4) production SHA/PIDs are verified, and (5) sustained productive stream/page progress is measured.

## 2026-12-29 — writer-generation-bound drain settlement
- Further same-checkout review refined the earlier queue fix. `_dispatch_backlog_pending` now counts a `source_command` only when its `writer_generation` exists in `rkb_writer_generations`, maps to the current run, and is not retired. An old writer's command must not keep an unrelated new worker alive.
- During `draining`, shared admission and claim logic allow only the source command whose exact persisted writer generation belongs to that same current run, whose runtime requirement is verified, and whose provider version is present. Ordinary reads/search remain blocked; recovery phases continue through their own exact eligibility rules. This preserves settlement of already accepted source operations without reopening general traffic.
- Added tests for (a) current-writer source command dispatch while draining, (b) rejection of another run's writer command while draining, and (c) stale/retired writer commands not holding the current run's dispatch backlog. The test verifies search remains queued.
- The same physical checkout remains on branch `chatgpt/rkb-import-eof-and-page-diagnostics-20261228`, now at commit `a3ce05a5d38d45b899e0658e8240de45444c1c26`. The writer-generation-specific refinements in `bge_admission.py`, `bge_queue.py`, `test_bge_admission.py`, `test_bge_queue.py` are committed in PR #995; no tracked source/test diffs remain unstaged. Existing untracked diagnostics/runtime artifacts remain preserved and excluded.
- Local eight-module suite passed with exit 0 in 90.568s: queue, shared channel, admission, source commands, WSS worker, controller, cold demand and checkpoint. One Starlette/AnyIO deprecation warning; telemetry emitted 80, dropped 0, failed 0. A final targeted queue/admission/checkpoint rerun after the JSON-safe backlog query and explicit retired-generation regression test also passed (job `job_79b97537a2c286017bf534b6`, operation `op_bc9caa33d2f88f287c9ca495`, exit 0). Updated PR #995 head `a3ce05a5…` passed full GitHub CI run `52417600040`: Python 3.12 and 3.13 each `4643 passed, 42 skipped, 5 warnings`; launch-envelope run `52417600146` passed.
- PR #995 remains open/mergeable on `a3ce05a5d38d45b899e0658e8240de45444c1c26`; its current full Python 3.12/3.13 CI and launch-envelope checks are green. This establishes code/CI readiness only, not production acceptance.
- Fresh read-only production check at 2026-12-29 00:43 UTC: run `c4bd767b-0c4e-4ae8-b2fb-4893dbb319f4` remains `draining` (provider version 491, WSS generation 22, active channel); shared-admission owner matches run/incarnation. Queue has 31 pending current-run recovery phases (attempt 0) and 7 pending accepted source commands (sequences 76575–76581, all `NOT_SENT`, attempt 0). Latest completed recovery phase is `snapshot_status` with outcome `pending`; no successor exists. The last 600-second window had 0 APPLIED TEXT batches/pages, 0 APPLIED SEM batches and 0 productive streams. Dataset base sequence remains 75790 versus SQLite 76581 (gap 791). Eleven book ingestion states were inspected: one finalized book has 382 published physical pages and no semantic gaps; multiple staging books have rejected-precondition batches, and two have remaining semantic gaps of 1 and 3 pages. The `bge_controller` journal query returned no RESOURCE_STATE/resource-reconciliation/compute-dispatch/source-command/recovery-phase events, but coverage was incomplete (`coverage_complete=false`). The MCP journal query was denied. Since the WSS route and `SharedReadAdmission.resource_state()` run inside MCP, server-side RESOURCE_STATE receipt/reconciliation remains UNKNOWN rather than proven absent.
- Production services still run release `cd3ca9ab338b9615aaefe22e16acfac4f013b54c`, MCP PID 3325355 and BGE controller PID 3325359, both active with NRestarts=0. No registered authenticated same-run WSS warm-handler adapter or DevCoveer artifact operator exists; managed artifact listing is `target_denied`. No loaded-SHA readback, stage/activate ACK, guarded MCP deploy, service restart, import replay, packet resend, new capture or finalize was performed. Incident remains OPEN / SEV2.

## 2026-12-29 00:48 UTC — PR #995 merge and post-merge status
- PR #995 merged at `2026-12-29T00:47:46Z` into `main` as `0330455890973d446295d96180c8175ac4aa793f`. Merged head `a3ce05a5d38d45b899e0658e8240de45444c1c26`; PR-head Python 3.12 and 3.13 CI each passed `4643 passed, 42 skipped, 5 warnings`; launch-envelope/metadata passed.
- Post-merge main CI run `52419800543` on merge commit `0330455…` is `in_progress`; do not call it green until terminal conclusion.
- Merge integrates the native dispatch-backlog fence, exact non-retired writer-generation drain dispatch and durable same-key native checkpoint resume. It does not roll out to production.
- Latest read-only production sample remains: 31 pending current-run recovery phases, 7 accepted source commands still `NOT_SENT`, 0 TEXT/APPLIED and 0 SEM/APPLIED in 600s, 0 productive streams; Dataset base 75790 versus SQLite 76581 (gap 791). Current run `c4bd767b-0c4e-4ae8-b2fb-4893dbb319f4` remains `draining`; shared owner matches. The bounded `bge_controller` log search had no matches but incomplete coverage (`coverage_complete=false`); MCP log access was denied. The channel route and reconciliation logger are in MCP, so absence of `RESOURCE_STATE`/reconciliation in MCP is not established. Production still uses release `cd3ca9ab338b9615aaefe22e16acfac4f013b54c`, MCP PID 3325355 and BGE PID 3325359, both with NRestarts=0.
- Trusted same-run WSS warm-handler adapter/managed artifact operator remains unavailable (`target_denied`); no production stage/activate/deploy/restart/replay/finalize action was performed. Incident remains OPEN / SEV2.

## 2026-12-29 01:14 UTC — reconnect resource-probe deadlock candidate
- Code review found a concrete ordering gap: after reconnect, `SharedReadAdmission` can remain `unknown` when the worker answers a fresh `RESOURCE_PROBE` with a busy descriptor for retained work. The channel receiver then clears `probe_nonce`. If that resource is later released, `resource_released()` intentionally keeps aggregate state `unknown` until a fresh idle proof; however `bge_channel.py` currently sends a new probe only when the old `probe_nonce` is still non-null. After the busy response it is null, so no fresh probe is sent. A persistent `unknown` slot blocks dispatch and STOP while heartbeats may continue.
- Existing admission unit test `test_restart_recovers_same_incarnation_then_owned_current_run_handover` demonstrates that busy-after-reconnect followed by release still requires an explicit new aggregate probe before state becomes idle. Existing ASGI test `test_unknown_aggregate_debt_blocks_stop_until_fresh_idle` only covers release arriving before the outstanding probe response; it does not cover busy response first, release second. A route-level regression and narrow fix are the next step.
- This is a credible code-level deadlock candidate, not yet proven to be the live cause for run `c4bd…`. Controller evidence for run 491 shows target Stage0 ready and `compute_only=0`, which should choose `shared_reads=True`, but the exact runtime notebook source/loaded bundle remains unavailable. No claim is made that this condition definitely occurred in production; incident remains OPEN / SEV2.
## 2026-12-29 22:00 UTC — historical native packet replay conflict (OPEN / SEV2)
- Production MCP/BGE release 077f4bbb664509b417ee4002261ca5e949144ffc is running, but PostgreSQL restore is blocked while replaying the immutable accepted command at sequence 75808. MCP journal repeatedly reports snapshot_replay_outcome_failed operation_hash=f71b0029c4b158ae316f85d176322159fcdf9df3d13b206d1cea6c9b0719ec0a sequence=75808 error_type=JournalConflict, followed by target_source_routing state=closed reason=JournalConflict code=unavailable. Repetition was observed at ~10-second intervals. startup_status remains pending/target_warming, notebook read_ready=false.
- Current provider run known to the controller is version #524, run_id 8e6427cb-ca40-4bb1-8b66-4690e7d88ddf; version #523 / run 43906c5b-0589-4f8f-8b04-08015aeeccf4 is terminal ERROR. The owner reported #553 failed; exact Kaggle #553 session lookup returned permission denied, so this individual version's provider receipt is not independently verified in this diagnostic pass. Do not conflate user-reported #553 with controller-observed #524.
- Read-only local SQLite forensic inspection established 16 source.batch.v1 packet commands in sequence range 75790–75815 carrying the same historical materializer fingerprint a7e16d59ec4503047669ab68a0c9d68cc08803ef73fa0b00a60214febe9e2792. For sequence 75808 the original row is APPLIED/DURABLE, outcome SHA256 fb9b7e27977aeb8bae990c0abd41d5af6dc8e8c570734a4aa1cf297e048f2325. Current replay instead returned rejected_precondition / accepted_native_materializer_unavailable, with outcome SHA256 a720d8b288dde85213f667006c33acec6702c3fac5d407087f145826c60cf425; RecoveryJournal correctly refused to overwrite the previous exact durable receipt and raised JournalConflict.
- The a7e16d59… pin is not arbitrary: its exact source tree is historical commit 7d5f08296f21e6979d52e2d26379ecc68f50f316. That tree used graph resolver SHA256 be7866eddabf0d6f1eb9c089b30e7a2bdfac449d300ae8c2784fddd8a2574d0e; the current resolver changes graph merge/metadata semantics. The fix is an exact compatibility path: retain that resolver in source_graph_native_legacy.py, inject it only for the exact old packet pin, and require all historical lowering/support module SHA-256 pins plus the exact compatibility materializer SHA 5e2b56314f5438166d8629c26521378279c5b31551afcf7c08efa4df95a0b4ea. Unknown or modified pins remain fail-closed; all new packets use the current resolver. kaggle_target_launch.MODULES includes the legacy resolver in the immutable notebook bundle.
- Candidate code is local only in /home/dev/projects/rkb-materializer-rejection-targeted-wt, branch chatgpt/rkb-wss-restore-attachment-20261229, base HEAD 1e2820e4f1a0b876203cc63ba82b4c505a5c69da; it has not yet been committed, pushed, CI-verified remotely, merged or deployed. Focused five-module pytest run (packet-parallel, batch compiler, native worker wiring, deploy helper, native materializer) passed with exit 0; operation op_921eb89f83da1af242b50a9e. No local PG/SQLite durable receipts were changed, no accepted TEXT replayed, no new ingestion created, no cursor skipped, and no finalize sent.
- Remaining acceptance: commit/push candidate and require full Python 3.12/3.13 CI; verify the exact bundle inventory; deploy via the existing guarded release helper; run a fresh Kaggle session with the updated immutable bundle; confirm replay past sequence 75808 preserves original outcome SHAs and read_ready=true; verify existing ingestion IDs resume with new page-level TEXT APPLIED and durable SEM receipts. Incident stays OPEN until live import progress is demonstrated.

## 2026-12-29 22:24 UTC — preserve original parallel worker path for the a7 packet
- Source comparison against the exact historical commit `7d5f08296f21e6979d52e2d26379ecc68f50f316` confirmed that fingerprint `a7e16d59…` originally traversed the main `kaggle_source_batch.py` parallel packet worker; only older pins `58348699…` and `72a3dbab…` used `kaggle_source_batch_legacy.materialize_packet`. The first PR #1005 candidate incorrectly sent `a7…` to that serial fallback. Before merge, the dispatcher was corrected: only prior pins use the legacy fallback; `a7…` stays on the main worker, bypasses the changed-materializer rejection only under the exact historical gate, and instantiates `HistoricalGraphCompiler` to inject graph-v1 resolver. Parallel `encode_missing` and vector-reuse/install flow remain unchanged.
- The historical gate now also pins the exact main batch worker SHA256 `dd5be74834c7624f9d49704b8bd1e9da8a9c9ec2d7f27650adcb23869b0d50f1`, in addition to old graph resolver, materializer, lowering modules and source/contract dependencies. A test changes `kaggle_source_batch.py` bytes and verifies the a7 pin closes (fail-closed).
- Latest focused validation after that dispatcher correction: `tests/test_source_packet_parallel.py tests/test_source_batch_compiler.py` passed, 25 tests (job `job_6ae8d4dd1e9c0aea62ddff9e`, exit 0). This includes a historical-a7 regression proving the main parallel worker stays in use and uses the v1 resolver, and pin-gating across the exact batch-worker SHA. Pure graph resolver tests also passed earlier (7 passed, 2 skipped; job `job_4a0b221da51200c2d2ce8d44`).
- Broader 5-module rerun after final dispatcher changes could not finish: temp quota `EDQUOT` during temporary file creation in `test_native_source_worker_wiring` and `test_deploy_story_registry`, with cascading SQLite `disk I/O error`. No new semantic assertion failure was observed in those test setup failures. Keep the broader suite marked environment-blocked, not green.
- PR #1005 was opened with earlier commit `e68aa5044f5420052c731c86021e212361084c8a`; that PR head/CI is superseded by the pending follow-up commit that contains the corrected parallel routing and extra worker SHA pin. Do not merge the earlier head. No production deployment has been performed. Incident remains OPEN / SEV2.
