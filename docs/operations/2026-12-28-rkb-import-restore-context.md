# RKB import repair — Restore Context / Handoff

Read this before continuing the import repair. This is the durable state pointer, not a claim that the incident is resolved.

## CURRENT AUTHORITATIVE SNAPSHOT — 2026-12-29
This block supersedes older HEAD, PR, CI and production-status snapshots in the historical sections below.

- Physical checkout: `/home/dev/projects/rkb-original-page-deadline-wt2`; branch: `chatgpt/rkb-import-eof-and-page-diagnostics-20261228`; local HEAD and remote PR #995 head: `89a520fe167808630de2d3aaae2f9a153ad77616`. This is the same checkout; do not create another worktree or invoke Codex/OpenCode agents.
- `main` is `b511a4617f79e496f6acb1e042e40a618608564b`; PR #992 and #994 are merged. PR #995 is open and mergeable, currently 7 remote files. CI run `52415300537` completed successfully on its remote head `89a520fe…`: Python 3.12 `4639 passed, 42 skipped, 5 warnings`; Python 3.13 `4639 passed, 42 skipped, 5 warnings`. Launch-envelope check `52415300541` also succeeded. This green CI does not include the four newer local writer-generation drain refinements below.
- Four additional tracked local edits are currently unstaged and not yet on the PR head: `src/regional_knowledge/bge_admission.py`, `src/regional_knowledge/bge_queue.py`, `tests/test_bge_admission.py`, `tests/test_bge_queue.py`. They refine dispatch to count only pending source commands bound to the current non-retired `writer_generation`; during `draining`, only that exact writer's command may settle. Ordinary search/read stays blocked. Preserve these files and inspect diffs before any further staging or checkout operation.
- Forty-one untracked diagnostics/runtime artifacts are present, including `.devcoveer/runtime-tmp/kaggle-inspect-20261228/`; preserve them. Do not clean/reset/stash or include untracked diagnostics in the PR.
- Local regression suite on the current worktree passed: 8 modules (`test_bge_queue`, `test_bge_shared_channel`, `test_bge_admission`, `test_kaggle_source_commands`, `test_bge_wss_worker`, `test_bge_controller`, `test_kaggle_cold_demand`, `test_kaggle_dataset_checkpoint`), exit 0, 90.568 s; one Starlette/AnyIO deprecation warning. Run with `PYTHONPATH=src`.
- Last live host check: MCP PID 3325355 and BGE controller PID 3325359 are active, zero restarts, both still use release `cd3ca9ab338b9615aaefe22e16acfac4f013b54c`. Production is NOT fixed/deployed. No authenticated same-run WSS warm-handler adapter or managed artifact operator is registered; no loaded-handler SHA readback, stage/activate ACK, guarded MCP rollout, or live accepted-chunk fetch is possible through current host tools.
- Last measured queue/progress evidence remains: 31 pending current-run `source_history` recovery phases + 7 pending `source_command` rows, all unclaimed/attempt 0; owner and job identity match current run; heartbeat ACKs but no observed RESOURCE_STATE/resource reconciliation/compute dispatch. Last 600-second window had 0 TEXT batches/pages and 0 productive streams. Dataset version/base 1214/sequence 75790 versus SQLite 76581; 8 seed entries pending. Native snapshot operations remain `pending` before upload-ticket/`upload_required`; exact cause still UNKNOWN.
- Incident `inc_1f6a2a96d6532556259f36a1` remains OPEN / SEV2. Do not replay accepted TEXT, create a replacement ingestion, skip cursors, or finalize. Production acceptance still requires the resource-state/dispatch stall to clear, durable checkpoint settlement, exact existing ingestion TEXT/SEM receipts, deployed SHA/PID verification, and sustained productive stream/page progress.

## Objective
Restore reliable native original-page reads, correct TEXT packet acceptance and independent SEM completion for mass book imports, then deploy the verified fix to production. Final acceptance requires sustained 22 productive streams (11 desktop/Маяк + 11 fregat/Фрегат) and authoritative page-level APPLIED/SEM receipts.

## Exact workspace
- Project binding: `regional-knowledge-base`
- Tool-addressable checkout: `rkb-original-page-deadline-wt2`
- Physical path: `/home/dev/projects/rkb-original-page-deadline-wt2`
- Branch: `chatgpt/rkb-import-eof-and-page-diagnostics-20261228`
- HEAD: `39f1c2b951866c8117b7718d82ed5658d7a78c68`
- Last observed tracked digest: `0cd67cf6b7acd2f172d9cb493251c18246b2b5f49dc7c5fe223416c685b6f8b8` (refresh with `git_state` before any guarded write; subsequent handoff edits change this digest).
- PR #992 remote head is `39f1c2b951866c8117b7718d82ed5658d7a78c68`; it includes the WSS validation assertion correction. GitHub CI run `52400992444` completed successfully on Python 3.12 and 3.13 (each 4633 passed, 42 skipped, 5 warnings). The current uncommitted follow-up intended for the same PR includes `kaggle_source_read.py`, `projects_hub_reader.py`, `test_kaggle_source_read.py`, `test_projects_hub_reader.py`, and `docs/operations/accepted-chunk-read.md`; these changes preserve the WSS protocol error contract and align optional Projects Hub page-fetch timeout with the shared 10-second budget. The unrelated checkpoint experiment (`kaggle_dataset_checkpoint.py` and its test) remains excluded. Numerous untracked diagnostics/runtime artifacts are retained and must not be deleted.

## Current truth
- Incident `inc_1f6a2a96d6532556259f36a1` is OPEN SEV2. Do not close.
- Related `inc_5f4e10379e99c863e550f9d6` (RKB MCP OOM during mass import/read load) is also OPEN.
- Production release `cd3ca9ab338b9615aaefe22e16acfac4f013b54c` is deployed (PR #991); exact physical EOF returned `source_eof=true` in production. It does not contain the accepted-chunk fetch timeout repair below, and it did not establish mass-import resolution.
- Accepted-chunk fetch fix is committed in PR #992 (`https://github.com/onedayonemasterpiece/regional-knowledge-base/pull/992`), not merged. The first CI attempt at f984 failed only the WSS error-message assertion; its correction is committed in 39f1. CI run `52400992444` passed fully on Python 3.12 and 3.13 (each 4633 passed, 42 skipped, 5 warnings). The Projects Hub/WSS schema normalization follow-up is still uncommitted in this worktree. Not deployed to MCP; no live warm-handler activation/readback yet.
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
- Expanded local non-PDF suite after the Projects Hub/WSS follow-up: **219 passed, 6 deselected**, exit 0, 79.16 s. It includes the full Projects Hub reader and WSS worker suites. Six deselected are four PDF-cold and two PDF-render cases requiring local `pymupdf`; these PDF tests subsequently passed in full GitHub CI on Python 3.12 and 3.13 (4633 passed each). The follow-up source/test edits are still uncommitted and not deployed.
- Existing warm read-handler mechanism is the intended Kaggle update route: inspect current `read_handler_status`; build a source-reviewed `build_warm_read_handler.py` artifact from merged SHA; use same-run authenticated WSS stage/activate/readback; then deploy MCP side through guarded release. Do not push a new notebook or restart the BGE worker as a shortcut.
- Continue exact ingestion `d09145d6-2a4d-4e80-bcc9-828325e8b99c` only after a live fetch returns accepted chunks and exact `region_id/page_id/start/end` provenance. The source has already been archived/verified; never transcribe from web search, replay accepted TEXT or finalize before every SEM suffix is closed.


## Production WSS rollout authority — blocking adapter (2026-12-28 22:45 UTC)
- Host inventory currently exposes registered services `mcp` and `bge_controller`, log `bge_controller`, no registered `runtimes`, and only one runtime file: `import_activity_reader`. Host files are `import_activity_descriptor`, `import_activity_reader`, and `mcp_service_env`. There is no registered warm read-handler status client/adapter/profile.
- `regional-knowledge-base.service` active PID 3325355 and `regional-knowledge-bge-controller.service` active PID 3325359 both use immutable production release `cd3ca9ab338b9615aaefe22e16acfac4f013b54c`. MCP environment reports `RKB_PROJECTS_HUB_READER_CONFIG=null`; optional Projects Hub is not configured in current production, although its code path is corrected and tested for any enabled deployment.
- Runbook `docs/operations/rkb-warm-handler-a2-20261021.md` specifies same-run authenticated `RecoveryPhaseDispatch.read_handler_status(binding)` and requires a trusted operator `client_factory` for `verify_kaggle_warm_debug.py`. Repository search finds no configured client factory or registered profile. Kaggle CLI can only attest kernel RUNNING; it cannot attest resident handler SHA/generation.
- Do not merge/deploy this timeout fix into production and call it accepted until a trusted adapter to the already-existing authenticated WSS owner is available: fresh loaded SHA/generation readback → stage/activate reviewed warm bundle with existing durable ACK → fresh SHA/generation readback → guarded MCP release → live accepted-chunk fetch readback. Do not invent a second WSS socket, public code-upload endpoint, notebook run/restart or authority bypass.
- CI run `52400992444` at remote head `39f1c2b951866c8117b7718d82ed5658d7a78c68` completed successfully: Python 3.12 and Python 3.13 each reported 4633 passed, 42 skipped, 5 warnings; metadata and launch-envelope run `52400992512` succeeded. Local expanded non-PDF suite is 219 passed, 6 PyMuPDF-dependent cases deselected; full dependency-backed CI covered those PDF cases.
- Current HEAD is `39f1c2b951866c8117b7718d82ed5658d7a78c68`, tracked digest at 22:45 UTC was `a199d70c4d86ed9a35d39c3f6d76290d1fc20c9848f6612e70ad06df78c83ee6`. Dirty intended PR follow-up files: `docs/incidents/2026-12-28-rkb-book-import-red-incident.md`, `docs/operations/2026-12-28-rkb-import-restore-context.md`, `docs/operations/2026-12-28-rkb-import-worklog.md`, `docs/operations/accepted-chunk-read.md`, `src/regional_knowledge/kaggle_source_read.py`, `src/regional_knowledge/projects_hub_reader.py`, `tests/test_kaggle_source_read.py`, `tests/test_projects_hub_reader.py`. Exclude unrelated `kaggle_dataset_checkpoint.py`, `test_kaggle_dataset_checkpoint.py` and all untracked diagnostics/runtime artifacts.
## Last known focused test evidence
- Historical workstream checks: `tests/test_bge_admission.py` 38/38, `tests/test_bge_wss_worker.py` 25/25, `tests/test_kaggle_original_intake.py` 22/22.
- Accepted-chunk deadline repair plus Projects Hub/WSS follow-up: **219 passed, 6 deselected**, exit 0, 79.16s in the expanded non-PDF local suite. Six deselected are four cold-PDF and two warm-PDF render variants requiring local `pymupdf`; full GitHub CI remains the dependency-backed gate.
- The earlier combined importer/controller run was interrupted; no green claim for that old broad run.

## Restore update — 2026-12-29
- Continue only in `/home/dev/projects/rkb-original-page-deadline-wt2`, branch `chatgpt/rkb-import-eof-and-page-diagnostics-20261228`. The branch was safely fast-forwarded to `f9e701ecfb995c0954a4443c87670995bf07ef0c`; current `main` is `b511a4617f79e496f6acb1e042e40a618608564b`. Never create another worktree or launch Codex/OpenCode agents.
- Current pre-commit tracked workspace digest after the local queue edits: `aae03edff0e110293cec96e7021683a46370602cf65c673cd07f826a197222d9`. Preserve the four unstaged tracked files: `src/regional_knowledge/bge_queue.py`, `tests/test_bge_queue.py`, `src/regional_knowledge/kaggle_dataset_checkpoint.py`, `tests/test_kaggle_dataset_checkpoint.py`. Preserve all existing untracked diagnostics and runtime artifacts; do not reset/clean/stash them.
- Local code hashes: `bge_queue.py=596a85a7810389a7901d0a87a53d37e2581284d5fdbfbbf54d58ea2fc49706c7`; `test_bge_queue.py=277be78ce6f400664f5690b4e5a447cf2d4689fe11333499e3db952e81158d06`; `kaggle_dataset_checkpoint.py=899a1d2098927fc853c7679a81894265b68a242549c15918fd7ed08c549dce05`; `test_kaggle_dataset_checkpoint.py=d860eb4f22b5f46dbb77fdca597c2f958949086b6205e10141a51e2512cb2f2c`.
- PRs #992 and #994 are both merged. Latest main SHA: `b511a4617f79e496f6acb1e042e40a618608564b`; full CI run `52408674256` passed on Python 3.12/3.13 (4634 passed, 42 skipped, 5 warnings per interpreter).
- Local targeted and expanded verification: combined `tests/test_bge_queue.py tests/test_kaggle_dataset_checkpoint.py -q` passed; six-module suite `tests/test_bge_queue.py tests/test_bge_shared_channel.py tests/test_bge_wss_worker.py tests/test_bge_controller.py tests/test_kaggle_cold_demand.py tests/test_kaggle_dataset_checkpoint.py -q` passed (exit 0; 72.8s). Run with `PYTHONPATH=src`. No remote CI exists yet for these local dirty changes.
- New queue behavior: pending/claimed `source_command` and current-run `maintenance:<run_id>` `recovery_phase` jobs now fence idle drain, idle expiry, scheduled rotation, planned drain and STOP. Hard maximum runtime and heartbeat-loss expiry remain effective. Regression test covers both kinds.
- Production remains old release `cd3ca9ab338b9615aaefe22e16acfac4f013b54c` on MCP/BGE services. The same-run WSS warm-handler adapter/operator profile is still absent; exact warm loaded-SHA/generation readback, stage/activate ACK and guarded MCP deploy remain blocked. Do not use Kaggle CLI RUNNING as substitute, and do not restart/replace the current worker.
- Production queue state at the last authoritative read: 31 pending `source_history` recovery phases + 7 pending source commands, all unclaimed/attempt 0; resource owner and all job identities matched current run. Logs had heartbeats, but no observed RESOURCE_STATE/resource reconciliation/compute dispatch. This is still unresolved, not proven fixed.
- Production progress: last measured 600s window had 0 TEXT batches/pages and 0 productive streams. Dataset version 1214/base sequence 75790 vs SQLite sequence 76581; 8 seed records pending; native snapshots still pending before upload ticket. Keep all import state intact; no replay/restage/new ingestion/finalize.
- Next: publish the four local code/test changes via this existing branch only; require full remote Python 3.12/3.13 CI; continue read-only investigation of missing resource-state/dispatch ACK and native capture; deploy only through the documented authenticated same-run warm-handler path; verify service SHA/PIDs and 10-minute/longer productive page deltas.
