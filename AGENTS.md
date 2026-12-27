# Repository instructions

This repository contains public code, schemas, tests and documentation for Regional Knowledge Base. Never commit books, scans, extracted private corpus, private draft text, credentials, tokens, signed URLs or private runtime metadata.

## 🚨 KAGGLE ACCESS — REQUIRED RKB ROUTE (READ BEFORE ANY ACCESS CLAIM)

**RKB Kaggle access is already configured and has been live-verified. Do not report “Kaggle unavailable”, “no Kaggle access”, or a general authorization failure because one endpoint, connector, project, shell alias or SDK call failed. A denial from one surface is evidence about that exact call only.**

### Use this exact route

Call the existing DevCoveer tool `mcp__Codex_DevCoveer__kaggle_cli` with **`project="regional-knowledge-base"`** and the required `argv`. Do not choose an `events-bot*` project: DevCoveer routes those projects to the separate `richss777` account. The RKB project route selects the intended **`zigomaro`** profile and runs the official CLI in **`/home/dev/projects/regional-knowledge-base`**.

Known-good read-only first checks:

```javascript
await tools.mcp__Codex_DevCoveer__kaggle_cli({
  project: "regional-knowledge-base",
  argv: ["kernels", "status", "zigomaro/rkb-pg-opencode-lab"]
});

await tools.mcp__Codex_DevCoveer__kaggle_cli({
  project: "regional-knowledge-base",
  argv: ["kernels", "status", "zigomaro/rkb-vk-comments-monitor"]
});
```

The returned receipt must identify `project=regional-knowledge-base`, `profile=zigomaro`, `username=zigomaro`, and `cwd=/home/dev/projects/regional-knowledge-base`. On 2026-12-27 both commands succeeded with `exit_code=0` and returned `KernelWorkerStatus.COMPLETE`. This is direct proof that the existing RKB CLI route and these kernel status reads work; there was no Kaggle credential/account/ACL change. The installed executable is `/home/dev/.local/bin/kaggle`.

### Correct diagnostic sequence

1. **Start with the exact RKB project route above.** Do not use a different project's automatic profile routing, an ad-hoc shell, or an unrelated Kaggle connector.
2. **Read the tool receipt, not just stderr.** Record the returned project, profile, username, cwd, exact argv, exit code and exact API/CLI error. Check that the call actually ran in the RKB project as `zigomaro`.
3. **Use the official CLI's supported read commands** for the precise question: `kernels status`, `kernels pull`, `kernels output`, `kernels logs`, `kernels files`, and their documented `--help`. A kernel selector may be `owner/slug` or the version-qualified `owner/slug/version`; use the exact form shown by `kaggle kernels <command> --help`.
4. **Classify failures narrowly.** A `403` from `kernels.get`, a single SDK/MCP method, a wrong project/account, a wrapper argument rejection, or a failed nested-shell probe does NOT prove that Kaggle or the RKB account is unavailable. Try the already-supported RKB CLI/read surfaces and reconcile the exact endpoint and operation. Do not turn an untested or wrong route into an authorization incident.
5. **Only report an access blocker when the exact RKB route has actually been exercised and the specific required operation still fails.** State the exact command, project/profile/username, endpoint, exit/status, operation ID and observed error. Say “this exact operation was denied”; never generalize it to “Kaggle is unavailable” without evidence that the full required route is unavailable.

### Never use these as substitutes for the RKB route

- Do not use an `events-bot*` DevCoveer project for RKB work; it routes to `richss777`, not `zigomaro`.
- Do not probe aliases with nested `bash -ic`, `type -a kaggle_RKB`, or similar shell commands. A shell alias missing in a nested shell is not a Kaggle API/authentication result. Invoke the official CLI through `mcp__Codex_DevCoveer__kaggle_cli`.
- Do not treat catalogue/profile configuration alone as live access proof; conversely, do not treat one failed endpoint as global denial.
- Never print, copy into prompts, commit or expose Kaggle credentials/tokens. Do not switch account, refresh credentials, change ACL/OAuth or bypass the existing route to work around an endpoint error.

### Launch discipline

This access rule does **not** authorize a push by itself. For any write/run, continue using the existing RKB guarded build → source/metadata/input pin verification → official CLI dispatch → exact operation/version receipt → version-specific status/log/output readback path. Reconcile the exact current kernel/version/run before retrying; never duplicate an ACTIVE/UNKNOWN side effect, push a no-op, bypass a workspace-digest guard, or infer successful launch from a local build. Read-only status success proves access to that status operation, not that a changed Notebook was pushed or product acceptance passed.

## Mandatory Kaggle debugging skill

Before implementing or debugging this Kaggle redesign, install the complete [kaggle-warm-debugging skill](.agents/skills/kaggle-warm-debugging/SKILL.md) and read its SKILL.md, RKB profile and applicable references. Verified source pin: `2102f08478e532b44f2b0e0dfcba8fb11565ac63`. For Codex use `${CODEX_HOME:-$HOME/.codex}/skills/kaggle-warm-debugging`; other agents use their documented skill directory. Record actual source/install path/read evidence and do not claim discovery merely because files were copied. Follow the single handoff §0 if discovery is unavailable. The skill adds no runtime authorization or per-iteration approval requirement. Keep confirmed reusable lessons in the skill and project rules in its RKB profile/current handoff.

## Current implementation contract — 2026-10-21

Read the [owner alignment](docs/designs/rkb-owner-alignment-20261021.md) and [requirements/code audit](docs/reports/rkb-requirements-code-audit-20261021.md) together with the canonical handoff. The target is partially implemented, not fully accepted. Preserve legacy semantics and useful new PG/WSS code; do not mistake the 2 MiB/32-page text-only pilot for product limits. Before continuation select the physical worktree/HEAD; the default checkout may carry obsolete requirements.

Exactly one unresolved owner-personal original upload is allowed. A verified original releases that slot while its source research can remain unfinished alongside other verified sources. Ordinary start deduplicates a current intake without retiring or rewriting older inactive candidates; source-command UNKNOWN still retains its existing receipt and ordering constraints. The calling model reads the source; no mandatory backend native-text equality or full-book rendering when the client already exposes actual pages. Keep on-demand page access when needed. Source staging, final-input tokenization and document-vector installation belong in Kaggle; no persistent domain graph or document-vector roundtrip on Dev. Versioned Kaggle Dataset is primary persistence; Yandex is an independent weekly backup. Existing online S3-tail binding is not implicitly reauthorized as primary; until the replacement durability protocol is proven keep pending statuses and preserve existing accepted recovery records.

Use the single [implementation/debugging handoff](docs/prompts/rkb-scalable-kaggle-implementation-20261019.md), [architecture](docs/architecture.md) and [acceptance](docs/testing/rkb-scalable-kaggle-acceptance-20261019.md). They describe an approved target, not a deployed PostgreSQL/WSS system. Record actual source/runtime heads before implementation. Reports and testing-journal are dated evidence; retired prompts are not alternative deployment instructions.

- **Kaggle-only BGE is a hard boundary.** Query/document BGE inference runs only on the existing Kaggle worker through shared actor-scoped admission. Ephemeral QUERY and durable indexing jobs have distinct wire/recovery semantics. Agents must never install or start BGE weights, ONNX inference, a local model service or local fallback on DevCoveer. Repair the existing queue/controller instead. Keep the independent pinned BGE tokenizer, 1024 FP32 baseline and exact complete input limit 512 tokens unless the protected change gate is passed.
- Target corpus/search/graph/stories/cases storage is PostgreSQL/pgvector in Kaggle. E5 and Supabase retrieval/storage paths are retired in the target; preserve independently used Python consumers while removing E5. Do not run E5 backfills or resurrect old service instructions.
- DevCoveer retains stable MCP/auth, verified persons, request/dialog authority, fair admission, BgeQueue/controller, writer fences and a short control spool. One authenticated outbound notebook WSS reuses that authority; no public notebook listener, second dispatcher, new broker or separate queue framework.
- **Reuse the warmed owned run and keep its notebook slug stable.** Reconcile the current request/active owner before repeating its push. Archived run history is diagnostic and must not globally block ordinary development launches (owner clarification 2026-10-21). Bring up minimal control/HELLO before heavy install/restore/model load. Apply compatible SQL and stateless read-handler patches in place with exact loaded-version/readback; mutation semantics require drain/reconciliation and an ordered migration barrier. Do not reinstall dependencies, reload BGE or publish a Dataset for each small edit. Controlled process restart remains valid for incompatible context changes.
- **Import downtime is recovered immediately, without waiting for the owner** (owner 2026-11-06, after a 6-hour night stall). If readers accept no pages for 20 minutes outside the Launcher rest and a known recovery exists — controlled API/native restart, cold start, ordinary recovery of the retained spool — the operator performs it at once. Owner approval is required only for deleting or rewriting accepted data, credentials/ACL changes, spending and external publication. One failed attempt is a fact to analyse, not a new prohibition; an agent-made restriction that cites no owner message or document does not bind.
- A STOP/cancel acknowledgment, notebook deletion, child exit, lost socket or expired lease is not proof that compute stopped. Require capability-verified exact execution terminal evidence; Telegram authorization revocation is a separate session-use safeguard. Keep UNKNOWN and capacity ownership visible. Controller declares required outputs before work; manifest presence and provider COMPLETE alone do not prove completeness.
- SQL fixture work may use a small isolated PG17/pgvector/PostGIS instance on Dev/CI within measured resource/deadline/cleanup budgets, with no BGE/E5. Immutable test-fixture generations cannot receive real GEO/accepted/Saved data or product routing/grants. Real data keeps recovery guarantees during development. Replay schema/function/executor transitions and commands in original order, never old commands through the latest functions by default.
- **Final accepted/saved requires remote durability.** Local receive is pending. Persist exact accepted inputs/model results/resolved commands, IDs, logical times, preconditions and provider intents/receipts; replay never reruns an accepted model choice. Raw spool defaults to 4 h / 512 MiB; active/UNKNOWN and compact receipts have separate reference-aware retention. Weekly backup does not justify losing several hours of confirmed work; distinguish Dataset-persisted state from newer pending work.
- Verify snapshot bytes, versions, internal cursor, restore and SQL/dense readiness before pointer promotion. Fence stale executors at external effects/delivery/pointer CAS; already accepted old-generation commands remain replayable. Read-only search does not wait for a cloud journal write.
- **Only GEO content migrates.** Transfer historical/cartographic layers, geometry/CRS/GCP/temporal/toponym identities and minimal GEO provenance. Do not transfer old books/chunks/vectors/stories/drafts/contributions/cases/non-GEO facts. Reimport books through MCP. Infrastructure identity/grants/config/secrets are not corpus migration and must not be reset. Preserve all product capabilities for new data. See [cutover](docs/migrations/rkb-layers-only-cutover-20261019.md).
- Source facts, dates/calendars, observations, people/organizations, geography and disagreements exist without mandatory Story. Fresh import/accepted-source extraction use one bounded research workflow and atomic activation/frontier.
- A user-facing story contains a saved **existing Variant.body** plus exact default reference, normally 2–6 connected sentences; title/summary/interest assessment never substitute for it. Sufficient episodes must save and read back body during import. Facts-only/needs-context remains explicit. No invented motives, causality, dialogue or forced drama; private drafts stay private; publication approval is separate from reading.
- Execute each search end to end beside BGE/PostgreSQL in Kaggle; return bounded evidence, never round-trip a query vector through Dev. Ready reads do not wait for batch fill, fsync or ordinary telemetry. Current auth/withdrawal and read-your-writes fences still apply.
- Python is the initial thin orchestration baseline over native PG/PyTorch. Go/Rust binaries are possible but conditional component replacements: include IPC/ABI/lifecycle costs and demonstrate latency/resource or reproducible reliability benefit. No mandatory rewrite, extra proxy/authority/model, runtime compilation or implicit inference-space change.
- Use server-side indexes/bounded SQL for source/story/catalog/entity/GEO retrieval. No full-corpus Python scope enumeration or cosine sort. Maintain projections incrementally, autovacuum/targeted ANALYZE; no scheduled whole-corpus reembedding/REINDEX without measured reason.

## File transfer and temporary resources

Use handoff §§5.5–5.6: control/auth stays on Dev, supported bulk bytes move directly between client hosting/storage and Kaggle. Keep existing top-level fileParams and real ImageContent. Distinguish expiring client refs from controller-issued tickets; do not assume arbitrary client PUT. Verify immutable attempt-specific uploads before binding. Keep tickets/private data out of source/logs/committed outputs. Temporary Dataset cleanup shares the lease/ref guard, waits for actual consumers/UNKNOWN and confirms exact native absence; TTL/delete ACK is insufficient. Preserve existing suitable MCP methods with truthful hints and server authorization; never bypass a denied action or invent server knowledge of client-side refusal.


## External book URLs: canonical registration route

For a fresh public website source supplied as a direct HTTPS PDF/DjVu URL, use the existing owner MCP path in [the book-registration how-to](docs/operations/owner-book-registration-howto.md) §1: call `book_ingest(start, source_url=..., metadata=...)`. The existing Kaggle-native intake downloads the file and archives it in the private Telegram originals topic through the leased Telethon client. That is one normal flow: **do not** send the file manually, route it through VibePublish, download it on DevCoveer, or add `telegram_original` for a new external URL. Use `telegram_original` only when the original already exists as an exact Telegram message (§2 of the how-to).

Keep the returned `ingestion_id` and `document_id`; check `source_archive_status` and resume with `book_ingest(status)` on the same identity. `source_archive_status=verified` plus `state=staged` means the original is registered and in Telegram; it does not mean the book's pages have already been imported. When a direct file URL is already supplied, do not rediscover the workflow or search for another uploader.

## Authorization and channels

All private reads and all writes are server-authorized. Model annotations and supplied actor IDs do not grant rights. Resolve provider+tenant+subject to one canonical person. Expert weight is not a capability. Import/reprocess and participant administration remain owner personal-route actions; delegated bots cannot impersonate owner.

Accepted active book text and bibliography are searchable without per-book owner filtering. **Illustrations are public to everyone. Stripe quote/page scan proof requires owner or verified demo/expert/local_historian with current scan_proof_read and matching scope/audience.** Full PDF/DjVu and private drafts remain independently restricted. Artifact class comes from trusted source geometry/purpose, not a caller label. Recheck withdrawal/current grants on cache hits and delayed outputs; shared channels do not union personal rights. Do not invent legal public-domain verification from this product access policy.

Keep the MCP surface small. Live exposes only knowledge_search; full profile retains search/fetch and goal-oriented operation groups. Dot and Mira are independent intelligent clients of the same fast tools. Mira in Projects Hub uses the existing live-interaction runtime and a real typed RKB provider: ephemeral reads have deadline/generation/freshness and async telemetry; accepted research/mutations retain durable request/result/ACK. Preserve PH input-utterance recovery and explicit evidence context gaps after restart. No second voice app, IAM or user scheduler. Supported clients need real non-owner verification.

Supabase is not an OAuth authority. Use application resource-bound tokens/verified identities and transaction-scoped actor context; never derive auth defaults from KB_SUPABASE_URL, Supabase JWKS/auth.uid(), or forward a user's bearer to another MCP.

## Same-host integrations

Follow the [DevCoveer interservice policy](https://github.com/onedayonemasterpiece/codex-devcoveer-mcp/blob/main/docs/operations/local-service-connections.md) and [integration skill](https://github.com/onedayonemasterpiece/codex-devcoveer-mcp/blob/main/skills/devserver-interservice/SKILL.md). Same-host RKB↔Street Story/VibePublish calls use loopback/Unix socket and a dedicated target-scoped technical identity. No owner impersonation, browser OAuth, public detour or new proxy. Kaggle is another host and uses authenticated TLS/scoped tasks, never DevCoveer's loopback address as if local.

Street Story owns physical POI identity; Regional Cartography owns map interpretation/geometry; RKB owns source evidence/historical entities/independent disagreement cases. Do not copy their complete databases or create competing authority. Target RKB archive upload and download go directly through Telethon in Kaggle, without VibePublish or Dev byte proxy. Telegram media success is an accessible expected photo/document at its registered locator, without custom download/hash comparison. Retain stable operation identities and unknown-send handling. Separately authorized VK/publication integrations are not removed by this archive change; snapshot/code/command integrity remains independent.

## Illustration pipeline

Before modifying figures, image linkage, proof rendering or archives read [illustration-pipeline.md](docs/operations/illustration-pipeline.md). Preserve one source→figure→evidence→crop→mirror chain, exact geometry/caption relations, labelled model observations, source/page/figure identity, photo with optional high-resolution document, actual model-visible pixels, correct MIME and per-item partial results. Do not impose Telegram rendition hash equality or a second full media download. A model evaluates relevant chunk-linked images visually; captions alone are not pixels. A nearby paragraph is not proof of an image association. Purpose-scoped renderer access allows authorized proof without granting the user a whole original. Pin localization inputs until terminal callbacks; stale render hashes require relocalization.

## Protected gates

`.devcoveer/requirements.json` is the protected product contract. Preserve its nine stable IDs and quantitative mass-ingestion, capacity, dense-quality, latency and source-fidelity gates; [readiness](docs/mass-ingestion-readiness.md) is the companion. Any intentional change requires typed requirements_update with explicit owner intent. Green unit tests or vector counts are not product acceptance. Behavior changes need focused meaningful tests and matching docs; docs-only normalization does not imply deployment, import, ACL mutation or live performance PASS.
