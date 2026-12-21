# Launcher import activity (local service API)

## Contract

The existing RKB HTTP process listens on **127.0.0.1:8000**. With the optional
`RKB_IMPORT_ACTIVITY_CONFIG` descriptor installed, a same-host Launcher calls:

```http
GET /internal/import/activity?ingestion_id=<canonical-UUID>
Authorization: Bearer <dedicated-service-token>
X-RKB-Service: launcher-import-watch
X-RKB-Service-Credential: <credential-UUID>
X-RKB-Service-Epoch: 1
```

With `?ingestion_id=<canonical-UUID>`, the successful response contains
**only** `title` (the saved human-readable title from the existing intake metadata), `state`, `next_action`, `last_operation_at` (UTC ISO-8601 or null
for pre-installation ingestions with no subsequent reader operation),
`total_pages` (physical page count from the verified original receipt, or null
when unavailable), `accepted_pages` (distinct physical pages with applied and
published TEXT receipts), `completed_pages` (those accepted pages with both
TEXT and SEM publication receipts), `semantic_pending_pages` (accepted TEXT
pages still missing their SEM publication receipt), and `next_cursor` (saved
numeric continuation or physical-page hint, otherwise null). A page accepted
as TEXT is not counted as complete until its SEM enrichment is also published;
`finalized / done` is returned only after the remaining physical, TEXT and SEM
gaps are resolved. `state` is one of `processing`,
`staged`, `finalized`, `failed`; `next_action` is `wait`,
`continue_pages`, `done`, or `blocker`. `next_cursor` remains a *hint*,
not a reader-order instruction.

With **no query parameters**, the same endpoint returns the owner-scoped inventory:
`{"books":[{"ingestion_id":"…","title":"…","state":"…","next_action":"…","last_operation_at":null,"total_pages":null,"accepted_pages":0,"completed_pages":0,"semantic_pending_pages":0,"next_cursor":null}]}`.
The list is restricted to the service credential's assigned owner and unfinished
control rows, ordered oldest activity first. Each entry is the same redacted
snapshot as the single-ingestion form plus its `ingestion_id`. The saved title is
included for human-readable Launcher prompts; no source text, page contents,
other-owner IDs or credentials are returned. The inventory
GET is read-only and does not update activity timestamps.

This is a local snapshot of existing SQLite control/progress rows and accepted
command receipts. **No Kaggle access, background wakeup, status reconciliation,
reading of book text, participant lookup or mutation happens on GET.** The
service credential pins one existing ingestion owner; the row's stored
`person_id` must match that scope **before** native state or stage data is read.
New books from the same assigned owner remain eligible without changing scope.
Locally ready ingestions report `staged / continue_pages` even if Kaggle is
cold; true pending/acquiring (or unfinished enrichment) stays
`processing / wait`. GET never starts Kaggle; a resumed reader's
`book_ingest(status)` triggers startup. The
last reader operation timestamp is updated on the existing ingestion control
row after authorized `book_pages` and `book_ingest` operations (all supported
commands, including status and stage). Background packet processing does not
extend the reader activity clock. Historical ingestions have a null timestamp
until their next authorized operation.

Access denied: HTTP 403 for missing/invalid/revoked credential, wrong principal,
wrong epoch, non-loopback client or a real ingestion belonging to another
owner (403 before snapshot). Invalid selector: 422. Unknown ingestion:
404. Local control unavailable: 503. All responses are no-store. HTTP error
bodies are fixed, without book text, URLs, user identifiers or credentials.

## Operator installation (not performed in PR)

1. On the **RKB host**, prepare an existing protected directory (0700).
   Select the **existing** owner UUID (`person_id` on the intended ingestion
   control row, matching the reviewed RKB owner identity); do not create or
   impersonate a new person. Create a 0600 JSON scope file containing exactly:
   ```json
   {"operation":"import_activity","owner_person_id":"<assigned-owner-UUID>"}
   ```
   The RKB operator then issues a *new technical* service identity using the
   existing encrypted OAuth authority (no owner OAuth token):
   ```sh
   python -m regional_knowledge.personal_auth_cli service issue \
     --service-id launcher-import-watch \
     --scope-file /PRIVATE/launcher-scope.json \
     --output /PRIVATE/launcher-service.json \
     --reason "Local Launcher ingestion inactivity watcher"
   ```
   Output contains a private token: never paste it into Slack, GitHub or a
   URL. It is **not** an end-user OAuth bearer. Existing service audit/list/revoke
   commands remain the only credential lifecycle.
2. From returned *metadata* (not the token) write a separate private 0600
   descriptor `/PRIVATE/launcher-import-activity.json`:
   ```json
   {"codec":"rkb.import-activity-reader.v1",
    "service_id":"launcher-import-watch",
    "service_credential_id":"<credential-UUID>",
    "service_credential_epoch":1}
   ```
   Set `RKB_IMPORT_ACTIVITY_CONFIG` to this absolute path in the existing
   RKB service configuration, and restart **only at the operator-approved
   installation boundary**. Leave unset to disable this route entirely.
3. Configure Launcher with `http://127.0.0.1:8000`, the issued private token
   and the matching metadata headers. Keep the file under owner-only
   permissions; no remote DNS, reverse proxy, OAuth relay or extra service.
   Verify an assigned ingestion returns 200 and an **existing foreign-owner**
   ingestion returns 403 with the same valid technical credential, without
   extending `last_operation_at` on either GET. Also deny missing/foreign
   credentials. Operator can revoke by credential ID and epoch
   using the existing `service revoke` command.
4. Launcher polls the owner-scoped inventory and per-task snapshots through
   the existing relay tick. Discovery may enqueue only `staged / continue_pages`
   with a non-null `last_operation_at` at least 60 minutes old. Pending/acquiring
   or unfinished enrichment stays `processing / wait`; a cold but locally
   resumable `staged / continue_pages` is eligible, and the resumed reader's
   `book_ingest(status)` triggers the existing startup path. GET never starts
   Kaggle; a resumed reader's
   `book_ingest(status)` triggers normal startup. Unknown outcomes remain unknown.

## Boundary and acceptance

Caller: local Launcher; receiver: existing RKB HTTP process; transport:
loopback HTTP GET. Principal: `launcher-import-watch`; scope:
`{"operation":"import_activity","owner_person_id":"<assigned-owner-UUID>"}`;
methods: GET only; target: an existing ingestion belonging to that assigned
owner (including subsequently started books). No idempotency/receipt lifecycle is needed for a read-only GET.
Database authority remains the current source intake control and accepted
packet journal. No second registry/table, tokens in query strings, new
provider dependencies, or public listener. Local CI is **not** live E2E
acceptance; Shkiper installs and verifies after RKB-Opus merges.

Reading-completion intent is not active worker work. When no command is pending
and all current packet enrichment is settled, the activity reader returns
`staged` / `continue_pages` even when `read_completion_requested` is set. This
allows the existing silent-reader handoff to resume ordinary `book_ingest(status)`,
which continues that same completion intent. This GET never finalizes a book or
changes its intent. Pending commands and unfinished enrichment still return
`processing` / `wait`.
