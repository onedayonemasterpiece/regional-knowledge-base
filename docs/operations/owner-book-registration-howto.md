# Owner how-to: register a book from an external URL or Telegram original

This is the canonical operator path for adding one source to Regional Knowledge Base (RKB) through the owner MCP profile. It covers both fresh external file URLs and originals already present in the private Telegram archive. Both use the existing Kaggle original-intake and the same RKB importer; this guide does not create a second uploader, sender or queue. The main [ingestion contract](../ingestion.md) describes the later page-reading and source-staging workflow.

## 1. Start from a direct file URL on a website

**Use this path first whenever the source is available as a direct public PDF/DjVu URL.** A website does not need its own special importer, and the original does not need to be sent to Telegram manually.

Call the existing owner MCP tool `book_ingest` once, with `command="start"`, the direct link in the top-level `source_url`, and the verified bibliographic metadata:

```json
{
  "command": "start",
  "source_url": "https://repository.example.org/files/dissertation.pdf",
  "metadata": {
    "title": "Verified title from the document",
    "authors": ["Verified author"],
    "publication_year": 2016,
    "language": "de",
    "duplicate_policy": "reuse"
  }
}
```

Omit an author, year or language that is not known; do not invent bibliographic facts. The owner route does not need a per-book `public_rights` declaration. File accessibility is not a licence to republish the work.

### What the single start does

1. MCP passes the URL and metadata to the existing Kaggle-native original intake.
2. Kaggle downloads the original directly, with the existing public-HTTPS and bounded-transfer checks. DevCoveer does not download or proxy the book bytes.
3. The same intake sends the retained original as a document to the configured private Telegram originals topic (topic 2) through the existing leased Telethon client. It records the Telegram locator and confirms that the document is present.
4. RKB returns the server-assigned `ingestion_id` and `document_id`; no IDs are to be invented or supplied by the caller.

Do not add `telegram_original` for this new external source. That parameter is only for a document that is **already present** in Telegram; see §2. Do not route the file through VibePublish, a Dev-side download, a manual Telegram upload or a second sender.

### Link requirements

- Pass a direct public `https://` URL that returns the file itself. A catalogue/landing/reader page is not the file URL.
- Redirects are not followed. If a repository page is supplied instead of a direct link, resolve its actual PDF/DjVu download URL once, then call `book_ingest` with that URL.
- A direct URL already supplied in the task should be used as-is; do not start a new web search or devise another transport.
- Keep the exact URL stable for a resume. The URL is part of the server-generated file identity; changing a signed query string or other URL characters can create a different intake identity.

### How to read the result

- `source_archive_status: "verified"` means the original archive step completed and the document is present at its registered Telegram locator.
- `state: "staged"` with `next_action: "continue_pages"` means **registration is complete and the original is ready for page reading**. It does not mean that the pages have already been read, staged as semantic passages or fully imported.
- `state: "processing"` or `source_archive_status: "pending"` means the intake is not yet confirmed. Call `book_ingest(status, ingestion_id)` using the returned ID. Do not issue another start, change metadata or invent a second identity to get around a pending result.
- If the task asks only to register the original, stop after the verified archive result. If it asks to import the book's contents, continue through the existing `book_pages` and `book_ingest(stage)` workflow in [the ingestion contract](../ingestion.md).

For a batch, process each source with `duplicate_policy: "reuse"`, retain each returned identity and status, and let RKB decide whether the same source is already registered. Do not equate archive verification with completed reading or indexing.

## 2. Resolve the exact Telegram source

For an internal link of the form:

```text
https://t.me/c/4368830579/2/564
```

use the exact Telegram locator:

- `chat_id = -1004368830579`
- `topic_id = 2`
- `message_id = 564`

The message ID is the final path component. Preserve the exact message ID; do not substitute a nearby post, a forwarded copy, a filename, a VibePublish asset ID or a guessed document ID. The owner-authorized RKB reader fetches the source original directly through its configured Telegram connection.

Do not pass Telegram session data, API hashes, tokens, cookies, signed download URLs, local paths or file bytes. The ordinary owner-personal `book_ingest(start)` route is sufficient; do not add a per-book `public_rights` declaration to this ordinary owner import.

## 3. Start with the minimum required bibliographic metadata

A start with only `duplicate_policy` was rejected by the live RKB profile with:

```text
new_small_source_metadata_required
```

This is a metadata-validation error, distinct from the separate active-control capacity guard described in §5. It does not by itself prove a capacity problem. The following minimum metadata shape was accepted in the live owner profile:

```json
{
  "command": "start",
  "metadata": {
    "title": "Временное обозначение: источник Telegram 564 (название требует сверки по титульному листу)",
    "authors": [],
    "language": "unknown",
    "duplicate_policy": "reuse"
  },
  "telegram_original": {
    "chat_id": -1004368830579,
    "topic_id": 2,
    "message_id": 564
  }
}
```

Prefer a verified bibliographic title, author list and language when they are already known. Do not invent a year, publisher, author or title from a Telegram filename. If the title is not yet known, use a clearly provisional title that identifies the Telegram message and says that the title requires verification. The provisional phrase is an intake placeholder, **not** a bibliographic title to leave in the catalogue.

Use `duplicate_policy: "reuse"` for ordinary registration. Do not request `new_revision` merely to get past a duplicate response. A new revision is a deliberate source-reprocessing decision, not a routine retry.

## 4. Verify the registration result and retain its identity

Save the returned `ingestion_id` and `document_id`. Check the returned state, `source_archive_status`, `next_action` and warnings.

- A returned ingestion/document identity means the RKB intake was created or an existing intake was reused. It does not mean the whole book has been read or indexed.
- `source_archive_status: "verified"` confirms the original-source archive step reported by RKB. It does not certify bibliographic accuracy, text coverage, semantic completeness or Dataset persistence.
- When the service identifies an existing intake, keep that returned identity. Do not start a second import for the same source just because the Telegram caption is blank or stale.
- If the command is `processing`, pending or unknown, resume/check the same operation and identity according to the returned instruction. Do not issue another `start` with a different key or guess that the first attempt failed.

Use `book_ingest(status, ingestion_id)` as the operational status source. Telegram caption marks are useful projections but can lag; they are not a replacement for the RKB status receipt.

## 5. Check the original title page before leaving provisional metadata

After start, request the first actual page using the returned ingestion ID:

```json
{
  "ingestion_id": "RETURNED_INGESTION_ID",
  "cursor": "0",
  "batch_size": 1
}
```

Review the returned page image. The native text is a draft aid, not a substitute for the visible source. The first page may be a cover rather than the formal title/imprint page; continue to the title or imprint page when needed to establish title, author/editor, publisher and year. Do not guess missing fields. External bibliographical confirmation may supplement the source, but it must be identifiable as external confirmation rather than something printed on the page.

Correct provisional or wrong descriptive metadata using the same ingestion, with a separate metadata-only stage:

```json
{
  "command": "stage",
  "ingestion_id": "RETURNED_INGESTION_ID",
  "metadata": {
    "catalog_update": {
      "expected_revision": 1,
      "title": "Verified bibliographic title",
      "authors": ["Verified author"],
      "publication_year": 2022,
      "language": "Russian"
    }
  }
}
```

Use only observed/verified fields. Omit an unverified year or author rather than filling it speculatively. For an existing catalogue record, use the actual current revision supplied by the relevant read/contract, not an assumed revision. Keep this update separate from `pages`, `chunks`, `source_import` or source replacement: a descriptive correction does not require re-importing the original.

Then call `book_ingest(status)` for that same ingestion and confirm that the correction was applied. A command accepted/processing response is not by itself proof that the catalogue update is durable.

## 6. What “registered” means in this workflow

For an owner request limited to registration, stop after:

1. an existing or newly created RKB intake identity has been confirmed;
2. the exact original locator/source archive result has been checked;
3. the bibliographic title and known author/year/language fields have been checked against the source and corrected where necessary.

Do **not** read and stage the entire book, build all semantic passages, run story extraction, finalize the reading or claim full-text search readiness unless that is separately requested. Those are later import/research steps documented in [ingestion](../ingestion.md).

For a batch of Telegram links, process each exact message independently with `reuse`, keep a small receipt table (`message_id`, returned `ingestion_id`, `document_id`, verified title, duplicate/reuse outcome, source-archive status), and do not infer duplicates from adjacent message numbers. Two adjacent messages may be different editions/books; two different message IDs may also carry the same original. Let the RKB identity/deduplication result decide whether an existing intake is reused, then verify the bibliographic record.

### Bounded active import controls — do not open an unbounded registration queue

The native importer enforces a real control budget: at most **32 unsettled intake rows** and **8 MiB** of combined control metadata. The budget counts rows whose phase is neither `finalized` nor `failed`; it measures the stored metadata, rights, stage, research and semantic JSON plus a per-row overhead. The implementation is in [`kaggle_importer.py`](../../src/regional_knowledge/kaggle_importer.py#L53-L59) and [the budget check](../../src/regional_knowledge/kaggle_importer.py#L293-L302).

Important distinctions:

- `source_archive_status: "verified"` releases the original-upload slot, but **does not** make an intake control row terminal. A `staged` book still consumes the active control budget.
- A descriptive `catalog_update` corrects metadata but does not finalize the import or release its control row.
- Terminal control identities and receipts are retained; they are not deleted to make room. Only a genuinely `finalized` or `failed` intake stops consuming the active row/byte budget.
- When `book_ingest(start)` returns `small_import_control_capacity`, stop opening new intakes. The structured response now reports `active_rows`, `active_bytes`, both maxima, remaining budget and `row_limit_exceeded` / `byte_limit_exceeded`; use those flags rather than guessing. Older deployed versions may still return only the reason, so absent diagnostic fields mean UNKNOWN, not zero usage.
- The budget check runs inside the start transaction, after the candidate intake row has been inserted but before commit. Therefore the refused candidate is included in `active_rows`/`active_bytes` reported for that failed start (for example 33 rows against a maximum of 32); the transaction then rolls it back. The durable table remains at the previously accepted 32 rows. Do not interpret that one extra diagnostic row as a saved or resumable intake.
- Do not call `finalize` on an incompletely read book, mark a healthy import failed, delete controls, or start a second intake for the same source just to free capacity. Resume the proper existing import workflow, or leave the new Telegram message pending until genuine capacity is available.

Therefore a batch of links is processed in bounded waves, not by opening every book and leaving all of them at `staged`. A successful source archive is not the same as a completed intake. If the owner’s task is registration-only, report the exact number accepted and stop at the capacity response rather than pretending that more books were registered.

### Choose the source kind before start

`metadata.catalog.kind` is a structural intake classification (`book`, `journal_issue` or `article`), while `catalog.form` describes what the source physically is. In the current native `kaggle_source` start path, only a root `kind="book"` is accepted; a start that supplies `journal_issue`, `article`, `parent_id` or `region_ids` is rejected as `target_source_components_unavailable`. Do not assume that the broader metadata schema means those root/component workflows are enabled in this profile.

For a standalone source fragment with no verified parent issue, retain the root `book` record identity and label its actual form, for example `catalog.form="Two-page source excerpt"`. This does **not** claim it is a complete monograph or a whole journal issue; the title and annotation must say what the source actually contains. Use `kind="article"` only when there is an existing accepted `journal_issue` parent and the article’s exact accepted region boundaries are registered through the component path. Do not invent a parent issue or convert a fragment into an article just to change its label.

The metadata-only `catalog_update` path rejects a change of kind with `catalog_update_catalog_kind_requires_registration`; it corrects descriptive fields, not source identity or component registration. If an intake was opened under the wrong structural kind, record the mismatch honestly; do not try to repair it with `catalog_update` or create a duplicate intake. Use the supported component-registration/correction route or escalate the required reclassification.

## 7. Safe catalogue metadata audit

A catalogue audit is a read/compare/correct task, not a re-import:

- Find a record by the exact or distinctive title and author using the currently available owner-profile lookup (`book_find`).
- Compare title, subtitle, author/editor attribution, year, language and the distinction between a book, journal issue or article with the source title/imprint page and reliable bibliographical evidence.
- Flag filenames, Telegram labels, generic phrases such as “unknown book”, source-message descriptions and provisional “temporary designation” strings as suspect titles. They are audit candidates, not automatically wrong: check the actual source first.
- Correct only fields that have evidence, through the existing metadata-only catalogue correction with the current `expected_revision`. Preserve source identity, original, pages, accepted text, access controls and vectors.
- Do not create a new ingestion, alter source bytes, infer a year from a scan/upload date, or convert an incomplete journal issue into a complete issue.
- Record unresolved cases as unresolved; do not manufacture metadata to make the catalogue look complete.

The current owner MCP profile may not expose every catalogue-list operation. A rejected or unavailable listing tool is not an empty catalogue. `book_find` is query-driven and returns at most eight results per call; without a complete paginated inventory it cannot establish that every catalogue entry was inspected. Use the supported lookup path and report the scope actually checked; do not claim a full-catalogue audit unless the complete paginated inventory was genuinely obtained.

## Live validation note

On 22 December 2026, the owner profile rejected a start that supplied only `duplicate_policy` with `new_small_source_metadata_required`. The start succeeded when the caller supplied a provisional `title`, `authors: []`, `language: "unknown"` and `duplicate_policy: "reuse"`. The same session successfully registered Telegram messages 562–568 and applied separate metadata-only bibliographic corrections. A subsequent start for message 569 returned `small_import_control_capacity`; no intake identity was returned for that message. The active-control budget and the non-terminal-row accounting above were verified against the current source contract. These are live observations, not a blanket claim that every import profile or future runtime has identical behavior.
