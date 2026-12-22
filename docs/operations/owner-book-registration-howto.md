# Owner how-to: register a book from the private Telegram originals topic

This is the operator-facing path for adding one book to the existing Regional Knowledge Base (RKB) through the owner MCP profile. It complements [Telegram message import](telegram-message-import.md) and the main [ingestion contract](../ingestion.md). It does not create a second importer or queue.

## 1. Resolve the exact Telegram source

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

## 2. Start with the minimum required bibliographic metadata

A start with only `duplicate_policy` was rejected by the live RKB profile with:

```text
new_small_source_metadata_required
```

This is a metadata-validation error, not evidence of a full catalogue, active-import or storage-capacity limit. The following minimum metadata shape was accepted in the live owner profile:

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

## 3. Verify the registration result and retain its identity

Save the returned `ingestion_id` and `document_id`. Check the returned state, `source_archive_status`, `next_action` and warnings.

- A returned ingestion/document identity means the RKB intake was created or an existing intake was reused. It does not mean the whole book has been read or indexed.
- `source_archive_status: "verified"` confirms the original-source archive step reported by RKB. It does not certify bibliographic accuracy, text coverage, semantic completeness or Dataset persistence.
- When the service identifies an existing intake, keep that returned identity. Do not start a second import for the same source just because the Telegram caption is blank or stale.
- If the command is `processing`, pending or unknown, resume/check the same operation and identity according to the returned instruction. Do not issue another `start` with a different key or guess that the first attempt failed.

Use `book_ingest(status, ingestion_id)` as the operational status source. Telegram caption marks are useful projections but can lag; they are not a replacement for the RKB status receipt.

## 4. Check the original title page before leaving provisional metadata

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

## 5. What “registered” means in this workflow

For an owner request limited to registration, stop after:

1. an existing or newly created RKB intake identity has been confirmed;
2. the exact original locator/source archive result has been checked;
3. the bibliographic title and known author/year/language fields have been checked against the source and corrected where necessary.

Do **not** read and stage the entire book, build all semantic passages, run story extraction, finalize the reading or claim full-text search readiness unless that is separately requested. Those are later import/research steps documented in [ingestion](../ingestion.md).

For a batch of Telegram links, process each exact message independently with `reuse`, keep a small receipt table (`message_id`, returned `ingestion_id`, `document_id`, verified title, duplicate/reuse outcome, source-archive status), and do not infer duplicates from adjacent message numbers. Two adjacent messages may be different editions/books; two different message IDs may also carry the same original. Let the RKB identity/deduplication result decide whether an existing intake is reused, then verify the bibliographic record.

## 6. Safe catalogue metadata audit

A catalogue audit is a read/compare/correct task, not a re-import:

- Find a record by the exact or distinctive title and author using the currently available owner-profile lookup (`book_find`).
- Compare title, subtitle, author/editor attribution, year, language and the distinction between a book, journal issue or article with the source title/imprint page and reliable bibliographical evidence.
- Flag filenames, Telegram labels, generic phrases such as “unknown book”, source-message descriptions and provisional “temporary designation” strings as suspect titles. They are audit candidates, not automatically wrong: check the actual source first.
- Correct only fields that have evidence, through the existing metadata-only catalogue correction with the current `expected_revision`. Preserve source identity, original, pages, accepted text, access controls and vectors.
- Do not create a new ingestion, alter source bytes, infer a year from a scan/upload date, or convert an incomplete journal issue into a complete issue.
- Record unresolved cases as unresolved; do not manufacture metadata to make the catalogue look complete.

The current owner MCP profile may not expose every catalogue-list operation. A rejected or unavailable listing tool is not an empty catalogue. Use the supported lookup path and report the scope actually checked; do not claim a full-catalogue audit unless the complete paginated inventory was genuinely obtained.

## Live validation note

On 22 December 2026, the owner profile rejected a start that supplied only `duplicate_policy` with `new_small_source_metadata_required`. The start succeeded when the caller supplied a provisional `title`, `authors: []`, `language: "unknown"` and `duplicate_policy: "reuse"`. The same session successfully registered Telegram messages 562 and 563, visually reviewed their opening pages, and applied separate metadata-only corrections. These are live observations, not a blanket claim that every import profile or future runtime has identical behavior.
