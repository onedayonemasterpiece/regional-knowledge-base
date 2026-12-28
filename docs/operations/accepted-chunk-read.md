# Accepted source chunks by physical page

The existing MCP `fetch` tool accepts a second, read-only form for a chunking reviewer in the **Kaggle native** profile. The ordinary `fetch(id=...)` passage continuation is unchanged.

## Request

Use `fetch(source_id=<canonical source UUID>, page_start=0, page_end=3, limit=8)`, omitting `id`. Page indices are **zero-based physical page indices**, inclusive; a request covers one to four physical pages (0–2499). To advance through a range with more than eight intersecting chunks, pass `after_ordinal` from `next_after_ordinal` to the same tool, source and page range. The maximum page range and item limit apply independently. Unknown ranges produce no chunks, never unaccepted staging or original page images.

## Response

The read returns `status`, `source_id`, `page_start`, `page_end`, `chunks`, `has_more`, `next_after_ordinal` and existing read trace/frontier metadata. Each accepted chunk has its real `chunk_id`, `source_id`, accepted source `ordinal`, full accepted `text`, `pages` and `regions`.

The `pages` array has exact `page_id` and `physical_page_index`. Raw page metadata and image receipts remain private to the writer role. The `regions` array has `region_id`, `page_id`, `start`, `end`, and `role` (`body` or `footnote`). Offsets are **[start, end) Unicode code-point offsets** into the accepted model-transcribed source region, not byte offsets into the original PDF. A chunk spanning the boundary of the requested range includes all its referenced pages and spans, so the reviewer can assess continuity. Chunk ordering uses immutable accepted `passage_search.ordinal`, not alphabetic UUID or page boundaries.

## Authority and implementation

The existing MCP fetch principal, `public_search` capability, controller `SourceReadGate`, current PostgreSQL/worker binding, source withdrawal checks and request-local final output issuance all remain mandatory. A returned chunk and its exact per-source revision dependencies are validated and rechecked before final output; a source UUID alone grants no read rights. Legacy-profile reads do **not** fall back to another backend.

The native `SOURCE_READ` operation `accepted_chunks` selects only accepted, non-withdrawn `passage_search` rows with the active revision. It joins existing `source_passage_provenance`, `source_stage_pages`, `source_regions` and `source_visibility` in a bounded read-only repeatable-read transaction. No new SQL migration, table, service, durable queue, source import, model execution or search-ranking change is introduced. A missing or inconsistent region/page/offset binding fails closed instead of inventing the missing provenance.

Tests: `tests/test_kaggle_source_read.py`, `tests/test_source_read_gate.py` and `tests/test_kaggle_public_backend.py`.

The native catalogue lookup reports `source_format` from the original receipt
inside the accepted manifest for the current source revision. Only the format
leaves PostgreSQL; the receipt stays there. Sources without that manifest report
an unknown format (`null`) rather than an assumed PDF.
## Bounded read deadlines

`SOURCE_READ` has operation-specific ceilings shared by the MCP controller,
`BgeSharedAdmission`, `KaggleWorkerQuery` and the native PostgreSQL executor:

| Operation | Maximum |
|---|---:|
| `accepted_chunks` | 10 seconds |
| `source_catalog` | 8 seconds |
| `source_unit_pdf` | 30 seconds |
| `original_page_io` | 30 seconds |
| Other exact source reads (including illustrations) | 2 seconds |

The controller passes the remaining time after authentication/binding work;
the worker receives that remainder, and the PostgreSQL executor clamps it to
the same operation ceiling. The limit includes bounded query, result validation
and provenance issuance; it is not an unlimited retry. The separate `SQL_HEALTH`
probe intentionally remains at 2 seconds.

The old implementation had independent 2-second caps in the MCP controller,
shared admission, worker adapter and native executor. A one-chunk request still
timed out because the caps applied before/around the database call, not because
the result was too large. Regression coverage: `tests/test_kaggle_source_read.py`,
`tests/test_kaggle_worker_query.py`, `tests/test_kaggle_public_backend.py` and
`tests/test_source_read_gate.py`.
### Optional Projects Hub and expert-reader callers
The same backend is also reached through the optional `ProjectsHubReader` / expert-evidence receiver. For its `knowledge-query.v3` exact fetch contract, a physical-page selector (`source_id`, `page_start`, `page_end`) may carry the bounded `accepted_chunks` budget of 10 seconds plus 50 ms transport tolerance. A passage-ID selector remains at 2 seconds. The Projects Hub reader forwards the remaining trusted monotonic deadline into the same MCP backend, admission and native executor. Its body-ingress guard stays at 2 seconds because that guard only reads the small HTTP envelope, not the database result.

Regression: `tests/test_projects_hub_reader.py::test_exact_page_fetch_accepts_shared_bounded_ten_second_deadline` validates a 9.8-second page-fetch deadline and rejects 10.5 seconds.
