import hashlib
import json
import asyncio
from functools import wraps
import logging
import re
import os
from typing import Annotated, Any, Literal
from urllib.parse import unquote, urlsplit

from mcp.server.mcpserver import Context, Image, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.auth.settings import (
    AuthSettings,
    ClientRegistrationOptions,
    RevocationOptions,
)
from mcp.types import CallToolResult, ImageContent, TextContent, ToolAnnotations
from pydantic import AnyHttpUrl, Field, ValidationError

from starlette.routing import Route
from mcp.server.auth.routes import build_metadata, cors_middleware
from mcp.server.auth.handlers.metadata import MetadataHandler
from starlette.requests import Request
from starlette.responses import JSONResponse
from .entity_graph import GraphBundle,GraphAlias
from .graph_service import GraphService
from .geo_resolution import GeoProposal
from .local_e5 import LocalE5Embedder
from .auth import JwtResourceVerifier
from .backend import KnowledgeBackend
from .kaggle_import_contracts import TargetSourceImportInput
from .contracts import TelegramOriginalInput
from .contracts import (
    BookIngestOutput,
    StoryExtractionStatus,
    ChatFile,
    DocumentAccessOutput,
    EvidenceSearchOutput,
    FetchOutput,
    FetchChunksOutput,
    Principal,
    ProfileOutput,
    SearchOutput,
    StartupStatus,
    StageChunkInput,
    StagePageInput,
    StagePoiFactInput,
    StagePoiMediaLinkInput,
    StartMetadataInput,
    CatalogUpdateInput,
    Visibility,
)
from .oauth_provider import (
    KNOWLEDGE_SCOPE,
    RegionalOAuthProvider,
    oauth_provider_from_env,
)
from .supabase_backend import backend_from_env
from .story_registry import StoryRegistry, StoryError
from .story_contracts import (
    StageStoryCandidateInput, Key, SeedInput, SourceRef, StoryMetadata, StoryOperation, UpsertVariant,
    ReviewDecision, RegisteredSource, ExtractRequest, ReconcileRequest,
)


_SOURCE_TRANSCRIPTION_INSTRUCTIONS = (
    "Transcribe source_text verbatim in the original language, without summary, translation "
    "or omitted list entries. Preserve headings, names, roles, dates, numbers, captions, "
    "footnotes, marginal notes, table entries, labels and final lines. Semantic chunk boundaries never permit shortening the source. "
    "Before stage, compare headings, complete list membership and numerical attribution with "
    "the same issued image. For unreadable spans, preserve legible text verbatim, insert [?], "
    "and leave needs_review=false; never guess. "
    "Join words split by printed line-end hyphenation; omit U+00AD (soft hyphen) "
    "and join-space. Preserve real compound-word hyphens. "
    "Split long text into ordered source regions within existing bounds, never compress it "
    "to fit a chunk or packet. Keep normalization in normalized_text and authored summaries "
    "or stories in their separate fields. "
)

_SOURCE_BGE_CHUNK_INSTRUCTIONS = (
    "Each chunk's complete native input (joined selected source region/span text, including selected headings and [Footnote] labels/text) must be at most 512 pinned "
    "BGE-M3 tokenizer tokens, including special tokens; chunk.title is metadata, not added separately. Aim for about 256 tokens rather than working near the 512-token ceiling; character-count estimates are not token counts. Split longer thoughts at complete sentences to stay within the exact token bound. If a chunk is rejected for exceeding the limit, correct only that chunk with exact source-backed spans and a new chunk_key; never shorten or rewrite source_text. "
)
_SOURCE_DISAGREEMENT_INSTRUCTIONS = (
    "If a reviewed page contradicts itself, an earlier page of this book, or an already-read source (date, number, name, attribution, cause, title), use registered disagreement_search "
    "by subject or source_id, disagreement_get the candidate, then disagreement_edit(add_evidence) or disagreement_edit(create) followed by add_evidence with an exact quote, if authorized; "
    "do not search Cases on pages without such a contradiction. "
)


_ACCEPTED_PAGE_CORRECTION_INSTRUCTIONS = (
    "Ordinary continuation: never blindly replay an accepted page or its predecessor; "
    "next_cursor is a hint for choosing the next unaccepted page. "
    "For a confirmed mistake, while the same ingestion is still staging and no stage is pending, "
    "submit one new corrective book_ingest(stage) for ANY previously accepted physical page, "
    "not only the latest page. Preserve its page_id, physical_page_index, the same "
    "controller-issued image receipt, and all unaffected region_keys, source_text, "
    "chunk_keys, evidence, previous_physical_page_index and source_unit_boundaries. "
    "Correct only the confirmed boundary; for omitted readable source_text "
    "add a NEW region_key holding only the missing transcription and a NEW chunk_key "
    "for its new passage. Never edit source_text or hashes of existing regions, rename "
    "an old region_key, reuse an accepted chunk_key or change an accepted passage body. "
    "For the new text update chunk references/span offsets and cover all source regions. "
    "For rejected SEMANTIC enrichment after TEXT APPLIED, use identical accepted text "
    "and corrected candidates rather than replaying accepted text commands. "
    "For a confirmed change to a chunk's region/span/footnote selection, keep accepted regions unchanged "
    "and assign only that changed selection a NEW chunk_key; an unchanged selection retains its accepted key. "
    "State the correction reason in source_review_note (1-500 characters). "
    "A correction adds a new accepted page interpretation; it never overwrites accepted bytes. "
    "For next_action=wait, call status and retry the identical pending stage; never alter it. "
    "When status returns continue_pages for missing semantic packets after reading completion, "
    "resume only those pages with identical accepted text and corrected semantic input: "
    "book_pages returns accepted_page for such a page; stage that same page now, copying its page "
    "and chunks unchanged and adding only semantic candidates, then call status for the next page. "
    "Other finalized corrections remain sealed. "
)


def _principal() -> Principal:
    token = get_access_token()
    if token is None or token.subject is None:
        raise RuntimeError("authenticated user context is required")
    issuer = str((token.claims or {}).get("iss", ""))
    return Principal(
        subject=token.subject,
        client_id=token.client_id,
        issuer=issuer,
        access_token=token.token,
    )


def _require_hybrid_read(result):
    """Public search never substitutes lexical evidence for unavailable BGE."""
    # Cold startup is an MCP response, not a fabricated QUERY_RESULT or hit.
    if (result.status == 'pending' and result.startup is not None
            and result.startup.protocol == 'rkb.startup.v1'
            and result.main_state == 'starting'):
        return result
    if (result.mode != "hybrid" or result.main_state != "ready"
            or result.retrieval_mode not in {"bge_lexical", "e5_bge_lexical"}):
        raise ToolError(json.dumps({"status": "unavailable", "reason": "hybrid_search_required",
            "main_state": result.main_state, "main_job_id": result.main_job_id,
            "read_trace": result.read_trace.model_dump() if result.read_trace else None},
            separators=(",", ":")))
    return result


async def _attach_story_extraction(
    backend: KnowledgeBackend,
    principal: Principal,
    result: BookIngestOutput,
) -> BookIngestOutput:
    """Expose persisted same-pass story coverage, never infer it from stage input.

    The ingestion row is resolved with the caller's identity first. This keeps
    source ownership and revision checks authoritative and works for every
    ingest command (stage, validate, finalize, status, reprocess and resume).
    """
    if not result.ingestion_id or getattr(backend, "corpus", None) is None:
        return result
    lookup = getattr(backend, "_ingestion_row", None)
    if lookup is None:
        return result
    row = await lookup(principal=principal, ingestion_id=result.ingestion_id)
    if row is None:
        return result
    from .story_ingestion import extraction_status

    from .contracts import KnowledgeExtractionStatus
    from .ingestion_enrichment import knowledge_status
    # SQLite reads run off-loop; no source graph load or network under a write lock.
    status = await asyncio.to_thread(extraction_status, backend.corpus, row)
    if status is None:
        return result
    knowledge = await asyncio.to_thread(knowledge_status, backend.corpus, row)
    update = {"story_extraction": StoryExtractionStatus.model_validate(status)}
    if knowledge is not None:
        update['knowledge_extraction'] = KnowledgeExtractionStatus.model_validate(knowledge)
        if result.next_action == 'done' and knowledge['state'] != 'pass_completed':
            update['message'] = result.message + '; source ready, semantic extraction still requires model work'
    return result.model_copy(update=update)


def _book_page_tool_result(ingestion_id, batch, accepted=None):
    manifest = {'ingestion_id': ingestion_id, 'next_cursor': batch.next_cursor,
        'source_eof': not batch.pages and batch.next_cursor is None,
        'pages': [{'page_id': page.page_id, 'physical_page_index': page.physical_page_index,
            'printed_page_number': page.printed_page_number, 'mime_type': page.mime_type,
            'native_text': page.native_text, 'native_blocks': list(page.native_blocks),
            'native_text_info': page.native_text_info} for page in batch.pages]}
    if accepted is not None:
        # This page's TEXT is already APPLIED: a semantic retry restages these exactly.
        # No next_cursor: the model stages this page first, then status names the next gap.
        manifest['accepted_page'] = accepted
        manifest['next_cursor'] = None
    content = [TextContent(type='text', text=json.dumps(manifest, ensure_ascii=False))]
    for page in batch.pages:
        content.append(Image(data=page.data, format=page.mime_type.removeprefix('image/')).to_image_content())
    return CallToolResult(content=content)


# Only the two book MCP tool boundaries use this normalization. Inner importer
# decisions, original receipts, permissions and wire schemas remain untouched.
_BOOK_ERROR_STATUSES = frozenset({
    "invalid_query", "denied", "unavailable", "pending", "unknown",
    "failed", "rejected", "error",
})
_BOOK_STABLE_REASON = re.compile(r"^[a-z][a-z0-9_]{0,95}$")
# These pre-existing server-local ToolErrors have no structured status yet.
_BOOK_LOCAL_REASONS = {
    "telegram_original_requires_target_start_without_attachment": "invalid_query",
    "source_import_must_use_one_input_location": "invalid_query",
    "invalid_source_import_input": "invalid_query",
    "catalog_update_requires_metadata_only_stage": "invalid_query",
    "stage_file_cannot_mix_with_inline_payload": "invalid_query",
    "stage_file_invalid": "invalid_query",
    "stage_file_schema": "invalid_query",
    "stage_file_ingestion_or_revision_mismatch": "invalid_query",
    "stage_file_must_be_json_not_original_source": "invalid_query",
    "file_only_supported_for_start_reprocess_or_stage": "invalid_query",
    "source_import_requires_configured_target_importer": "unavailable",
    "owned_ingestion_required": "denied",
}


def _book_stage_schema_hints(exc: ToolError) -> list[str]:
    """Only the real StageFile parser's redacted path/type diagnostics."""
    from .stage_file import StageFileError, parse_stage_file
    cause = exc.__cause__
    if type(cause) is not StageFileError:
        return []
    origin = cause.__traceback__
    while origin is not None and origin.tb_next is not None:
        origin = origin.tb_next
    if origin is None or origin.tb_frame.f_code is not parse_stage_file.__code__:
        return []  # A fabricated ToolError/StageFileError is not source evidence.
    detail = str(cause)
    prefix = "stage_file_schema: "
    if not detail.startswith(prefix) or len(detail) > 1024:
        return []
    hints = []
    path_pattern = r"(?:[a-z][a-z0-9_]{0,47}|\*|[0-9]{1,4})(?:\.(?:[a-z][a-z0-9_]{0,47}|\*|[0-9]{1,4})){0,7}"
    for item in detail[len(prefix):].split("; ")[:2]:
        path, sep, error_type = item.partition(":")
        if (sep and len(item) <= 96 and re.fullmatch(path_pattern, path)
                and re.fullmatch(r"[a-z][a-z0-9_]{0,47}", error_type)):
            hints.append(item)  # The producer masks unknown field labels as *.
    return hints


def _book_mcp_error(exc: Exception) -> ToolError:
    """Keep existing domain status/reason; never serialize exception messages."""
    status, reason, error_class = "unknown", "internal_error", "internal"
    if isinstance(exc, ToolError):
        error_class, reason = "domain", "domain_error"
        raw = str(exc)
        if len(raw) <= 1024:
            try:
                record = json.loads(raw)
            except (ValueError, TypeError):
                record = None
            if type(record) is dict:
                candidate_status, candidate_reason = record.get("status"), record.get("reason")
                if type(candidate_status) is str and candidate_status in _BOOK_ERROR_STATUSES:
                    status = candidate_status  # Not all errors mean a final rejection.
                    if (type(candidate_reason) is str and
                            _BOOK_STABLE_REASON.fullmatch(candidate_reason)):
                        reason = candidate_reason
            else:
                # A few existing local errors are plain static labels. Their
                # trailing Pydantic/user details must not escape the server.
                label = raw.partition(":")[0]
                if label in _BOOK_LOCAL_REASONS:
                    status, reason = _BOOK_LOCAL_REASONS[label], label
    elif isinstance(exc, PermissionError):
        status, reason, error_class = "denied", "access_denied", "access"
    elif (type(exc) is RuntimeError and
          exc.args == ("authenticated user context is required",)):
        # Only a raise *inside the existing _principal* proves that backend
        # execution was never entered. Backend RuntimeErrors with identical
        # wording must remain UNKNOWN instead of falsely denied.
        origin = exc.__traceback__
        while origin is not None and origin.tb_next is not None:
            origin = origin.tb_next
        if origin is not None and origin.tb_frame.f_code is _principal.__code__:
            status, reason, error_class = (
                "denied", "authenticated_user_context_required", "access")
    elif isinstance(exc, TimeoutError):
        status, reason, error_class = "unknown", "transport_timeout", "transport"
    elif isinstance(exc, (ConnectionError, OSError)):
        status, reason, error_class = "unknown", "transport_unavailable", "transport"
    # For every other exception the operation's effect is UNKNOWN, not rejected.
    if error_class == "internal":
        frames = []
        origin = exc.__traceback__
        while origin is not None:
            frames.append((origin.tb_frame.f_code.co_name, origin.tb_lineno))
            origin = origin.tb_next
        logging.getLogger(__name__).error("book_tool_failure error_type=%s frames=%s",
            type(exc).__name__, frames)
    response = {"status": status, "reason": reason, "error_class": error_class}
    if reason == "invalid_small_source_input" and isinstance(exc, ToolError):
        # Only bounded type names and schema locations from this structured boundary.
        if (type(record) is dict and record.get("exception_class") in
                {"ValidationError", "ValueError", "KeyError", "TypeError"}):
            path = record.get("field_path")
            allowed = {"payload", "pages", "chunks", "entity_candidates", "entities",
                "aliases", "relations", "evidence", "page_id", "region_id", "region_key",
                "chunk_id", "chunk_key", "exact_quote", "key", "kind",
                "canonical_label", "exact_source_spelling", "source_review_note", "*",
                "physical_page_index", "source_image_receipt_sha256", "source_material"}
            if (type(path) is str and len(path) <= 128 and
                    all(part in allowed or part.isdecimal() and len(part) <= 4
                        for part in path.split("."))):
                response["exception_class"] = record["exception_class"]
                response["field_path"] = path
                if record.get("validation_type") in ("missing", "model_type", "extra_forbidden", "value_error", "too_long"):
                    response["validation_type"] = record["validation_type"]
    if reason == "stage_file_schema" and isinstance(exc, ToolError):
        hints = _book_stage_schema_hints(exc)
        if hints:
            response["hints"] = hints
    return ToolError(json.dumps(response, separators=(",", ":")))


def _book_mcp_error_boundary(handler):
    """Preserve the registered tool signature while fencing error disclosure."""
    @wraps(handler)
    async def call(*args, **kwargs):
        try:
            return await handler(*args, **kwargs)
        except asyncio.CancelledError:
            raise  # A cancelled call proves neither failure nor completion.
        except Exception as exc:
            raise _book_mcp_error(exc) from None
    return call


def _book_argument_error(error: ValidationError) -> ToolError:
    """SDK argument validation runs before the registered book error boundary."""
    from .stage_file import StageFile
    schema = StageFile.model_json_schema()
    fields = {'command', 'cursor', 'batch_size', 'file', 'metadata',
              'source_import', 'telegram_original', 'document_id'}
    for model in (schema, *schema.get('$defs', {}).values()):
        fields.update(model.get('properties', {}))
    hints = []
    for issue in error.errors(include_input=False, include_url=False)[:2]:
        path = '.'.join(str(p) if (type(p) is int and 0 <= p <= 9999) or
                        (type(p) is str and p in fields) else '*'
                        for p in issue['loc'][:8])
        kind = issue['type']
        if re.fullmatch(r'[a-z][a-z0-9_]{0,47}', kind) is None:
            kind = 'invalid_input'
        maximum = issue.get('ctx', {}).get('max_length')
        bound = f':max_length={maximum}' if type(maximum) is int and 0 <= maximum <= 10**7 else ''
        hints.append(f'{path}:{kind}{bound}'[:96])
    return ToolError(json.dumps(dict(status='invalid_query', reason='invalid_input',
        error_class='validation', hints=hints), separators=(',', ':')))


def _transport_security(resource_url: str | None = None) -> TransportSecuritySettings:
    resource = (
        resource_url
        if resource_url is not None
        else os.getenv("RKB_RESOURCE_URL", "").strip()
    )
    allowed_hosts = [
        "127.0.0.1",
        "127.0.0.1:*",
        "localhost",
        "localhost:*",
        "[::1]",
        "[::1]:*",
    ]
    allowed_origins = [
        "http://127.0.0.1",
        "http://127.0.0.1:*",
        "http://localhost",
        "http://localhost:*",
        "http://[::1]",
        "http://[::1]:*",
    ]
    if resource:
        parsed = urlsplit(resource)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise RuntimeError("RKB_RESOURCE_URL must be an absolute HTTP(S) URL")
        allowed_hosts.append(parsed.netloc)
        allowed_origins.append(f"{parsed.scheme}://{parsed.netloc}")

    return TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=allowed_hosts,
        allowed_origins=allowed_origins,
    )


class KnowledgeMCPServer(MCPServer):
    """Advertise the public PKCE clients supported by our embedded provider."""

    async def call_tool(self, name, arguments, context=None):
        if name in ('book_ingest','book_pages','fetch'):
            from .product_telemetry import observe_async
            return await observe_async(name,lambda:self._call_tool_guarded(name,arguments,context),arguments=arguments)
        return await self._call_tool_guarded(name,arguments,context)

    async def _call_tool_guarded(self, name, arguments, context=None):
        activity=getattr(self,'_bge_request_activity',None)
        if activity is not None:
            try:
                await asyncio.to_thread(activity)
            except Exception:
                logging.getLogger(__name__).warning('bge_request_activity state=unavailable tool=%s',name)
        allowed = {'search','fetch','knowledge_search','profile'}
        if getattr(self,'_target_story_available',False):
            allowed.update({'story_search','story_get','story_history','story_variants'})
        if getattr(self,'_target_editorial_available',False):allowed.update({'story_edit','story_access'})
        if getattr(self,'_target_facts_available',False):
            allowed.update({'story_calendar','story_observation_search','story_observation_compare'})
        if getattr(self,'_target_import_available',False):
            allowed.update({'book_ingest','book_pages'})
        if getattr(self,'_target_cases_available',False):
            allowed.update({'disagreement_search','disagreement_get','disagreement_edit','disagreement_contribute','disagreement_conclusion'})
        if getattr(self,'_target_participants_available',False):
            allowed.add('participants_manage')
        if getattr(self,'_target_graph_available',False):
            allowed.update({'graph_fetch','entity_list'})
        if getattr(self,'_target_geo_available',False):
            allowed.update({'geo_lookup','graph_fetch','poi_context'})
        if getattr(self,'_target_catalog_available',False):
            allowed.add('book_find')
        if getattr(self,'_target_source_profile',False):allowed.update({'startup_status','source_unit_export'})
        if getattr(self,'_target_media_available',False):allowed.add('illustration_fetch')
        if getattr(self,'_target_source_profile',False) and name not in allowed:
            raise ToolError('{"status":"unavailable","reason":"tool_not_supported_in_profile"}')
        from .read_issuance import capture_read_output, bind_request_output
        with capture_read_output() as calls:
            try:
                result = await super().call_tool(name, arguments, context)
            except ToolError as exc:
                # An output/backend crash can also wrap ValidationError: only
                # the SDK's exact anticipated argument error proves no dispatch.
                if (name not in {'book_ingest', 'book_pages'} or type(exc) is not ToolError
                        or type(exc.__cause__) is not ValidationError):
                    raise
                logging.getLogger(__name__).info('book_tool_rejected tool=%s reason=invalid_input', name)
                raise _book_argument_error(exc.__cause__) from None
            if calls:
                if name == 'fetch':
                    # FastMCP wraps this typed union in {result: ...}.
                    # The final current-source issuance rerenders the backend
                    # value; preserve the identical wire shape *after* refresh.
                    original_render = calls[0].render

                    def render_fetch_issued(value):
                        output = original_render(value)
                        if isinstance(output, dict):
                            output = FetchChunksOutput.model_validate(output)
                        if output.status != 'ok':
                            # Keep existing isError/status/reason behavior on
                            # withdrawn or unavailable exact evidence.
                            return output
                        return {'result': output.model_dump(mode='json')}

                    calls[0].render = render_fetch_issued
                bind_request_output(context, calls)
            return result

    def streamable_http_app(self, **kwargs):
        guarded = getattr(self, '_current_read_output_required', False)
        if guarded:
            if kwargs.get('stateless_http', False) is not True or kwargs.get(
                    'json_response', False) is not True:
                raise RuntimeError('current evidence requires stateless JSON HTTP')
        app = super().streamable_http_app(**kwargs)
        if guarded:
            from .read_issuance import ReadIssuanceMiddleware
            app.add_middleware(ReadIssuanceMiddleware)
        if isinstance(self._auth_server_provider, RegionalOAuthProvider):
            auth = self.settings.auth
            metadata = build_metadata(
                auth.issuer_url, auth.service_documentation_url,
                auth.client_registration_options, auth.revocation_options,
            )
            methods = ["client_secret_post", "client_secret_basic", "none"]
            metadata.token_endpoint_auth_methods_supported = methods
            metadata.revocation_endpoint_auth_methods_supported = methods
            for index, route in enumerate(app.routes):
                if getattr(route, "path", None) == "/.well-known/oauth-authorization-server":
                    app.routes[index] = Route(
                        route.path,
                        endpoint=cors_middleware(MetadataHandler(metadata).handle, ["GET", "OPTIONS"]),
                        methods=["GET", "OPTIONS"],
                    )
                elif getattr(route, "path", None) == "/revoke":
                    app.routes[index] = Route(
                        route.path,
                        endpoint=cors_middleware(self._auth_server_provider.revoke_endpoint, ["POST", "OPTIONS"]),
                        methods=["POST", "OPTIONS"],
                    )
        channel = getattr(self, '_bge_channel_route', None)
        if channel is not None:
            app.routes.append(channel)
        return app


def _inline_import_schema(schema: dict[str, Any]) -> dict[str, Any]:
    """Expose nested DTO fields to clients that render local refs as unknown."""
    definitions = schema.get("$defs", {})

    def inline(value):
        if isinstance(value, list):
            return [inline(item) for item in value]
        if not isinstance(value, dict):
            return value
        if "$ref" in value:
            value = {**definitions[value["$ref"].removeprefix("#/$defs/")], **value}
        return {key: inline(item) for key, item in value.items() if key not in ("$ref", "$defs")}

    return inline(schema)


def build_server(
    backend: KnowledgeBackend | None = None,
    *,
    issuer: str | None = None,
    resource_url: str | None = None,
    jwks_url: str | None = None,
    oauth_provider: RegionalOAuthProvider | None = None,
    profile: Literal["full", "live", "story_reader", "story_contributor", "story_editor"] = "full",
    backend_profile: Literal['legacy','kaggle_source'] | None = None,
    target_startup=None,
    projects_hub_receiver=None,
    import_activity_receiver=None,
    expert_evidence_receiver=None,
    expert_slack_ingress=None,
    expert_claim_receiver=None,
    expert_result_receiver=None,
    expert_recovery_receiver=None,
    expert_slack_socket_mode=None,
) -> MCPServer:
    selected=backend_profile or os.getenv('RKB_BACKEND_PROFILE','').strip() or (
        'kaggle_source' if target_startup is not None else 'legacy')
    if selected not in {'legacy','kaggle_source'}:
        raise RuntimeError('RKB_BACKEND_PROFILE must be legacy or kaggle_source')
    if selected=='kaggle_source':
        from .kaggle_service_startup import TargetServiceStartup
        from .kaggle_importer import _NATIVE_STAGE_INPUT_GUIDE
        if type(target_startup) is not TargetServiceStartup:
            raise RuntimeError('kaggle_source requires explicit typed TargetServiceStartup')
        if backend is not None or oauth_provider is not None:
            raise RuntimeError('target startup owns the configured backend and OAuth provider')
        if profile not in {'full','live'}:
            raise RuntimeError('target story capability bundle is unavailable')
        backend=target_startup.backend
        oauth_provider=target_startup.config.oauth_provider
        if ((issuer is not None and issuer.rstrip('/')!=oauth_provider.issuer)
                or (resource_url is not None and resource_url.rstrip('/')!=oauth_provider.resource)):
            raise RuntimeError('target OAuth issuer/resource must match existing authority')
        issuer,resource_url=oauth_provider.issuer,oauth_provider.resource
    elif target_startup is not None:
        raise RuntimeError('target startup cannot use legacy backend profile')
    else:
        backend = backend if backend is not None else backend_from_env()
    from .read_telemetry import ReadTelemetry
    read_telemetry = getattr(backend, 'read_telemetry', None) or ReadTelemetry()
    issuer = (
        issuer
        or os.getenv("RKB_AUTH_ISSUER", "").strip()
    ).rstrip("/")
    resource_url = (
        resource_url
        or os.getenv("RKB_RESOURCE_URL", "").strip()
    ).rstrip("/")
    jwks_url = (
        jwks_url
        or os.getenv("RKB_AUTH_JWKS_URL", "").strip()
        or (f"{issuer}/.well-known/jwks.json" if issuer else "")
    )

    auth_mode = os.getenv("RKB_AUTH_MODE", "external").strip().lower()
    if oauth_provider is not None:
        auth_mode = "embedded"
    if auth_mode not in {"embedded", "external"}:
        raise RuntimeError("RKB_AUTH_MODE must be 'embedded' or 'external'")

    kwargs: dict[str, Any] = {}
    if expert_slack_socket_mode is not None:
        from .expert_slack_socket_mode import ExpertSlackSocketMode
        if (selected!='kaggle_source' or type(expert_slack_socket_mode) is not ExpertSlackSocketMode
                or expert_slack_ingress is None or not expert_slack_ingress.socket_only
                or expert_slack_socket_mode.ingress is not expert_slack_ingress
                or expert_evidence_receiver is None
                or expert_evidence_receiver.control is not expert_slack_ingress.control):
            raise RuntimeError('Socket Mode requires the same existing target, ingress and human read')
    if selected=='kaggle_source':
        kwargs['lifespan']=(target_startup.lifespan if expert_slack_socket_mode is None
            else lambda server: expert_slack_socket_mode.alongside(target_startup.lifespan,server))
    embedded_provider: RegionalOAuthProvider | None = None
    if auth_mode == "embedded":
        if not issuer or not resource_url:
            raise RuntimeError(
                "Embedded OAuth requires RKB_AUTH_ISSUER and RKB_RESOURCE_URL"
            )
        embedded_provider = oauth_provider or oauth_provider_from_env(
            issuer=issuer,
            resource=resource_url,
        )
        kwargs["auth_server_provider"] = embedded_provider
        kwargs["auth"] = AuthSettings(
            issuer_url=AnyHttpUrl(issuer),
            resource_server_url=AnyHttpUrl(resource_url),
            required_scopes=[KNOWLEDGE_SCOPE],
            client_registration_options=ClientRegistrationOptions(
                enabled=True,
                valid_scopes=[KNOWLEDGE_SCOPE],
                default_scopes=[KNOWLEDGE_SCOPE],
                client_secret_expiry_seconds=None,
            ),
            revocation_options=RevocationOptions(enabled=True),
            validate_token_resource=True,
        )
    elif issuer and resource_url and jwks_url:
        kwargs["token_verifier"] = JwtResourceVerifier(
            issuer=issuer,
            jwks_url=jwks_url,
            resource=resource_url,
        )
        kwargs["auth"] = AuthSettings(
            issuer_url=AnyHttpUrl(issuer),
            resource_server_url=AnyHttpUrl(resource_url),
            required_scopes=[],
            validate_token_resource=True,
        )
    elif os.getenv("RKB_DEV_NOAUTH") != "1":
        raise RuntimeError(
            "Application OAuth/JWT configuration is required; Supabase is only "
            "the data plane. Configure embedded/external app OAuth and "
            "RKB_RESOURCE_URL, or RKB_DEV_NOAUTH=1 for local tests only."
        )

    # Model-side source-backed answer guidance shared by both MCP profiles.
    _answer_instructions = (
        " For a factual question, give ONE direct answer in the language of the user's question, grounded in search/fetch evidence; a hit list or opaque UUID is not an answer. "
        "When a question names a specific author or book, never attribute another author's passage to it. "
        "Verify claims using inline search or fetch evidence; cite only matching passages and then add a brief source list (for Russian questions, 'Источники:'). "
        "If retrieval succeeds but finds no relevant supporting passage, say so (for Russian, 'В доступной базе подтверждений не найдено'), without inventing a claim. "
        "Distinguish insufficient evidence from pending, timeout or unavailable retrieval (for Russian, 'Не удалось проверить базу сейчас'). "
        "When requested, give quotations and pages only when verified; distinguish printed-page numbers from scan numbers. "
        "Attribute contested interpretations to their authors; use disagreement_search/disagreement_get only when registered and relevant. "
    )

    mcp = KnowledgeMCPServer(
        "Regional Knowledge Base",
        instructions=(
            "Search and retrieve sourced regional knowledge. Use search before fetch. "
            "When a user asks to add an attached PDF/DjVu book, start ingestion and carry "
            "it through book_pages, model review/stage, validate and finalize by following "
            "next_action/status. When a user asks to reimport an existing book without an "
            "attachment, use book_find by title/author; if several plausible books remain, "
            "ask which one using title, author and year, never UUIDs. Then use "
            "book_ingest(reprocess) from its verified archived source; ask for a re-upload "
            "only when that archive is genuinely unavailable. Resume existing ingestion "
            "state after interruptions. The model performs semantic reading/recognition; "
            "the MCP only transports and stores deterministic source material. Hide internal "
            "workflow terms unless they are useful to explain a real blocker. Build coherent "
            "retrieval passages around roughly 256 encoder tokens, usually about 800-1000 "
            "characters and generally about 700-1100 for the current book corpus; never use "
            "page boundaries as chunk boundaries by default. During the SAME model page-review pass, "
            "sentences/paragraphs and let validation enforce exact final-input token budgets. "
            "For every staged page also review possible story episodes, mark story_candidates_reviewed=true " +
            "even when there is no suitable candidate, and send bounded story_candidates in the " +
            "same book_ingest(stage) call. Attach source-region exact quotes; distinguish the book author's " +
            "account from historically proven facts. Do not make a candidate per chunk. " +
            "Complete page-by-page story review in the existing ingestion workflow without a second prompt. " +
            "In that SAME page-and-passage review, identify historical place names, "
            "toponyms and old addresses grounded in actually printed source text. "
            "Before adding a person, organization or place, use entity_list and graph_fetch "
            "to inspect existing identities, aliases and context. For locations use kinds=['poi_ref'] "
            "(or ['place']); compare place_kind, containing place, source time and narrative, "
            "not just spelling. Reuse the model-selected entity_id across pages and books; "
            "a new name for an existing place is an alias, not a new entity. "
            "Put a bounded set of DISTINCT, evidence-backed poi_ref graph nodes in "
            "book_ingest(stage).entity_candidates, with exact_source_spelling, "
            "poi_locator names and source chunk/page/region/exact_quote references. "
            "Set place_kind (for example city, island, street, square or building) and "
            "a short disambiguating place_context. Link places with located_in relations "
            "when the source supports them. entity_refs can refer to existing parent IDs "
            "without inventing another mention. Do not infer contains/located_in merely "
            "because two names share a passage. A chunk may mention several places, or "
            "only a broad island/city; keep that granularity instead of guessing a house. "
            "For EVERY source page, review all applicable stories, people, organizations, events, "
            "dates, places, quantities, captions and footnotes in the SAME semantic pass. "
            "Set knowledge_reviewed=true only after this work, including a genuinely empty page. "
            "Do not populate just poi_ref: include person, organization, event and historical_thread "
            "nodes where the source supports them, preserving aliases and relations. "
            "A story candidate can include event_dates and observations with evidence_indexes "
            "(zero-based positions in its own evidence_refs, default [0]); dates must retain "
            "precision, explicit calendar or unspecified, and exact printed date text. "
            "Use story candidate entity_keys to link only model-selected GraphBundle keys. "
            "These fields are stored with that same attributed story at source activation; "
            "no later copying of already read dates/numbers is needed. "
            "Web research can clarify current/historical names: record its URL and note "
            "in research_sources on the entity/alias, separately from exact book evidence. "
            "Map and coordinate fields are optional. Later model-selected map_refs or "
            "canonical_poi_ref enrich the SAME entity_id; they are not new local identities. "
            "For visitable or memorialized physical sites, also identify POIs during the "
            "same review. After source activation call poi_registry(search) for candidate "
            "real objects, then poi_registry(select or create) with the accepted RKB entity_id. "
            "Select an existing Street Story POI or create a Street Story candidate for "
            "a standing building, ruins, plaque, lost site or other grounded physical site. "
            "Do not turn every island, street or abstract topic into a POI. No automatic "
            "name-based merge; a candidate is not a verified historic assertion. "
            "For connected POIs use poi_context to retrieve related stories, people, events "
            "and exact source evidence under actor permissions. Missing geometry or a delayed "
            "POI owner must never block book activation. "
            "Do not generate one place per chunk or duplicate names. A unique "
            "Street Story POI is NOT required at book ingestion time: unresolved "
            "identity stays queued and must not block the source or Story Registry. "
            "Never invent coordinates, historical footprints, modern addresses, "
            "canonical POI IDs or time precision. If the page has no suitable "
            "sourced place, an empty graph candidate batch is fine. The accepted "
            "source activates the durable geo queue without a second model prompt, "
            "but this queue never decides identity automatically. The model selects existing "
            "local entities and external POI references explicitly; name matches remain search "
            "candidates. For already accepted material, graph_stage adds mentions and relations "
            "without reimporting, re-chunking or re-embedding the source. " +
            "Never infer that a source is public." + _answer_instructions
        ) if selected!='kaggle_source' else (
            "Mandatory import checklist:\n1. One reader; resume ingestion.\n2. Ordinary continuation: never blindly replay accepted pages; source_text verbatim from image; unclear [?], never guess.\n"
            "3. Semantic chunks across pages; complete BGE-M3 input at most 512 tokens.\n4. Contradictions only: disagreement_search/get/edit with exact evidence.\n"
            "5. Printed order via book_pages(cursor); next_cursor is a hint.\n6. On wait call status; on retry resend identical stage.\n"
            "7. Entities: evidence; imprint via catalog_update.\nFull rules in tool descriptions.\n"
        ),
        **kwargs,
    )

    if embedded_provider is not None:
        embedded_provider.register_routes(mcp)

    mcp._target_source_profile=selected=='kaggle_source'
    # Public previews use the existing source issuer and page renderer.
    mcp._target_media_available=(selected=='kaggle_source'
        and (getattr(backend,'illustration_renderer',None) is not None
             or getattr(backend,'public_media_gate',None) is not None))
    mcp._target_import_available = selected=='kaggle_source' and getattr(target_startup,'importer',None) is not None
    mcp._target_story_available = (selected=='kaggle_source' and target_startup.gate.story_supported())
    mcp._target_facts_available = (selected=='kaggle_source' and target_startup.gate.facts_supported())
    mcp._target_catalog_available = (selected=='kaggle_source' and target_startup.gate.catalog_supported())
    mcp._target_cases_available = (selected=='kaggle_source' and getattr(target_startup,'cases_backend',None) is not None)
    mcp._target_participants_available = (selected=='kaggle_source' and profile=='full'
        and target_startup.authority.participants is target_startup.config.participants)
    mcp._target_editorial_available = (selected=='kaggle_source' and getattr(target_startup,'editorial',None) is not None)
    mcp._target_graph_available = (selected=='kaggle_source' and target_startup.gate.graph_supported())
    mcp._target_geo_available = (selected=='kaggle_source' and getattr(target_startup,'geo_backend',None) is not None)
    mcp._target_startup=target_startup
    mcp._current_read_output_required = bool(getattr(backend, 'current_read_output_required', False))
    worker_queue = getattr(backend, 'worker_queue', None)
    if worker_queue is not None or os.getenv('RKB_BGE_QUEUE_PATH'):
        from .bge_queue import BgeQueue
        from .bge_broker import register_routes
        from .bge_channel import channel_route
        if worker_queue is None:
            worker_queue = BgeQueue(os.environ['RKB_BGE_QUEUE_PATH'])
        elif os.getenv('RKB_BGE_QUEUE_PATH'):
            from pathlib import Path
            if worker_queue.path.resolve() != Path(os.environ['RKB_BGE_QUEUE_PATH']).resolve():
                raise RuntimeError('backend and channel must share the same owned queue')
        register_routes(mcp,worker_queue)
        mcp._bge_request_activity=worker_queue.record_request_activity
        # PR301 adds this optional native route argument. Both merge orders
        # keep one bounded product sink and leave legacy channels unchanged.
        from inspect import signature
        channel_options = {'read_telemetry': read_telemetry}
        if selected=='kaggle_source' and target_startup.dataset_checkpoints is not None:
            # Keep local/STOP triggers and accept timer ticks initiated by the
            # current Kaggle runtime through this same authenticated channel.
            channel_options['before_stop']=target_startup.before_planned_stop
            channel_options['checkpoint_request']=target_startup.request_runtime_checkpoint
        if 'product_telemetry' in signature(channel_route).parameters:
            from .product_telemetry import get_product_telemetry
            channel_options['product_telemetry'] = get_product_telemetry()
        mcp._bge_channel_route = channel_route(worker_queue, **channel_options)

    if projects_hub_receiver is not None:
        from .projects_hub_reader import ProjectsHubReader, PATH
        if (selected != 'kaggle_source' or type(projects_hub_receiver) is not ProjectsHubReader
                or projects_hub_receiver.backend is not backend):
            raise RuntimeError('PH receiver requires the same configured target backend')
        mcp.custom_route(PATH, methods=['POST'])(projects_hub_receiver.__call__)

    if import_activity_receiver is not None:
        from .import_activity_reader import ImportActivityReader, PATH as ACTIVITY_PATH
        if (selected != 'kaggle_source' or type(import_activity_receiver) is not ImportActivityReader
                or target_startup.importer is None
                or import_activity_receiver.importer is not target_startup.importer):
            raise RuntimeError('import activity requires the current target importer')
        mcp.custom_route(ACTIVITY_PATH, methods=['GET'])(import_activity_receiver.__call__)

    if expert_evidence_receiver is not None:
        from .expert_evidence_receiver import ExpertEvidenceReceiver, PATH as EXPERT_PATH
        if (selected != 'kaggle_source' or type(expert_evidence_receiver) is not ExpertEvidenceReceiver
                or expert_evidence_receiver.backend is not backend
                or expert_evidence_receiver.authority is not target_startup.authority
                or expert_evidence_receiver.control.spool is not target_startup.config.spool):
            raise RuntimeError('expert evidence receiver requires exact existing target owners')
        mcp.custom_route(EXPERT_PATH, methods=['POST'])(expert_evidence_receiver.__call__)

    if expert_slack_ingress is not None:
        from .expert_slack_ingress import ExpertSlackIngress, PATH as SLACK_PATH
        if (selected != 'kaggle_source' or type(expert_slack_ingress) is not ExpertSlackIngress
                or expert_slack_ingress.control.spool is not target_startup.config.spool
                or expert_slack_ingress.control.people is not target_startup.config.participants):
            raise RuntimeError('Slack ingress requires exact existing target control owners')
        if not expert_slack_ingress.socket_only:
            mcp.custom_route(SLACK_PATH, methods=['POST'])(expert_slack_ingress.__call__)

    # Claim and result staging are a single opt-in capability, bound only to
    # an already provisioned original executor and exact signed ingress.
    # No context: no route, no implicit credentials, no provider send.
    if ((expert_claim_receiver is None)!=(expert_result_receiver is None)
            or (expert_claim_receiver is None)!=(expert_recovery_receiver is None)):
        raise RuntimeError('expert executor routes require one complete context')
    if expert_claim_receiver is not None:
        from .expert_executor_workflow import (
            BoundExpertClaimReceiver, ExpertExecutorResultReceiver,
            PATH as RESULT_PATH,
        )
        from .expert_executor_claim_receiver import PATH as CLAIM_PATH
        from .expert_executor_recovery_receiver import (
            ExpertExecutorRecoveryReceiver, PATH as RECOVERY_PATH,
        )
        if (selected!='kaggle_source'
                or type(expert_claim_receiver) is not BoundExpertClaimReceiver
                or type(expert_result_receiver) is not ExpertExecutorResultReceiver
                or type(expert_recovery_receiver) is not ExpertExecutorRecoveryReceiver
                or expert_slack_ingress is None
                or expert_claim_receiver.control is not expert_slack_ingress.control
                or expert_result_receiver.control is not expert_slack_ingress.control
                or expert_recovery_receiver.control is not expert_slack_ingress.control
                or expert_result_receiver.context is not expert_recovery_receiver.context
                or expert_result_receiver.context.credentials is not expert_claim_receiver.credentials):
            raise RuntimeError('expert executor routes must share signed ingress and context')
        mcp.custom_route(CLAIM_PATH, methods=['POST'])(expert_claim_receiver.__call__)
        mcp.custom_route(RESULT_PATH, methods=['POST'])(expert_result_receiver.__call__)
        mcp.custom_route(RECOVERY_PATH, methods=['POST'])(expert_recovery_receiver.__call__)

    # The same provisioned executor and original delivery authority serve both MCP tools.
    if expert_result_receiver is not None and expert_slack_ingress._reply is not None:
        receiver=expert_result_receiver
        delivery=receiver.context.delivery
        control=receiver.control
        credentials=receiver.context.credentials
        sender=expert_slack_ingress._reply.sender

        def installed_executor():
            token=get_access_token()
            if (token is None or token.subject!=credentials.service_id
                    or token.client_id!=credentials.service_id
                    or token.subject==control.people.owner):
                raise PermissionError("restricted executor MCP credential required")
            with control.corpus.connect() as db:
                control._service(db,credentials)
            return credentials

        @mcp.tool(name="expert_request_claim",title="Claim original Slack expert request",
                  description="Restricted installed executor only. Use returned original question and lease; never impersonate the Slack author.")
        async def expert_request_claim(request_id:str|None=None,
                                       lease_seconds:Annotated[int,Field(ge=1,le=300)]=240)->dict[str,Any]:
            credential=installed_executor()
            lease=await asyncio.to_thread(control.claim,credential,
                                          request_id=request_id,lease_seconds=lease_seconds)
            if lease["state"]=="leased":
                original=await asyncio.to_thread(control.claim_context,credential,
                    lease["request_id"],lease["generation"],lease["execution_token"])
                return dict(lease,input_text=original["input_text"],scope=original["scope"])
            return lease

        @mcp.tool(name="expert_request_result",title="Save and deliver correlated expert answer",
                  description="Restricted installed executor only. Reuse exact request/generation/token/text while Dataset result or receipt is pending; never send Slack directly.")
        async def expert_request_result(request_id:str,generation:int,
                                        execution_token:str,text:str)->dict[str,Any]:
            return await delivery.deliver_native_slack_result(
                receiver,installed_executor(),sender,request_id=request_id,
                generation=generation,execution_token=execution_token,text=text)

    @mcp.custom_route("/fast-tier/health", methods=["GET"])
    async def fast_tier_health(request: Request):
        encoder = getattr(backend, "embedder", None)
        if isinstance(encoder, LocalE5Embedder):
            status = await encoder.status()
            return JSONResponse({k:status[k] for k in ("configured","ready","retrieval_mode")},headers={"Cache-Control":"no-store"})
        return JSONResponse({"configured":False,"ready":False,"retrieval_mode":"lexical_only"},headers={"Cache-Control":"no-store"})


    @mcp.custom_route("/internal/street-story/poi-context", methods=["GET"])
    async def street_story_poi_context(request: Request):
        # Explicit single-owner service grant. Never accept the Street Story
        # device token, arbitrary actor IDs or forwarded end-user OAuth bearers.
        import hmac
        from .poi_registry_bridge import _owner_service, PoiRegistry
        try:
            _url, expected = _owner_service()
        except ValueError:
            return JSONResponse({"error":"bridge_unavailable"},status_code=503)
        bearer = request.headers.get("Authorization","")
        supplied = bearer[7:] if bearer.startswith("Bearer ") else ""
        if not supplied or not hmac.compare_digest(supplied,expected):
            return JSONResponse({"error":"service_auth_required"},status_code=401)
        actor=os.getenv("RKB_OWNER_SUBJECT","")
        if not actor or not hasattr(backend,"corpus"):
            return JSONResponse({"error":"scope_unavailable"},status_code=503)
        from .contracts import Principal
        principal=Principal(subject=actor,client_id="street-story-poi-reader",
                            issuer="trusted-service-grant",access_token="")
        try:
            poi_ref=str(request.query_params.get("poi_ref",""))[:140]
            value=await PoiRegistry(backend).context(principal,poi_ref,limit=8)
            return JSONResponse(value,headers={"Cache-Control":"no-store"})
        except (ValueError,LookupError):
            return JSONResponse({"error":"invalid_poi_ref"},status_code=422)

    # Optional narrow function-call bundles for the client application's own Live agent.
    # The default read-only Live surface above remains unchanged.
    story_profiles = {"full", "story_reader", "story_contributor", "story_editor"}
    if profile in story_profiles and mcp._target_cases_available:
        from .kaggle_case_tools import register_case_tools
        register_case_tools(mcp,target_startup.cases_backend,_principal)

    if mcp._target_participants_available:
        from .kaggle_participant_tools import register_participant_tools
        register_participant_tools(mcp,target_startup,_principal)

    if profile in story_profiles and mcp._target_graph_available:
        from .kaggle_source_graph_tools import register_source_graph_tools
        register_source_graph_tools(mcp,backend,getattr(target_startup,'geo_backend',None),_principal)

    if profile in story_profiles and mcp._target_geo_available:
        @mcp.tool(name='geo_lookup',title='Find retained private geographic identities',
            description='Exact normalized name and optional declared source year. Minimal legacy-unanchored provenance; '
                'canonical geometry and map layers remain with their owners. Unknown validity remains unknown.',
            annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
        async def native_geo_lookup(name:Annotated[str,Field(min_length=1,max_length=200)],
                year:Annotated[int,Field(ge=1,le=9999)]|None=None,
                limit:Annotated[int,Field(ge=1,le=3)]=3,cursor:str|None=None)->dict[str,Any]:
            return await target_startup.geo_backend.geo_lookup(name,_principal(),year=year,limit=limit,cursor=cursor)

        if not mcp._target_graph_available:
            @mcp.tool(name='graph_fetch',title='Read a retained geographic identity or metadata page',
                description='Exact private GEO entity UUID, with separately paginated minimal provenance, aliases, relations '
                    'and owner references. Old source text and graph discovery are unavailable.',
                annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
            async def native_geo_graph_fetch(entity_id:str,limit:Annotated[int,Field(ge=1,le=3)]=3,
                    cursor:str|None=None,category:Literal['owner_reference','provenance','alias','relation','source_geo_observation']|None=None,
                    discovery_job_id:str|None=None)->dict[str,Any]:
                return await target_startup.geo_backend.graph_fetch(entity_id,_principal(),limit=limit,cursor=cursor,
                    category=category,discovery_job_id=discovery_job_id)

        @mcp.tool(name='poi_context',title='Read retained links to a physical POI',
            description='Private RKB geographic identities linked to the exact existing Street Story POI key. '
                'Returns source locators and owner references; no migrated old book text or Story content.',
            annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
        async def native_geo_poi_context(poi_ref:str,limit:Annotated[int,Field(ge=1,le=3)]=3,
                cursor:str|None=None)->dict[str,Any]:
            return await target_startup.geo_backend.poi_context(poi_ref,_principal(),limit=limit,cursor=cursor)

    if profile in story_profiles and mcp._target_facts_available:
        @mcp.tool(name='story_calendar',title='Historical events on a calendar day',
            description='Native indexed source-attributed exact event dates, including facts without a Story. '
                'Explicit stated calendar; no publication/approximate date substitution or calendar conversion.',
            annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
        async def native_source_calendar(month:Annotated[int,Field(ge=1,le=12)],day:Annotated[int,Field(ge=1,le=31)],
                calendar:Literal['gregorian','julian','unspecified']='gregorian',
                limit:Annotated[int,Field(ge=1,le=10)]=3,cursor:str|None=None)->dict[str,Any]:
            return await backend.story_calendar(_principal(),month=month,day=day,calendar=calendar,limit=limit,cursor=cursor)

        @mcp.tool(name='story_observation_search',title='Find sourced numeric observations',
            description='Native exact metric/unit indexed source quantities, including facts without a Story. '
                'Preserves original wording and exact decimal strings; no aggregation, conversion or identity merge.',
            annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
        async def native_source_observations(metric_key:str,unit_code:str|None=None,
                limit:Annotated[int,Field(ge=1,le=10)]=3,cursor:str|None=None)->dict[str,Any]:
            return await backend.story_observation_search(_principal(),metric_key=metric_key,
                unit_code=unit_code,limit=limit,cursor=cursor)

        @mcp.tool(name='story_observation_compare',title='Check whether numeric series can be compared',
            description='Read two exact source observations linked to this Story and explain metric, unit, '
                'subject, method and period compatibility. No arithmetic, unit conversion or identity inference.',
            annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
        async def native_observation_compare(story_id:str,left_id:str,right_id:str)->dict[str,Any]:
            return await backend.story_observation_compare(story_id,left_id,right_id,_principal())

    if profile in story_profiles and mcp._target_story_available:
        @mcp.tool(name='story_get',title='Read saved source-bound narrative',
            description='Exact saved model-authored basic Variant body and default reference, with current source-access recheck. '
                        'Only compact/editorial views are supported; evidence/review/editing/private variants remain unavailable.',
            annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
        async def native_story_get(story_id:str,revision:int|None=None,
                view:str='compact',cursor:str|None=None,limit:Annotated[int,Field(ge=1,le=10)]=8,
                assertion_id:str|None=None,relation_id:str|None=None)->dict[str,Any]:
            return await backend.story_get(story_id,_principal(),revision=revision,view=view,cursor=cursor,
                limit=limit,assertion_id=assertion_id,relation_id=relation_id)

        @mcp.tool(name='story_search',title='Find saved source-bound narratives',
            description='Bounded indexed hybrid search over actual saved basic narrative bodies; no summary/body fallback.',
            annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
        async def native_story_search(query:str,filters:dict[str,str]|None=None,mode:str='hybrid',order:str='updated',
                limit:Annotated[int,Field(ge=1,le=5)]=3,cursor:str|None=None)->EvidenceSearchOutput:
            return await backend.story_search(query,_principal(),filters=filters,mode=mode,order=order,limit=limit,cursor=cursor)

        @mcp.tool(name='story_history',title='Read accepted narrative authorship',
            description='Bounded exact accepted source-import author/request/operation history with current source-access recheck.',
            annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
        async def native_story_history(story_id:str,from_revision:int|None=None,to_revision:int|None=None,
                limit:Annotated[int,Field(ge=1,le=10)]=10,cursor:str|None=None)->dict[str,Any]:
            return await backend.story_history(story_id,_principal(),from_revision=from_revision,to_revision=to_revision,
                limit=limit,cursor=cursor)

        @mcp.tool(name='story_variants',title='Read saved basic narrative variant',
            description='Exact shared basic Variant body/revision; alternate/private/editorial variants remain unavailable.',
            annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
        async def native_story_variants(story_id:str,limit:Annotated[int,Field(ge=1,le=10)]=10,
                cursor:str|None=None)->dict[str,Any]:
            return await backend.story_variants(story_id,_principal(),limit=limit,cursor=cursor)

    if profile in {'full','story_contributor','story_editor'} and mcp._target_editorial_available:
        @mcp.tool(name='story_edit',title='Apply atomic editorial changes',
            description='Revision-guarded native UpsertVariant with exact saved body. Currently one upsert_variant per operation; '
                'current per-Story editor grant is required, approvals are cleared, and original replay never reruns the model.',
            annotations=ToolAnnotations(read_only_hint=False,idempotent_hint=True,destructive_hint=False,open_world_hint=False))
        async def native_story_edit(story_id:str,expected_revision:Annotated[int,Field(ge=1)],
                operations:Annotated[list[UpsertVariant],Field(min_length=1,max_length=1)],
                idempotency_key:Key,reason:str|None=None)->dict[str,Any]:
            return await backend.story_edit(story_id,_principal(),expected_revision=expected_revision,operations=operations,
                idempotency_key=idempotency_key,reason=reason)

        @mcp.tool(name='story_access',title='Grant or revoke story capabilities',
            description='Only the current native Story owner/manager may change an explicit per-Story grant. Source access stays independent.',
            annotations=ToolAnnotations(read_only_hint=False,idempotent_hint=True,destructive_hint=False,open_world_hint=False))
        async def native_story_access(story_id:str,expected_revision:Annotated[int,Field(ge=1)],grantee_user_id:str,
                capability:Literal['viewer','contributor','researcher','editor','publisher','manager','revoke'],
                idempotency_key:Key)->dict[str,Any]:
            return await backend.story_access(story_id,_principal(),expected_revision=expected_revision,grantee_user_id=grantee_user_id,
                capability=capability,idempotency_key=idempotency_key)

    if profile in story_profiles and not mcp._target_story_available:
        if not hasattr(backend, "corpus"):
            if profile != "full":
                raise RuntimeError("Story Registry requires the existing SQLite authority")
        else:
            registry = StoryRegistry(backend.corpus)

            async def story_call(fn, *args, **kwargs):
                try:
                    return await asyncio.to_thread(fn, _principal(), *args, **kwargs)
                except StoryError as exc:
                    return {"error": {"code": exc.code, "message_ru": exc.message,
                                      "detail": exc.detail}}

            @mcp.tool(name="story_search", title="Find editorial stories",
                description="ACL-scoped compact editorial story search; story content and book evidence remain distinct.",
                annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False))
            async def story_search(query: str = "", filters: dict[str,str] | None = None,
                    mode: Literal["lexical","semantic","hybrid"] = "hybrid",
                    order: Literal["updated","potential"] = "updated",
                    limit: Annotated[int, Field(ge=1,le=20)] = 3,
                    cursor: str | None = None) -> dict[str,Any]:
                vector = None
                kaggle_state = None
                if mode == "lexical" or not query.strip():
                    raise ToolError("hybrid_search_required: provide a nonempty query and hybrid mode")
                mode = "hybrid"
                if mode != "lexical" and query.strip():
                    try:
                        from .bge_queue import BgeQueue
                        from .story_vector_index import query_vector
                        queue = BgeQueue(os.environ["RKB_BGE_QUEUE_PATH"])
                        vector, kaggle_state = await query_vector(
                            queue, _principal().subject, query.strip())
                    except Exception as error:
                        # Local BGE is deliberately forbidden. If Kaggle has
                        # not answered, never label a lexical result semantic.
                        kaggle_state = "kaggle_unavailable"
                        logging.getLogger(__name__).warning(json.dumps({
                            "event": "story_kaggle_query_degraded",
                            "error_type": type(error).__name__,
                        }))
                if vector is None:
                    return {"status": "unavailable", "reason": "hybrid_search_required",
                            "kaggle_query_state": kaggle_state or "kaggle_unavailable"}
                result = await story_call(
                    registry.search, query, filters, mode, order, limit, cursor, vector)
                if isinstance(result, dict) and "error" not in result:
                    if result.get("retrieval_mode") not in {"story_bge_lexical", "story_bge_lexical_partial"}:
                        return {"status": "unavailable", "reason": "hybrid_search_required",
                                "kaggle_query_state": kaggle_state or "projection_unavailable"}
                    result["kaggle_query_state"] = kaggle_state
                return result

            @mcp.tool(name="story_calendar", title="Historical events on a calendar day",
                description="SQL exact-day filter over CURRENT source-attributed event dates; "
                            "calendar=gregorian, julian or unspecified is explicit. "
                            "No year-only, approximate, publication-date or inferred conversions. "
                            "Returns short proof locators and a bounded ACL-scoped cursor.",
                annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False))
            async def story_calendar(
                    month: Annotated[int, Field(ge=1,le=12)],
                    day: Annotated[int, Field(ge=1,le=31)],
                    calendar: Literal["gregorian","julian","unspecified"] = "gregorian",
                    limit: Annotated[int, Field(ge=1,le=10)] = 3,
                    cursor: str | None = None) -> dict[str,Any]:
                return await story_call(registry.calendar, month, day,
                                        calendar, limit, cursor)

            @mcp.tool(name="story_observation_search", title="Find sourced numeric observations",
                description="Exact indexed metric_key and optional unit_code. "
                            "No aggregation, no automatic conversion or identity merge. "
                            "Returns bounded, ACL-checked original source evidence.",
                annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
            async def story_observation_search(
                    metric_key: str,
                    unit_code: str | None = None,
                    limit: Annotated[int,Field(ge=1,le=10)] = 3,
                    cursor: str | None = None) -> dict[str,Any]:
                return await story_call(registry.observation_search,
                                        metric_key,unit_code,limit,cursor)

            @mcp.tool(name="story_observation_compare", title="Check whether numeric series can be compared",
                description="Read and explain why two existing sourced observations do "
                            "or do not have commensurate metrics and units. "
                            "No arithmetic until subject identity is independently reviewed.",
                annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
            async def story_observation_compare(
                    story_id: str,left_id: str,right_id: str) -> dict[str,Any]:
                return await story_call(registry.observation_compare,
                                        story_id,left_id,right_id)

            @mcp.tool(name="story_get", title="Read sourced stories and bounded evidence",
                description="Read one authorized story. For large cross-book dossiers use "
                            "view=evidence_page, assertion_page, assessments_page, event_dates_page, "
                            "observations_page, relation_history_page "
                            "or relation_reviews_page (requires relation_id) with a "
                            "revision-bound cursor and limit; sources are derived from actual "
                            "evidence/dependencies, including controlled merges.",
                annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False))
            async def story_get(story_id: str, revision: int | None = None,
                    view: Literal["compact","editorial","evidence","review",
                                  "evidence_page","assertion_page","assessments_page","sources_page",
                                  "relations_page","relation_history_page","relation_reviews_page",
                                  "event_dates_page","event_date_history_page",
                                  "observations_page","observations_history_page"] = "compact",
                    cursor: str | None = None, limit: Annotated[int, Field(ge=1,le=10)] = 8,
                    assertion_id: str | None = None,
                    relation_id: str | None = None) -> dict[str,Any]:
                return await story_call(registry.get, story_id, revision, view, cursor,
                                        limit, assertion_id, relation_id)

            @mcp.tool(name="story_history", title="Read story change history",
                description="Bounded version authorship and actions, with current source-access recheck.",
                annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False))
            async def story_history(story_id: str, from_revision: int | None = None,
                    to_revision: int | None = None, limit: Annotated[int,Field(ge=1,le=20)]=10,
                    cursor: str | None = None) -> dict[str,Any]:
                return await story_call(registry.history, story_id, from_revision, to_revision, cursor, limit)

            @mcp.tool(name="story_validate", title="Check editorial readiness",
                description="Read-only structural check. Text matching is not semantic or historical verification.",
                annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False))
            async def story_validate(story_id: str,
                    variant_revision_ids: list[dict[str,str|int]] | None = None) -> dict[str,Any]:
                return await story_call(registry.validate, story_id, variant_revision_ids)

            @mcp.tool(name="story_job_get", title="Inspect extraction and reconciliation state",
                description="Persisted bounded progress and paginated proposal IDs. "
                            "awaiting_agent means an external model must continue.",
                annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False))
            async def story_job_get(job_id: str, cursor: str | None = None,
                    limit: Annotated[int,Field(ge=1,le=10)]=5,
                    proposal_id: str | None = None) -> dict[str,Any]:
                return await story_call(registry.job_get, job_id, cursor, limit, proposal_id)

            # Geography is a separate bounded SQLite outbox, not the older
            # BGE graph-discovery queue. Full/story readers may inspect scoped
            # source mentions; writes remain contributor/editor only.
            from .geo_resolution import GeoQueue,GeoError
            geo_queue=GeoQueue(backend.corpus)

            async def geo_call(fn,*args):
                try:
                    return await asyncio.to_thread(fn,_principal(),*args)
                except GeoError as exc:
                    return {"error":{"code":exc.code,
                            "message_ru":"Географическое действие недоступно или устарело"}}

            @mcp.tool(name="geo_status",title="Read geographic resolution queue and receipts",
                description="Authorized own source-backed geo intents and up to 10 "
                            "versioned attempts. No original chunk text or cartographic raster. "
                            "Unresolved is not absence of the historical place.",
                annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
            async def geo_status(request_id:str|None=None,entity_id:str|None=None,
                    limit:Annotated[int,Field(ge=1,le=10)]=5)->dict[str,Any]:
                return await geo_call(geo_queue.status,request_id,entity_id,limit)

            @mcp.tool(name="geo_receipt",title="Read a durable geographic mutation receipt",
                description="Authenticated lookup of an exact command receipt after "
                            "a lost response; never replays external operations.",
                annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
            async def geo_receipt(idempotency_key:str)->dict[str,Any]:
                return await geo_call(geo_queue.receipt,idempotency_key)

            @mcp.tool(name="geo_lookup",title="Find exact sourced place mentions with optional year",
                description="Fast exact normalized-name source lookup, actor-scoped. "
                            "Unknown temporal validity stays unknown; no radius, polygon "
                            "membership or accepted historical layer is implied.",
                annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
            async def geo_lookup(name:Annotated[str,Field(min_length=1,max_length=200)],
                    year:Annotated[int,Field(ge=1,le=9999)]|None=None,
                    limit:Annotated[int,Field(ge=1,le=10)]=3)->dict[str,Any]:
                return await geo_call(geo_queue.lookup,name,year,limit)

            if profile in {"full","story_contributor","story_editor"}:
                @mcp.tool(name="geo_request",title="Ensure an accepted source graph place has a queued geo intent",
                    description="Idempotently enqueue at most 20 exact owned source mentions "
                                "of one existing POI reference. No external cartography calls "
                                "or source reimport; normal graph staging also enqueues automatically.",
                    annotations=ToolAnnotations(read_only_hint=False,idempotent_hint=True,
                                                destructive_hint=False,open_world_hint=False))
                async def geo_request(entity_id:str,
                        cursor:str|None=None,
                        limit:Annotated[int,Field(ge=1,le=20)]=20)->dict[str,Any]:
                    return await geo_call(geo_queue.enqueue_existing,entity_id,cursor,limit)

                @mcp.tool(name="geo_claim",title="Claim bounded geo resolution jobs",
                    description="Lease/fence up to five jobs across source documents. "
                                "The authenticated source owner, not the model, sets scope. "
                                "Return original name, source refs, dependency revisions; "
                                "never return source text or private chunks.",
                    annotations=ToolAnnotations(read_only_hint=False,
                                                destructive_hint=False,open_world_hint=False))
                async def geo_claim(limit:Annotated[int,Field(ge=1,le=5)]=3,
                                    lease_seconds:Annotated[int,Field(ge=15,le=180)]=90)->dict[str,Any]:
                    return await geo_call(geo_queue.claim,limit,lease_seconds)

                @mcp.tool(name="geo_stage",title="Stage one fenced source-grounded place proposal",
                    description="Typed cartography.resolve.v1-compatible candidate/unresolved proposal. "
                                "Live Street Story owner binding is rechecked on apply. "
                                "No map geometry acceptance or public source transmission.",
                    annotations=ToolAnnotations(read_only_hint=False,idempotent_hint=True,
                                                destructive_hint=False,open_world_hint=False))
                async def geo_stage(attempt_id:str,lease_token:str,
                        lease_fence:Annotated[int,Field(ge=1)],
                        proposal:GeoProposal,
                        idempotency_key:Annotated[str,Field(min_length=8,max_length=128)]
                        )->dict[str,Any]:
                    return await geo_call(geo_queue.stage,attempt_id,lease_token,
                                          lease_fence,proposal,idempotency_key)

                @mcp.tool(name="geo_apply",title="Apply a fenced place candidate with durable receipt",
                    description="Revalidate exact source evidence, OAuth actor and Street Story "
                                "read-only owner alias. Update only the same RKB graph node, "
                                "never a different canonical ID or a Story revision. "
                                "Replay returns the previous durable receipt.",
                    annotations=ToolAnnotations(read_only_hint=False,idempotent_hint=True,
                                                destructive_hint=False,open_world_hint=False))
                async def geo_apply(attempt_id:str,lease_token:str,
                        lease_fence:Annotated[int,Field(ge=1)],
                        idempotency_key:Annotated[str,Field(min_length=8,max_length=128)]
                        )->dict[str,Any]:
                    return await geo_call(geo_queue.apply,attempt_id,lease_token,
                                          lease_fence,idempotency_key)

                @mcp.tool(name="geo_recheck",title="Schedule relevant changed-owner or map dependency",
                    description="Create one new attempt for exact matching place names "
                                "when an owner POI or map layer revision changes. This is "
                                "not an assertion that a cartographic layer was accepted.",
                    annotations=ToolAnnotations(read_only_hint=False,idempotent_hint=True,
                                                destructive_hint=False,open_world_hint=False))
                async def geo_recheck(
                    name:Annotated[str,Field(min_length=3,max_length=200)],
                    dependency_kind:Literal["owner_poi","cartography_layer"],
                    dependency_ref:Annotated[str,Field(min_length=1,max_length=160)],
                    dependency_revision:Annotated[str,Field(min_length=1,max_length=128)],
                    limit:Annotated[int,Field(ge=1,le=30)]=20)->dict[str,Any]:
                    return await geo_call(geo_queue.recheck,name,dependency_kind,
                                          dependency_ref,dependency_revision,limit)

            @mcp.tool(name="entity_list", title="Find existing people, organizations and locations",
                description="Authorized bounded entity list, not a complete claim of book coverage.",
                annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False))
            async def entity_list(document_ids: list[str] | None = None, kinds: list[str] | None = None,
                    query: str = "", limit: Annotated[int,Field(ge=1,le=50)]=20,
                    cursor: str | None = None) -> dict[str,Any]:
                return await story_call(registry.entity_list, document_ids, kinds, query, cursor, limit)

            @mcp.tool(name="corpus_read", title="Read accepted passages and exact source evidence",
                description="Review up to 20 accepted source chunks and their exact printed page/region texts; "
                            "use source_regions page_id, region_id and original excerpt as proof "
                            "for grounded_candidates in story_extract(stage). No server-side model.",
                annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False))
            async def corpus_read(document_id: str, source_revision: Annotated[int,Field(ge=1)],
                    cursor: str | None = None, limit: Annotated[int,Field(ge=1,le=20)]=10) -> dict[str,Any]:
                return await story_call(registry.corpus_read, document_id, source_revision, cursor, limit)

            if profile in {"full", "story_contributor", "story_editor"}:
                @mcp.tool(name="story_create", title="Save a story seed",
                    description="Persist an unknown-origin seed or candidate, with actor taken only from OAuth.",
                    annotations=ToolAnnotations(read_only_hint=False, idempotent_hint=True, destructive_hint=False, open_world_hint=False))
                async def story_create(seed: SeedInput, idempotency_key: Key,
                        workspace_id: str | None = None,
                        source_refs: list[SourceRef] | None = None,
                        metadata: StoryMetadata | None = None) -> dict[str,Any]:
                    return await story_call(registry.create, seed, metadata, workspace_id, source_refs, idempotency_key)

                @mcp.tool(name="story_edit", title="Apply atomic editorial changes",
                    description="Typed, revision-guarded changes; cannot approve a variant.",
                    annotations=ToolAnnotations(read_only_hint=False, idempotent_hint=True, destructive_hint=False, open_world_hint=False))
                async def story_edit(story_id: str, expected_revision: Annotated[int,Field(ge=1)],
                        operations: Annotated[list[StoryOperation], Field(min_length=1,max_length=12)],
                        idempotency_key: Key, reason: str | None = None) -> dict[str,Any]:
                    return await story_call(registry.edit, story_id, expected_revision, operations, idempotency_key, reason)

                @mcp.tool(name="story_archive", title="Archive or restore an editorial story",
                    description="Reversible, idempotent archive/restore, no physical erasure.",
                    annotations=ToolAnnotations(read_only_hint=False, idempotent_hint=True, destructive_hint=False, open_world_hint=False))
                async def story_archive(story_id: str, expected_revision: Annotated[int,Field(ge=1)],
                        idempotency_key: Key, action: Literal["archive","restore"]="archive") -> dict[str,Any]:
                    return await story_call(registry.archive, story_id, expected_revision, action, idempotency_key)

                @mcp.tool(name="story_source_register", title="Register immutable testimony",
                    description="Persist external note provenance once; books are referenced by existing document IDs.",
                    annotations=ToolAnnotations(read_only_hint=False, idempotent_hint=True, destructive_hint=False, open_world_hint=False))
                async def story_source_register(source: RegisteredSource, idempotency_key: Key) -> dict[str,Any]:
                    return await story_call(registry.register_source, source, idempotency_key)

                @mcp.tool(name="story_extract", title="Extract evidence-backed stories from accepted books",
                    description="One model reads corpus_read page/region evidence and stages "
                                "up to 10 grounded_candidates per leased source batch with exact "
                                "page_id, region_id and original_excerpt. Server verifies all "
                                "proof, deduplicates, and atomically saves attributed candidates "
                                "with claim and evidence. No hidden LLM calls; legacy seed path "
                                "remains supported. Model must continue until the job is done.",
                    annotations=ToolAnnotations(read_only_hint=False, idempotent_hint=True, destructive_hint=False, open_world_hint=False))
                async def story_extract(request: ExtractRequest, idempotency_key: Key) -> dict[str,Any]:
                    return await story_call(registry.extract, request, idempotency_key)

                @mcp.tool(name="story_reconcile", title="Reconcile source-backed episodes across books",
                    description="Durable next/start/enqueue/claim/stage/apply/cancel workflow. " +
                                "After book_ingest finalize or story_extract, next yields the next "
                                "accepted pending story and resumes unfinished runs without original chat history. "
                                "The same calling model searches story_search and knowledge_search, "
                                "compares exact original evidence via story_get evidence_page and "
                                "corpus_read, and saves a typed proposal. Application checks exact "
                                "story/source revisions, rights and reviewer intent before attaching "
                                "another source or linking episodes without automatic merge. "
                                "Never infer historical truth or independence from a mere quote match.",
                    annotations=ToolAnnotations(read_only_hint=False, idempotent_hint=True,
                                                destructive_hint=False, open_world_hint=False))
                async def story_reconcile(request: ReconcileRequest, idempotency_key: Key) -> dict[str,Any]:
                    from .story_reconcile import StoryReconciler
                    return await story_call(StoryReconciler(registry).dispatch, request, idempotency_key)

            if profile in {"full", "story_editor"}:
                @mcp.tool(name="story_transition", title="Review or approve chosen story variants",
                    description="Checks exact variant revisions, reviewer decision, source provenance and permissions.",
                    annotations=ToolAnnotations(read_only_hint=False, idempotent_hint=True, destructive_hint=False, open_world_hint=False))
                async def story_transition(story_id: str, expected_revision: Annotated[int,Field(ge=1)],
                        target_state: Literal["candidate","researching","drafting","review","publish_ready","deferred","rejected"],
                        idempotency_key: Key, variant_revision_ids: list[dict[str,str|int]] | None = None,
                        review: ReviewDecision | None = None) -> dict[str,Any]:
                    return await story_call(registry.transition, story_id, expected_revision,
                                            target_state, variant_revision_ids, review, idempotency_key)

                @mcp.tool(name="story_merge", title="Merge related story seeds",
                    description="Explicit revision-guarded merge, preserving original story references.",
                    annotations=ToolAnnotations(read_only_hint=False, idempotent_hint=True, destructive_hint=False, open_world_hint=False))
                async def story_merge(target_id: str, source_ids: Annotated[list[str],Field(min_length=1,max_length=10)],
                        expected_revisions: dict[str,int], reason: str,
                        idempotency_key: Key) -> dict[str,Any]:
                    return await story_call(registry.merge, target_id, source_ids, expected_revisions, reason, idempotency_key)

                @mcp.tool(name="story_access", title="Grant or revoke story capabilities",
                    description="Only authorized story owner/manager can change per-story grants; source ACL remains independent.",
                    annotations=ToolAnnotations(read_only_hint=False, idempotent_hint=True, destructive_hint=False, open_world_hint=False))
                async def story_access(story_id: str, expected_revision: Annotated[int,Field(ge=1)],
                        grantee_user_id: str, capability: Literal[
                            "viewer","contributor","researcher","editor","publisher","manager","revoke"],
                        idempotency_key: Key) -> dict[str,Any]:
                    return await story_call(registry.access, story_id, expected_revision,
                                            grantee_user_id, capability, idempotency_key)

                @mcp.tool(name="story_export", title="Export an approved story variant",
                    description="Read-only attribution-aware package; does not send or publish.",
                    annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False))
                async def story_export(story_id: str, variant_revision_id: str,
                        target: Literal["editorial","social","video","narration"]="editorial") -> dict[str,Any]:
                    return await story_call(registry.export, story_id, variant_revision_id, target)

                @mcp.tool(name="story_publication_record", title="Record a reported publication",
                    description="Persist a separately observed publication; never sends content or self-verifies provider.",
                    annotations=ToolAnnotations(read_only_hint=False, idempotent_hint=True, destructive_hint=False, open_world_hint=False))
                async def story_publication_record(story_id: str, variant_revision_id: str,
                        publication: dict[str,str], idempotency_key: Key) -> dict[str,Any]:
                    return await story_call(registry.publication_record, story_id, variant_revision_id,
                                            publication, idempotency_key)

    if profile.startswith("story_"):
        return mcp

    if selected == 'kaggle_source':
        @mcp.tool(name='startup_status',title='Check Regional Knowledge startup',
            description='Wait up to about 40 seconds for an existing cold start and recheck its ref. If still pending, call startup_status again in THIS turn without asking the user to repeat. Once ready, repeat the exact original search; this status never replays it.',
            annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False))
        async def startup_status(startup_ref: str) -> StartupStatus:
            status=await backend.startup_status(startup_ref,_principal())
            if status.status!='pending':return status
            await asyncio.sleep(40)
            return await backend.startup_status(startup_ref,_principal())

    if selected == 'kaggle_source':
        @mcp.tool(name='source_unit_export',title='Export a complete source article as PDF',
            description=('Export one complete accepted source article/chapter to a real PDF with '
                'unchanged original text and verified bibliography. Use book_find(view=units) when available '
                'to select its source_id and article_id. Returns a standard MCP embedded PDF '
                'resource (application/pdf) for any MCP client, not a Slack upload. '
                'Optional annotation_ru (1–2 Russian paragraphs) and translation_ru '
                '(full Russian translation, when original is not Russian) must be supplied '
                'by the calling model, never generated in Kaggle. Original author text '
                'remains first and exact. A PDF over the 256 KiB transport limit fails '
                'with pdf_transport_limit without truncation. '
                'An incomplete article returns unit_not_ready; continue book_ingest first.'),
            annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False))
        async def source_unit_export(source_id: str, article_id: str,
                annotation_ru: str | None = None, translation_ru: str | None = None) -> CallToolResult:
            return await backend.source_unit_export(source_id,article_id,_principal(),
                annotation_ru=annotation_ru,translation_ru=translation_ru)

    if profile == "live":
        @mcp.tool(
            name="knowledge_search",
            title="Search regional knowledge",
            description=(
                "Return a bounded evidence pack from accessible regional books and journals. "
                "When Kaggle returns pending with startup_ref, immediately relay startup.message_ru and any measured ETA (startup.eta_seconds; never invent one); "
                "stay in this turn, keep calling startup_status with the same startup_ref until ready, then rerun this exact search with its original arguments. The original read was not queued; do not mint a second launch or retry UNKNOWN effects. Do not ask the user to repeat." + (_answer_instructions if selected == 'kaggle_source' else '')
            ),
            annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False),
        )
        async def knowledge_search(
            query: str,
            max_evidence: Annotated[int, Field(ge=1, le=10)] = 3,
            main_job_id: str | None = None,
            document_ids: list[str] | None = None,
        ) -> EvidenceSearchOutput:
            return _require_hybrid_read(await read_telemetry.measure("knowledge_search", backend.search_evidence(
                query.strip(),
                _principal(),
                max_evidence=max_evidence,
                **({'main_job_id': main_job_id} if main_job_id else {}),
                **({'document_ids': document_ids} if document_ids is not None else {}),
            )))

        if selected != 'kaggle_source':return mcp

    _search_policy = (
        "Search/fetch checklist:\n"
        "1. Identify subject, required parts, named book, period and ambiguity. First search in the user's language; for a named book use document_ids immediately, not a broad search.\n"
        "2. Read inline search text, provenance, incomplete and next_id. After EACH read check all parts, identity, negations and caveats; stop when evidence is sufficient.\n"
        "3. For ONE gap choose ONE action: fetch(id=next_id) if present, fetch using the hit's id if incomplete without next_id, or neighboring source pages for cut-off context; or separately search in source language/rephrase for missing terms. Never mix languages in one query.\n"
        "4. For ambiguity ask a short OPEN question about time, role or book. OR combines evidence; AND needs one entity; missing hits do not prove NOT; no final XOR filter.\n"
        "5. Stop when sufficient or after at most 6 sequential search/fetch calls (startup_status checks for the same cold start do not count). At the limit give the evidenced part and remaining question, not 'nothing in the corpus'; distinguish failed/pending reads.\n"
        "6. Answer in 1-4 sentences in the question's language; for German questions, answer in German then immediately translate into Russian; cite ALL supporting passages (author, book, year, printed page or scan); attribute disagreements, quote only on request; do not add details absent from read passages (e.g. modern place names), and if the user requests them, explicitly label them as outside the cited sources.\n"
    )

    @mcp.tool(
        title="Search regional knowledge",
        description=(
            "Search accessible regional books and journals. Results include citable IDs/URLs; "
            "source-backed hits include bounded text, provenance, incomplete and next_id. "
            "Search hits may include illustrations; call illustration_fetch with that id. "
            "Use fetch(id=next_id) only when needed to continue an incomplete hit; fetch also reads neighboring pages. "
            "If Kaggle returns pending with startup_ref, immediately relay startup.message_ru and any measured ETA (startup.eta_seconds; never invent one); stay in this turn, keep calling startup_status with the same startup_ref until ready, then rerun this exact search with its original arguments and answer. The original read was not queued; do not mint a second launch or retry UNKNOWN effects. Do not ask the user to repeat.\n" + _search_policy + (_answer_instructions if selected == 'kaggle_source' else '')
        ),
        annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False),
    )
    async def search(query: str, main_job_id: str | None = None, aliases: list[dict[str,str]] | None = None,
                     document_ids: list[str] | None = None, top_k: Annotated[int, Field(ge=1, le=10)] = 3) -> SearchOutput:
        options={}
        if document_ids is not None:options['document_ids']=document_ids
        if selected=='kaggle_source':options['top_k']=top_k
        elif top_k!=3:raise ToolError('{"status":"unavailable","reason":"unsupported_target_search_option"}')
        if main_job_id:options['main_job_id']=main_job_id
        if aliases:options['aliases']=aliases
        return _require_hybrid_read(await read_telemetry.measure("search", backend.search(query.strip(), _principal(),**options)))

    @mcp.tool(
        title="Fetch regional evidence",
        description=(
            "Fetch evidence for an ID returned by search, including source provenance. "
            "A bounded source passage includes explicit offsets and next_id when more text "
            "or bibliography remains; when needed follow next_id until evidence suffices, continuation_complete or the call budget. "
            "For native accepted chunk review, omit id and provide source_id, page_start, page_end "
            "(inclusive zero-based physical page indexes; maximum four pages). Returns ordered "
            "chunk_id, text, pages, regions with exact Unicode offsets and next_after_ordinal "
            "for continuation. The same fetch authorization applies. Follow the search checklist."
        ),
        annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False),
    )
    async def fetch(
        id: str | None = None,
        source_id: str | None = None,
        page_start: Annotated[int | None, Field(ge=0, le=2499)] = None,
        page_end: Annotated[int | None, Field(ge=0, le=2499)] = None,
        after_ordinal: Annotated[int | None, Field(ge=0)] = None,
        limit: Annotated[int, Field(ge=1, le=8)] = 8,
    ) -> FetchOutput | FetchChunksOutput:
        # Both read modes resolve the same principal and use the same final
        # authorized output-issuance boundary. No legacy cross-backend fallback.
        if source_id is not None:
            if id is not None or page_start is None or page_end is None:
                raise ToolError('{"status":"invalid_query","reason":"invalid_input"}')
            if selected != 'kaggle_source':
                raise ToolError('{"status":"unavailable","reason":"native_chunks_unavailable"}')
            result=FetchChunksOutput.model_validate(await backend.fetch_chunks(
                _principal(),source_id=source_id,page_start=page_start,page_end=page_end,
                after_ordinal=after_ordinal,limit=limit))
            from .product_telemetry import import_metadata
            import_metadata(source_id=source_id,chunk_count=len(result.chunks),has_more=result.has_more)
            return result
        if id is None or any(value is not None for value in (page_start,page_end,after_ordinal)):
            raise ToolError('{"status":"invalid_query","reason":"invalid_input"}')
        return await backend.fetch(id, _principal())

    if profile == 'live':return mcp

    from .illustration_ui import (
        ILLUSTRATION_UI_URI, ILLUSTRATION_UI_MIME,
        ILLUSTRATION_UI_META, ILLUSTRATION_UI_HTML,
    )

    @mcp.resource(
        ILLUSTRATION_UI_URI, name="illustration-viewer",
        title="Иллюстрация из книги", mime_type=ILLUSTRATION_UI_MIME,
        meta=ILLUSTRATION_UI_META,
    )
    def illustration_viewer() -> str:
        return ILLUSTRATION_UI_HTML

    @mcp.tool(title='Read an authorized illustration', description='Return the canonical source crop and labelled caption/model-observation metadata. Model observation is not printed evidence. No OCR or inference.', annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False), meta={
        "ui": {"resourceUri": ILLUSTRATION_UI_URI},
        "openai/outputTemplate": ILLUSTRATION_UI_URI,
    })
    async def illustration_fetch(id: str) -> list[TextContent | ImageContent]:
        if selected == 'kaggle_source':
            # EXISTING tool name, but the installed target may only disclose
            # pixels after its current native gate and final MCP issuance.
            # Never fall back to the unrelated legacy Supabase/Vibe reader.
            return await backend.illustration_fetch(id, _principal())
        import base64
        from .illustrations import fetch_crop
        metadata, data, mime = await fetch_crop(backend, _principal(), id)
        return [TextContent(type='text', text=json.dumps(metadata, ensure_ascii=False)),
                ImageContent(type='image', data=base64.b64encode(data).decode(), mimeType=mime)]

    @mcp.tool(title="Browse and correct the source catalog", description="List/find/get accessible books, journal issues and articles; cover returns a real cover/title page. Update corrects owned source descriptive metadata at expected_revision without reimport or changing source/ACL/vectors. For fragments label form explicitly; do not invent issue details. Article boundaries use book_ingest start with parent_id and exact region_ids. Empty query lists sources; cursor paginates.", annotations=ToolAnnotations(read_only_hint=False, destructive_hint=False, idempotent_hint=True, open_world_hint=False))
    async def catalog(command: Literal['list','find','get','cover','update'] = 'list', query: str = '', document_id: str | None = None, kind: Literal['book','journal_issue','article'] | None = None, cursor: str | None = None, limit: Annotated[int, Field(ge=1,le=100)] = 20, metadata: CatalogUpdateInput | None = None) -> dict[str,Any] | list[TextContent | ImageContent]:
        method=getattr(backend,'catalog',None)
        if method is None:raise RuntimeError('SQLite catalog is not enabled')
        if command in ('get','cover','update') and not document_id:raise ValueError('document_id required')
        if command == 'update':
            if metadata is None:raise ValueError('metadata correction required')
            update = getattr(backend, 'catalog_update', None)
            if update is None:raise RuntimeError('catalog updates require SQLite authority')
            return await update(_principal(), document_id, metadata)
        if metadata is not None:raise ValueError('metadata is only accepted by update')
        if command=='cover':
            import base64
            from .catalog_components import cover
            metadata,data=await cover(backend,_principal(),document_id)
            result=[TextContent(type='text',text=json.dumps(metadata,ensure_ascii=False))]
            if data:result.append(ImageContent(type='image',data=base64.b64encode(data).decode(),mimeType='image/webp'))
            return result
        return await method(_principal(),query,limit=limit,cursor=cursor,kind=kind,document_id=document_id if command=='get' else None)

    @mcp.tool(title="Verify a printed source quote", description="Render only the requested source page with validated yellow stripes. Native text first; optional bounded Flash-Lite scan reader. Original source ownership is required; failure leaves normal fetch available.", annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False))
    async def source_proof(id: str, quote: Annotated[str,Field(min_length=1,max_length=3000)], physical_page_index: Annotated[int,Field(ge=0)] | None = None) -> list[TextContent | ImageContent]:
        import base64
        from .quote_proof import source_proof as prove
        metadata,data=await prove(backend,_principal(),id,quote,physical_page_index)
        result=[TextContent(type='text',text=json.dumps(metadata,ensure_ascii=False))]
        if data:result.append(ImageContent(type='image',data=base64.b64encode(data).decode(),mimeType='image/webp'))
        return result

    @mcp.tool(
        name="book_find",
        title="Find an existing book",
        description=(
            "Deterministically find accessible books by title or author before reprocessing. "
            "Returns compact document metadata only. If several plausible matches remain, "
            "ask the user which book they mean using title, author and year; do not ask for document UUIDs. "
            "For an already selected exact source_id, view=units returns model-authored "
            "chapter/article/section boundaries in original region reading order, without "
            "guessing missing ends; incomplete units report unit_not_ready."
        ),
        annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False),
    )
    async def book_find(query: str = '', limit: Annotated[int, Field(ge=1, le=8)] = 8,
                        view: Literal['catalog','units'] = 'catalog',
                        source_id: str | None = None,
                        after_ordinal: Annotated[int, Field(ge=0)] | None = None
                        ) -> dict[str, Any]:
        if view == 'units':
            if (selected != 'kaggle_source' or source_id is None or query.strip()):
                raise ToolError('unit_view_requires_exact_native_source_without_query')
            return await backend.source_units(source_id,_principal(),
                after_ordinal=after_ordinal,limit=limit)
        if source_id is not None or after_ordinal is not None:
            raise ToolError('catalogue_search_cannot_mix_with_unit_selector')
        found = await backend.book_find(
            query.strip(),
            _principal(),
            limit=max(1, min(int(limit), 8)),
        )
        # A union return type makes MCP wrap the schema in {"result": ...}.
        return found.model_dump(mode='json')

    IngestCommand = (Literal['start', 'stage', 'validate', 'finalize', 'status']
        if selected == 'kaggle_source' else
        Literal['start', 'reprocess', 'rechunk', 'stage', 'validate', 'finalize', 'status'])

    @mcp.tool(
        title=("Import and continue a scanned book" if selected=='kaggle_source'
            else "Add, reprocess or continue a book"),
        description=((
            "Carry one book/journal ingestion goal. For the configured Kaggle native target, PDF/DjVu originals "
            "may be up to 128 MiB and 2500 physical pages subject to verified intake; each native stage "
            "contains at most 8 selected, model-reviewed pages (not an 8-page book limit). "
            "Ordinary owner-only start needs no per-book public_rights declaration; owner-approved legal "
            "attestation is retained in the existing source envelope for shared search. Optional "
            "source_import.public_rights stays a compatibility input, not a second legal approval. "
            "For a book found on a library/catalogue website, inspect the supplied page with the available "
            "web/browser tools, follow the site's own download link to a direct public HTTPS PDF/DjVu file, "
            "and check that its title and edition match the requested book. Pass only that direct file URL "
            "as source_url; do not pass the landing page, online reader page or a redirect URL. The existing "
            "Kaggle downloader does not follow redirects. If no direct public PDF/DjVu is available, report "
            "that blocker instead of claiming the book was registered. Use only observed bibliographic "
            "metadata and leave unknown fields unset. "
            "Owner authentication does not bypass other access grants or make private Case data public. "
            "Pass the optional top-level source_import or compatible metadata.source_import, not both. "
            "When sufficient evidence supports an authored narrative, supply "
            "story_candidates.basic_variant.body and evidence-mapped blocks for the complete body. "
            "Otherwise OMIT basic_variant, explicitly set narrative_outcome=needs_context or facts_only, "
            "and preserve the evidence gap instead of inventing prose; title/summary are not body. "
            "For a new direct-link or attached PDF/DjVu use start, "
            "then book_pages plus model-authored stage, validate and finalize while following "
            "next_action. For an existing book named by the user, call book_find first and "
            "use reprocess with its document_id; reprocess opens the verified archived source "
            "and creates/resumes the next revision on the same logical document without a "
            "re-upload. If archival transport cannot be recovered and the owner has attached "
            "the original again, reprocess can accept file=... only for the EXACT registered "
            "SHA-256, format and physical page count. The same document and accepted revision "
            "are preserved; an altered edition is never substituted. "
            "For unchanged already accepted sources, rechunk creates a derived-only "
            "pending revision without fetching the original archive again; validate/finalize "
            "must prove exact source/geometry/illustration identity. For new crops the original "
            "verified PDF/DjVu archive is still mandatory. "
            "Resume existing state after interruptions; when the user explicitly "
            "asks to replace a still-pending reprocess, pass metadata.duplicate_policy=new_revision "
            "to start one newer archived-source revision instead of resuming the pending job. "
            "For a large model-authored batch, stage may use file=one UTF-8 JSON attachment "
            "instead of inline arrays. That JSON must contain ingestion_id, source_revision and "
            "the same stage fields, with at most 8 pages, 100 chunks and 12 stories, <=1 MiB "
            "(stage-file TRANSPORT bound only). Native admission separately limits the entire canonical "
            "source-stage envelope to <=700 KiB, INCLUDING issued image receipts, source metadata "
            "and model payload: a valid 1 MiB stage file is not guaranteed native acceptance. "
            "Never mix a stage file with inline metadata/arrays or put an original PDF in stage. "
            "File transport does not replace model source review or automatically mark pages reviewed. "
            "Finalization alone activates "
            "the revision. If next_action is wait, return control to the user and check status "
            "later instead of tight polling. Stage coherent semantic retrieval passages near "
            "256 encoder tokens (typically 800-1000 characters, broadly 700-1100 here), not "
            "mechanical page-sized chunks. Exact E5/BGE token counts are validated over the "
            "final augmented search material before finalization. During existing book_pages/stage " +
            "model review also extract story candidates by episode (not per retrieval chunk). " +
            "For every page review stories, dates, people, organizations, events, places, quantities " +
            "and source media in the SAME pass; set knowledge_reviewed=true when considered. " +
            "This also sets story_candidates_reviewed. In story_candidates send event_dates and " +
            "observations with zero-based evidence_indexes into that candidate's evidence_refs; " +
            "link selected graph nodes via entity_keys. Do not invent exact days or calendars. " +
            "Mark each staged page story_candidates_reviewed=true after reviewing it; an empty " +
            "story_candidates list is a valid explicit no-candidate review. Submit exact region excerpts " +
            "as story_candidates in the SAME stage call, without a separate prompt or LLM request. " +
            "They are saved when the accepted book revision activates; they are attributed candidates " +
            "and never automatically publish_ready. Review story_extraction and knowledge_extraction " +
            "in status; status(document_id) finds the owned book's latest checkpoint. " +
            "Source next_action=done is not completion of semantic extraction or retrieval acceptance. " +
            "For descriptive catalog corrections after activation, stage may instead accept metadata.catalog_update with expected_revision, exclusively without file/source/semantic payloads; it uses the same owner-authorized catalog update and preserves source/vectors. After activation stage otherwise accepts ONLY metadata (story_candidates/entity_candidates), " +
            "so a corrected candidate can clear its pending checkpoint without changing source/vectors. " +
            "Never restage accepted pages or chunks; use reprocess/rechunk for changed source layout. " +
            "After successful finalization, continue the SAME user goal by calling " +
            "story_reconcile(next, document_id=...) to claim accepted story candidates; " +
            "search existing story_search assertions and knowledge_search original sources, " +
            "stage evidence-grounded cross-book comparisons and apply permitted reviewed effects. " +
            "The server cannot semantically compare stories without this calling model; " +
            "persist pending frontier and report unfinished work explicitly rather than pretending " +
            "that acceptance of the book completed reconciliation. " +
            "During the SAME model page-review pass, use existing entity_candidates " +
            "for a bounded GraphBundle of source-backed poi_ref place/toponym/historical-address " +
            "nodes and person, organization, event, historical_thread nodes: " +
            "include exact_source_spelling and locator names where applicable " +
            "plus matching chunk_id/page_id/region_id/exact_quote. " +
            "Prefer distinct physical places, not a new node for every occurrence. " +
            "Do not guess historical geography, modern coordinates or canonical IDs. " +
            "An empty entity_candidates bundle is valid when there are no grounded " +
            "places. When the source activates (including delayed vector readiness), " +
            "its same-transaction geo outbox is claimable without a separate extraction " +
            "prompt or map availability. Private excerpts stay under RKB ACL; " +
            "a POI candidate is not a verified historical geometry."
        ) if selected!='kaggle_source' else (
            _SOURCE_DISAGREEMENT_INSTRUCTIONS +
            _SOURCE_TRANSCRIPTION_INSTRUCTIONS +
            _NATIVE_STAGE_INPUT_GUIDE +
            "In entity_candidates, evidence may use page_id, region_key and chunk_key from this stage packet. " +
            "During the SAME page review, send a bounded book_ingest(stage).entity_candidates GraphBundle " +
            "for all source-mentioned person, organization, event, historical_thread, and poi_ref " +
            "(places, toponyms, historical addresses) nodes, with exact_source_spelling and applicable " +
            "poi_ref locator names; link each node to source passage evidence using those packet keys " +
            "or an already accepted chunk_id (plus exact_quote when available), preserve distinct " +
            "physical places and never guess identities or coordinates. " +
            "An empty entity_candidates bundle is valid only when the reviewed page names no source-grounded entities. " +
            "Graph keys are distinct source-global identities. Align story entity_keys/relations; " +
            "Before creating a person, search entity_list(kinds=['person']) across books by name and aliases, " +
            "then use graph_fetch to compare source context and disambiguate namesakes. " +
            "For the same person reuse the existing entity_id in entity_candidates.entities and attach this book's evidence; " +
            "another book, spelling or graph key does not create another person. " +
            "Only reuse a verified same-kind identity. Use entity_refs for links without a new mention. Create a person only when existing candidates do not identify them; " +
            "never merge people from a matching name alone or change an already accepted identity through a page correction. " +
            _ACCEPTED_PAGE_CORRECTION_INSTRUCTIONS +
            "During the same page review, record source-mentioned places in book_ingest(stage).entity_candidates as poi_ref entities with exact_source_spelling and source passage evidence. A new name for the same model-identified place is an alias, not a new entity. Preserve source-supported German and other historical names in aliases; set language, alias_type (such as historical, former or current) and time_scope only when supported by the book or cited research_sources, leaving unsupported values unset. Add a modern Russian name only when the book or cited research_sources (URL and note) supports that alias; keep external research separate from book evidence. Review all source-mentioned place classes: streets, squares, quarters, buildings, churches, castles, fortifications, gates, bridges, islands, rivers, villages and districts of the region. For lost or demolished sites, record the supported state in place_context; do not guess dates, coordinates or modern addresses. " +
            "Use one owner-authorized native PDF/DjVu book intake (128 MiB, 2500 physical pages maximum, subject to verified original receipt). Ordinary start requires an original supplied as file=... or source_url=... and no per-book public_rights declaration; an honest owner attestation is retained, and current actor/source/Case ACL still applies. Workflow: book_ingest(command=start) -> book_pages (default 1, maximum 4 requested pages; actual renderer may deliver only one visual page) -> model-reviewed book_ingest(command=stage) in bounded packets of 1-10 pages -> after actual accepted text-packet apply, that page's text is searchable by registered search/knowledge_search/fetch -> book_ingest(command=finalize) means only reading ended. Do not wait for an entire book, a separate validation/activation step, GEO bootstrap, semantic comparison, media or Story completeness before searching an accepted page. Later optional semantic, story and illustration enrichment does not undo accepted text; if a packet is rejected, correct and retry that page under the SAME ingestion and preserve earlier published pages. On the first stage set source_import.research: pending with the exact owned book_pages continuation (ingestion_id, cursor, batch_size=1), or complete with empty continuation if actually finished. Return processing/wait/UNKNOWN/pending truthfully, retain current model-authored research continuation and follow returned next_action; treat next_cursor as a hint, not a required physical-page order; do not claim the page applied or Saved until confirmed, and do not tight-poll. For native source text and images, book_pages is the sole source of truth: never use internet search to reconstruct, complete or replace a missing physical page. A response with source_eof=true and pages=[] confirms physical EOF only; it does NOT clear semantic gaps, accepted tails or finalize the book. Web search may support separate research_sources/bibliography, never substitute for issued page content. Use exact source image, page, region, passage and evidence refs, and stage coherent semantic passages rather than arbitrary page-sized chunks. " +
            "Build semantically coherent source chunks with model-chosen boundaries at changes of thought, typically about 256 BGE tokens (roughly 800-1000 characters as a rough estimate, not a ceiling). " + _SOURCE_BGE_CHUNK_INSTRUCTIONS + "A printed paragraph, physical page or stage packet is not a mandatory chunk boundary. Preserve whole sentences: split a long or visually unbroken paragraph at a complete sentence when the idea changes, using exact span_refs and source_text offsets; combine short adjacent paragraphs about the same idea into one appropriately sized chunk using source-backed region_refs or span_refs. Read continuing text with book_pages; one book_ingest(stage) packet contains 1-10 issued, visually reviewed pages, not one oversized chunk. If a completed thought spans pages and fits current limits, one chunk may use ordered region_refs OR exact span_refs from both real page_ids and source regions; preserve original page/region/span provenance and never invent unseen continuation or force a whole packet into one chunk. " +
            "If book_ingest(status) returns next_action=continue_tail, use its tail_refs (page_id, physical_page_index, region_id, region_key, source_text_sha256, start, end; start/end are exact Unicode codepoint offsets in the original source region) for the contiguous uncovered body suffix on the last accepted packet page. Read the next page with book_pages at next_cursor by default; for irregular scans choose the model-selected physical cursor (even below next_cursor), set previous_physical_page_index to the accepted tail page's physical index and then choose small, sentence-complete semantic chunks with ordered exact span_refs or region_refs across the accepted prior tail and newly issued, reviewed page(s), retaining prior page/region/span provenance. For span_refs supply page_id, region_key, start and end; the server derives source_text_sha256 from the known region text, so the model must not calculate or supply a hash. Stage only newly issued, visually reviewed page(s) in a 1-10-page packet: do not re-stage the accepted prior page, split sentences, invent missing text, use system-chosen split/merge boundaries, or finalize while status still indicates continue_tail. " +
            "Include a meaningful section heading before its related body in that passage's ordered region_refs or span_refs; do not omit it, attach it to unrelated passages or make a heading-only chunk just for coverage. On a visually reviewed page without printed text or captions, stage its page and any authentic figure/illustration with chunks=[]; do not invent a visual-only retrieval chunk. For missing_chunk_coverage, extend the related chunk's existing region_refs OR span_refs (never mix them), preserve original source fields and keep source_review_note within 1-500 characters. For native_source_context_chunk_missing or native_source_context_entity_missing, every evidence chunk_id and every story/relation entity key must be defined in this same packet or already accepted; use this packet's chunk_key/entity key instead of an unaccepted id. Review stories, dates, quantities, people, events, places and figures in that SAME page pass; set knowledge_reviewed/story_candidates_reviewed honestly. Include every legible non-empty source region in at least one coherent chunk, including marginalia, footnotes, captions, table cells and small side notes; do not omit a margin region merely because it is not part of the main paragraph. Set source_import.research.state='complete' only when every page in the full accepted book has both review flags true from its same-pass visual review AND physical EOF has been confirmed; EOF alone is not a review. Otherwise keep research pending and preserve the exact book_pages continuation. Story rules: see book_ingest.story_candidates field description. Optional stage JSON-file TRANSPORT bound is <=1 MiB; the separate <=700 KiB canonical native envelope includes source metadata, model data and INCLUDING issued image receipts. Keep exact accepted source IDs, no fabricated map geometry/POI. Use registered search/knowledge_search/fetch for accepted source assertions. An accepted source.catalog.v1 command preserves original stage bytes and source revision; APPLIED is not yet Dataset Saved. On the SAME visually reviewed page record each confirmed chapter/article/section boundary in source_unit_boundaries, with source_unit_version=1, existing article_id, observed kind/title on starts and original region_key plus Unicode codepoint offset. For an article ending at its region's end, offset may be omitted. Use end markers at real next boundaries, not guessed ends from page counts. For reversed scans, inserted leaves, gaps or duplicate scans, read in the actual printed sequence: request any unaccepted physical page using book_pages(cursor), and set previous_physical_page_index to the immediately preceding reviewed page's physical index, even when that predecessor was already accepted. Stage only the new page; never resend the predecessor. Subsequent pages may set source_unit_version=1 without duplicating starts; open units do not block accepted text/search and stay unit_not_ready until a confirmed end or verified EOF. Do not invent tools or bypass source/Case authorization. " +
            "Observe bibliography on cover, title, title-verso and imprint pages. The existing start metadata fields are metadata.title, metadata.authors, metadata.publication_year and metadata.language; metadata.catalog.kind (book/journal_issue/article), editors, translators, publisher, date, edition, identifiers and topics (themes). For the native descriptive correction above, place these fields inside metadata.catalog_update, except metadata.catalog.kind, which belongs only to start/registration. Set metadata.catalog.cover_page to the observed zero-based physical page index together with metadata.catalog.cover_kind (cover, title_page or issue_cover), nested under metadata.catalog_update for that correction. Do not invent unknown authors, editors, dates, identifiers, book type, topics or cover details; leave unsupported fields unset. "
        )) +
            "Story wire fields (also when a client displays Array<unknown>): each candidate requires candidate_key, title, summary, proposition and evidence_refs=[{page_id, region_key, chunk_key or chunk_id}]; page_id and existing chunk_id are 36-character IDs, while region_key/chunk_key are source packet keys. " +
            "For a narrative use basic_variant={body, blocks:[{start, end, evidence_indexes}]}; start/end are contiguous zero-based Unicode offsets covering the whole body, and evidence_indexes are zero-based positions in that candidate's evidence_refs. When narrative evidence is insufficient, omit basic_variant and set narrative_outcome=facts_only or needs_context; blocks and evidence_refs are lists of objects, not strings. ",
        annotations=ToolAnnotations(
            read_only_hint=False,
            destructive_hint=False,
            idempotent_hint=True,
            open_world_hint=False,
        ),
        meta={"openai/fileParams": ["file"]},
    )
    @_book_mcp_error_boundary
    async def book_ingest(
        command: IngestCommand,
        file: ChatFile | None = None,
        source_url: Annotated[AnyHttpUrl | None, Field(
            description=("Public HTTPS URL pointing directly to a PDF or DjVu original. This is the "
                        "normal fresh-source route: Kaggle downloads the file and the existing original-"
                        "archive phase sends it to the private Telegram originals topic through Telethon. "
                        "Do not upload it separately or pass telegram_original for a new external source. "
                        "If given a catalogue/reader page, pass its direct download link instead; redirects "
                        "are not followed.")
        )] = None,
        document_id: str | None = None,
        ingestion_id: str | None = None,
        metadata: StartMetadataInput | None = None,
        pages: list[StagePageInput] | None = None,
        chunks: list[StageChunkInput] | None = None,
        poi_facts: list[StagePoiFactInput] | None = None,
        poi_media_links: list[StagePoiMediaLinkInput] | None = None,
        entity_candidates: GraphBundle | dict[str, Any] | None = None,
        story_candidates: Annotated[list[StageStoryCandidateInput], Field(max_length=12,
            description=(
                "Model-authored source-grounded story candidates (max 12 per stage; when more episodes, stage fewer pages). "
                "Each basic_variant.body is one complete person/place/event episode for a reader or visitor, normally 2-6 connected Russian sentences; the saved body is read, voiced and posted. "
                "Each body must stand alone for a listener who has read neither the book nor any other story: on first mention give each person, office, institution, term or earlier event the one clause the book itself supplies (who the person was or became, what the office or law meant, which crisis), and never point to the book or its layout ('figure 5', 'on the next page', 'as said above'); if the book gives no such context, keep it as facts_only rather than guessing. "
                "Map complete basic_variant.blocks to exact evidence_refs; preserve original-language source quotations. "
                "Open with who/what happened, never book, author or footnote in ANY language/source, including handbooks and lexicons: no 'Согласно справочнику', 'По изложению книги', 'По данным авторов', 'По сообщению <автора>', '<Автор> сообщает/перечисляет/отмечает', 'the author writes', 'according to the book'; author, page and footnote go in evidence_refs. "
                "State supported facts directly, including painful events; attribute only opinion, estimate, legend, recollection or dispute AFTER the claim, never first. "
                "Keep exact source names, dates, numbers, historical places; give where/when when printed, concrete action, stakes, first, name origin or changed use, and close with known outcome or honest uncertainty about the past itself ('his later fate is unknown', 'historians still treat this as a hypothesis'), never about the text or its author ('the text does not say', 'not established by this page', 'the book writes \"possibly\"', 'this is the author's interpretation'); when a statement is a judgement, attribute it once inside that sentence. Answer How/Why titles. "
                "The source's 'today'/'сохранилась до наших дней' means its author's time, not 2026; never invent causes, motives, emotions, dialogue, geography, dates or present-day survival ('after' is not 'because'). "
                "Keep the whole episode across paragraphs/pages in ONE body, not separate facts_only: fetch the next unaccepted page (up to 4) or cite accepted earlier pages without restaging. "
                "A lone dated fact, list or uses without development stays facts/observations; a first/invention with adjacent development can be a brief body. Review whole page for episodes, with no story quota. When evidence is insufficient, OMIT basic_variant and set narrative_outcome=needs_context or facts_only; no title/summary-only body."
                if selected == 'kaggle_source' else
                "Model-authored evidence-grounded candidates: when evidence is sufficient, "
                "supply basic_variant.body and complete evidence-mapped basic_variant.blocks. "
                "Otherwise omit basic_variant and explicitly mark narrative_outcome=needs_context "
                "or facts_only; never fabricate a body from title or summary."
            ))] | None = None,
        source_import: Annotated[TargetSourceImportInput | None, Field(
            description="Optional native import options: ordinary owner-only start needs no public_rights "
                "or research declaration; the owner's legal attestation is retained. Existing "
                "public_rights and model-authored research remain supported. metadata.source_import "
                "is a compatibility alternative; do not pass both.")] = None,
        telegram_original: TelegramOriginalInput | None = None,
    ) -> BookIngestOutput:
        if telegram_original is not None and (selected != 'kaggle_source' or command != 'start' or file is not None or source_url is not None):
            raise ToolError('telegram_original_requires_target_start_without_attachment')
        if source_url is not None:
            if selected != 'kaggle_source' or command != 'start' or file is not None:
                raise ToolError('source_url_requires_target_start_without_other_original')
            source_url_text = str(source_url)
            source_url_parts = urlsplit(source_url_text)
            if source_url_parts.scheme.lower() != 'https':
                raise ToolError('source_url_requires_https')
            file_name = unquote(source_url_parts.path.rsplit('/', 1)[-1])
            file_name = file_name.replace('/', '_').replace(chr(92), '_')
            file_name = ''.join(char for char in file_name if ord(char) >= 32 and ord(char) != 127)[:180]
            file = ChatFile(
                download_url=source_url,
                file_id='https-source:' + hashlib.sha256(source_url_text.encode('utf-8')).hexdigest(),
                file_name=file_name or 'external-original',
            )
        payload: dict[str, Any] | None = None
        if metadata is not None:
            if metadata.source_import is not None:
                if source_import is not None:
                    raise ToolError('source_import_must_use_one_input_location')
                try:
                    source_import=TargetSourceImportInput.model_validate(metadata.source_import)
                except ValueError:
                    raise ToolError('invalid_source_import_input') from None
            payload = metadata.model_dump(mode="json", exclude_none=True,exclude={'source_import'})
            if metadata.catalog_update is not None:
                if command != 'stage' or file is not None or any(
                    value is not None for value in
                    (pages, chunks, poi_facts, poi_media_links, entity_candidates, story_candidates)
                ) or metadata.model_fields_set != {'catalog_update'}:
                    raise ToolError('catalog_update_requires_metadata_only_stage')
                payload = {'catalog_update': metadata.catalog_update.model_dump(
                    mode='json', exclude_unset=True)}

        if (command == 'stage' and metadata is not None
                and metadata.model_fields_set & {'title','authors','publication_year','language','catalog'}
                and any(value is not None for value in
                    (pages, chunks, poi_facts, poi_media_links, entity_candidates, story_candidates))):
            raise ToolError('catalog_metadata_requires_separate_metadata_catalog_update_stage')
        if (
            pages is not None
            or chunks is not None
            or poi_facts is not None
            or poi_media_links is not None
            or entity_candidates is not None
            or story_candidates is not None
        ):
            payload = {
                "story_candidates": [x.model_dump(mode="json") for x in (story_candidates or [])],
                "pages": [
                    page.model_dump(mode="json", exclude_none=True)
                    for page in (pages or [])
                ],
                "chunks": [
                    chunk.model_dump(mode="json", exclude_none=True)
                    for chunk in (chunks or [])
                ],
                "poi_facts": [
                    fact.model_dump(mode="json", exclude_none=True)
                    for fact in (poi_facts or [])
                ],
                "poi_media_links": [
                    link.model_dump(mode="json", exclude_none=True)
                    for link in (poi_media_links or [])
                ],
            }
            if entity_candidates is not None:
                payload["entity_candidates"] = (entity_candidates.model_dump(mode="json")
                    if isinstance(entity_candidates, GraphBundle) else entity_candidates)
        principal = _principal()
        stage_file_sha = None
        if file is not None and command == 'stage':
            if payload is not None:
                raise ToolError('stage_file_cannot_mix_with_inline_payload')
            from .stage_file import read_stage_file, StageFileError
            try:
                payload, stage_file_sha = await read_stage_file(backend, principal, ingestion_id, file)
            except StageFileError as exc:
                raise ToolError(str(exc)) from exc
            except PermissionError as exc:
                raise ToolError('owned_ingestion_required') from exc
            except ValueError as exc:
                # Pydantic details can contain private source text. Surface only a
                # fixed actionable category; never stringify the supplied payload.
                raise ToolError('stage_file_invalid: use one bounded UTF-8 JSON batch for this exact ingestion and revision') from exc
            file = None
        elif file is not None and command not in {'start', 'reprocess'}:
            raise ToolError('file_only_supported_for_start_reprocess_or_stage')
        import_options = {}
        if source_import is not None:
            if selected != 'kaggle_source':
                raise ToolError('source_import_requires_configured_target_importer')
            import_options['source_import'] = source_import
        if stage_file_sha and selected == 'kaggle_source':
            import_options['stage_file_sha256'] = stage_file_sha
        if telegram_original is not None:
            file = telegram_original.locator()
        result = await backend.book_ingest(
            command=command,
            principal=principal,
            file=file,
            ingestion_id=ingestion_id,
            payload=payload,
            document_id=document_id,
            **import_options,
        )
        if stage_file_sha and selected != 'kaggle_source':
            result = result.model_copy(update={'message': result.message + '; stage_file_sha256=' + stage_file_sha})
        return await _attach_story_extraction(backend, principal, result)

    @mcp.tool(title="Stage evidence-backed entity graph", description="Submit bounded model-authored graph candidates on an owned active document, or add a sourced alias to one owned entity. No automatic identity merge. Exact source chunk/page/region evidence required.", annotations=ToolAnnotations(read_only_hint=False,open_world_hint=False))
    async def graph_stage(document_id:str|None=None,revision:int|None=None,candidates:GraphBundle|None=None,entity_id:str|None=None,alias:GraphAlias|None=None,poi_discovery_ref:str|None=None)->dict[str,Any]:
        service=GraphService(backend);principal=_principal()
        if poi_discovery_ref is not None:return await service.discover_poi(principal,poi_discovery_ref)
        if alias is not None and entity_id is not None:
            return await service.add_alias(principal,entity_id,alias)
        if candidates is None or document_id is None or revision is None:raise ValueError("document/revision/candidates or entity/alias required")
        async with service.connection(principal) as db:
            row=await(await db.execute("select active_revision from rkb_documents where id=%s",(__import__('uuid').UUID(document_id),))).fetchone()
            if not row or row['active_revision']!=revision:raise ValueError("active document revision required")
        return await service.stage(principal,document_id,revision,candidates)

    if not mcp._target_geo_available and not mcp._target_graph_available:
        @mcp.tool(title="Read one evidence-backed graph entity",description="One entity, authorized aliases/mentions and at most 20 one-hop relations with exact source evidence. No recursive traversal or graph dump.",annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
        async def graph_fetch(entity_id:str|None=None,limit:int=20,discovery_job_id:str|None=None)->dict[str,Any]:
            if discovery_job_id is not None:return await GraphService(backend).job_read(_principal(),discovery_job_id,limit)
            if entity_id is None:raise ValueError("entity or discovery job required")
            return await GraphService(backend).read(_principal(),entity_id,limit)

    @mcp.tool(title="Find related entity evidence",description="One authorized entity context and bounded related evidence through the existing E5/BGE/lexical retrieval. Hits are identity candidates, not facts.",annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
    async def graph_related(entity_id:str,query:str|None=None,limit:int=8)->dict[str,Any]:
        return await GraphService(backend).related(_principal(),entity_id,query,limit)

    if not mcp._target_geo_available:
        @mcp.tool(name="poi_context",title="Historical knowledge linked to a Street Story POI",
            description="Read actor-authorized source passages, linked people/events and editorial stories "
                        "for an existing physical POI identity. Missing links are not proof of no history.",
            annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
        async def poi_context(poi_ref:str,limit:Annotated[int,Field(ge=1,le=10)]=5)->dict[str,Any]:
            from .poi_registry_bridge import PoiRegistry
            return await PoiRegistry(backend).context(_principal(),poi_ref,limit=limit)

    @mcp.tool(name="poi_registry",title="Find, select or create Street Story POI for a source place",
        description="The calling model searches first, then explicitly selects an existing physical POI "
                    "or creates a candidate for a standing, ruined, commemorated or lost site. "
                    "Street Story alone owns POI IDs. One operation links the SAME RKB source entity "
                    "to the owner receipt. Requires accepted exact book evidence; no auto name merge.",
        annotations=ToolAnnotations(read_only_hint=False,destructive_hint=False,
                                    idempotent_hint=True,open_world_hint=False))
    async def poi_registry(
        action:Literal["search","get","select","create"],
        entity_id:str|None=None,query:str|None=None,poi_id:str|None=None,
        site_state:Literal["standing","ruins","memorial","lost_site","historic_site"]|None=None,
        site_context:str|None=None,model_reason:str|None=None,
        external_ids:dict[str,str]|None=None,aliases:list[str]|None=None,
        idempotency_key:str|None=None,limit:Annotated[int,Field(ge=1,le=12)]=8
    )->dict[str,Any]:
        from .poi_registry_bridge import PoiRegistry,PoiRegistryError
        if profile not in {"full","story_contributor","story_editor"}:
            raise PermissionError("POI mutations unavailable in reader profile")
        return await PoiRegistry(backend).act(_principal(),action,entity_id=entity_id,
            query=query,poi_id=poi_id,site_state=site_state,site_context=site_context,
            model_reason=model_reason,external_ids=external_ids,aliases=aliases,
            idempotency_key=idempotency_key,limit=limit)

    @mcp.tool(title="Active source indexing status",description="Authorized active chunk/vector counts and automatic indexing/readiness state. Optional document scope; no private titles, text or other actors' inventory.",annotations=ToolAnnotations(read_only_hint=True,open_world_hint=False))
    async def indexing_status(document_id:str|None=None)->dict[str,Any]:
        from .index_readiness import status
        return (await status(backend,_principal(),document_id)).model_dump(mode='json')

    @mcp.tool(
        title="Read staged book pages",
        description=(
            "Read one model-visible source page by default, at most four requested per call; "
            "the current native renderer may return only one page even when four are requested. "
            "Stage each reviewed page ordinarily with its exact source evidence and follow the "
            "returned page/block continuation cursors before using clipped text. "
            "Native extraction never proves visual completeness. "
            "native_text is a draft OCR layer: take every word, ſ/tz and other letter forms, punctuation and line breaks from the issued image, never from native_text. "
            "For irregular scans, cursor may name any physical page; the model decides printed reading order, and next_cursor is only a suggestion. Use only for an existing ingestion. At the exact verified physical page_count, book_pages returns source_eof=true, pages=[] and next_cursor=null; do not request larger physical cursors. This confirms only the original's physical EOF, not SEM completeness or import finalization. A missing/unavailable page is not permission to reconstruct its text with web search; check the same ingestion's status and native receipt. "
            + _SOURCE_TRANSCRIPTION_INSTRUCTIONS
            + (_SOURCE_BGE_CHUNK_INSTRUCTIONS + _SOURCE_DISAGREEMENT_INSTRUCTIONS
               + "If a cold import tool returns startup_ref/next_action=startup_status, call startup_status with the SAME ref until ready, then repeat the exact original call (not dispatched). " if selected == 'kaggle_source' else '')
        ),
        annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False),
    )
    @_book_mcp_error_boundary
    async def book_pages(
        ingestion_id: str,
        ctx: Context = None,
        cursor: str | None = None,
        batch_size: Annotated[int, Field(ge=1, le=4)] = 1,
    ) -> list[TextContent | ImageContent]:
        batch_size = max(1, min(batch_size, 4))
        batch = await backend.book_pages(
            ingestion_id=ingestion_id,
            principal=_principal(),
            cursor=cursor,
            batch_size=batch_size,
            **({'response_id':ctx.request_context.request_id} if selected=='kaggle_source' and ctx is not None else {}),
        )
        return _book_page_tool_result(ingestion_id, batch).content

    @mcp.tool(
        title="Manage document access",
        description=(
            "Inspect or change access to a document. Public visibility is rejected "
            "unless the document already has a verified public rights basis."
        ),
        annotations=ToolAnnotations(
            read_only_hint=False,
            destructive_hint=False,
            idempotent_hint=True,
            open_world_hint=False,
        ),
    )
    async def document_access(
        document_id: str,
        visibility: Visibility | None = None,
        grantee_user_id: str | None = None,
    ) -> DocumentAccessOutput:
        return await backend.document_access(
            document_id=document_id,
            principal=_principal(),
            visibility=visibility,
            grantee_user_id=grantee_user_id,
        )

    @mcp.tool(
        name="profile",
        title="Connected knowledge profile",
        description="Return the stable connected Regional Knowledge account identity.",
        annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False),
        meta={"openai/profile": True},
    )
    def connected_profile() -> ProfileOutput:
        # Distinct Python name: don't overwrite build_server(profile=...) captured
        # by capability authorization for other MCP tools.
        return ProfileOutput(id=_principal().subject)

    # Only declaration rendering changes; the original Pydantic call validator remains.
    ingest_tool = mcp._tool_manager.get_tool("book_ingest")
    ingest_tool.parameters = _inline_import_schema(ingest_tool.parameters)
    return mcp


def main(*,target_startup=None,projects_hub_receiver=None,import_activity_receiver=None,expert_slack_ingress=None,
         expert_executor_context=None) -> None:
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    logging.getLogger("regional_knowledge.oauth_provider").setLevel(logging.INFO)
    logging.getLogger("regional_knowledge.reads").setLevel(logging.INFO)
    logging.getLogger("regional_knowledge.kaggle_recovery_dispatch").setLevel(logging.INFO)
    logging.getLogger("regional_knowledge.kaggle_importer").setLevel(logging.INFO)
    logging.getLogger("regional_knowledge.dataset_recovery_store").setLevel(logging.INFO)
    profile = os.getenv("RKB_MCP_PROFILE", "full").strip().lower()
    if profile not in {"full", "live", "story_reader", "story_contributor", "story_editor"}:
        raise RuntimeError("RKB_MCP_PROFILE must be full, live or an enabled story capability bundle")
    if target_startup is None and os.getenv('RKB_BACKEND_PROFILE','').strip()=='kaggle_source':
        from .kaggle_source_owners import configured_source_service
        target_startup=configured_source_service()
    if target_startup is not None:
        from .kaggle_illustration_preview import configure_illustration_preview
        configure_illustration_preview(target_startup)
    reader_config=os.getenv('RKB_PROJECTS_HUB_READER_CONFIG','').strip()
    if reader_config and projects_hub_receiver is None:
        if target_startup is None:
            raise RuntimeError('PH receiver requires explicit target composition')
        from .projects_hub_reader import ProjectsHubReader
        projects_hub_receiver=ProjectsHubReader.from_file(reader_config,backend=target_startup.backend)
    activity_config=os.getenv('RKB_IMPORT_ACTIVITY_CONFIG','').strip()
    if activity_config and import_activity_receiver is None:
        if target_startup is None or target_startup.importer is None:
            raise RuntimeError('import activity requires configured target importer')
        from .import_activity_reader import ImportActivityReader
        import_activity_receiver=ImportActivityReader.from_file(activity_config,importer=target_startup.importer)
    slack_config=os.getenv('RKB_EXPERT_SLACK_INGRESS_CONFIG','').strip()
    if slack_config:
        if expert_slack_ingress is not None:
            raise RuntimeError('Slack ingress has more than one configured owner')
        if target_startup is None:
            raise RuntimeError('Slack ingress requires the existing target startup')
        from .kaggle_source_owners import configured_expert_slack_ingress
        expert_slack_ingress=configured_expert_slack_ingress(target_startup,slack_config)
    # Install the delegated read receiver ONLY alongside the signed ingress and
    # against precisely the same existing target/Participants/spool authority.
    # This does not register an executor, grant, provider sender or second IAM.
    expert_evidence_receiver=None
    if expert_slack_ingress is not None:
        if target_startup is None:
            raise RuntimeError('expert read requires existing target startup')
        from .expert_slack_composition import compose_expert_evidence_receiver
        expert_evidence_receiver=compose_expert_evidence_receiver(
            target_startup=target_startup,expert_slack_ingress=expert_slack_ingress)
    executor_config=os.getenv('RKB_EXPERT_EXECUTOR_CONFIG','').strip()
    if executor_config:
        if expert_executor_context is not None:
            raise RuntimeError('expert executor has more than one configured owner')
        from .kaggle_source_owners import configured_expert_executor_context
        expert_executor_context=configured_expert_executor_context(
            executor_config,target_startup=target_startup,expert_slack_ingress=expert_slack_ingress)
    # Both transports reuse the same signed/verified Slack human search reply.
    # Socket Mode uses the existing operator-owned app/bot env tokens only when
    # the private ingress descriptor explicitly selects the socket-only codec.
    reply_config=os.getenv('RKB_EXPERT_SLACK_REPLY_CONFIG','').strip()
    expert_slack_socket_mode=None
    if expert_slack_ingress is not None and expert_slack_ingress.socket_only:
        if expert_evidence_receiver is None or reply_config:
            raise RuntimeError('Socket Mode requires one existing reader and no second bot credential')
        from .expert_slack_search_reply import ExpertSlackSearchReply, SlackChatSender
        from .expert_slack_socket_mode import ExpertSlackSocketMode
        bot_token=os.getenv('SLACK_BOT_TOKEN','')
        reply=ExpertSlackSearchReply(ingress=expert_slack_ingress,
            evidence=expert_evidence_receiver,
            sender=SlackChatSender(token=bot_token,app_id=expert_slack_ingress.control.app_id,
                team_id=expert_slack_ingress.control.team_id,
                bot_user_id=expert_slack_ingress.control.bot_user_id),
            executor_context=expert_executor_context)
        expert_slack_ingress.bind_search_reply(reply)
        expert_slack_socket_mode=ExpertSlackSocketMode(ingress=expert_slack_ingress,
            app_token=os.getenv('SLACK_APP_TOKEN',''),bot_token=bot_token)
    elif reply_config:
        if expert_slack_ingress is None or expert_evidence_receiver is None:
            raise RuntimeError('Slack search reply requires existing signed ingress and evidence reader')
        from .expert_slack_search_reply import configured_expert_slack_search_reply
        reply=configured_expert_slack_search_reply(
            expert_slack_ingress,expert_evidence_receiver,reply_config,
            executor_context=expert_executor_context)
        expert_slack_ingress.bind_search_reply(reply)
    expert_claim_receiver=expert_result_receiver=expert_recovery_receiver=None
    if expert_executor_context is not None:
        if expert_slack_ingress is None or target_startup is None:
            raise RuntimeError('expert executor context requires signed ingress and target')
        from .expert_executor_workflow import compose_bound_expert_executor
        expert_claim_receiver,expert_result_receiver=compose_bound_expert_executor(
            target_startup=target_startup,expert_slack_ingress=expert_slack_ingress,
            context=expert_executor_context)
        from .expert_executor_recovery_receiver import ExpertExecutorRecoveryReceiver
        expert_recovery_receiver=ExpertExecutorRecoveryReceiver(expert_result_receiver.context)
    wake_config=os.getenv('RKB_EXPERT_PH_WAKE_CONFIG','').strip()
    if wake_config:
        if expert_slack_ingress is None or expert_executor_context is None:
            raise RuntimeError('PH wake requires original expert ingress and executor')
        from .expert_ph_wake import ProjectsHubExpertWake
        expert_slack_ingress.bind_waker(ProjectsHubExpertWake(expert_slack_ingress.control,wake_config))
    mcp=build_server(profile=profile,target_startup=target_startup,
        projects_hub_receiver=projects_hub_receiver,
        import_activity_receiver=import_activity_receiver,
        expert_slack_ingress=expert_slack_ingress,
        expert_evidence_receiver=expert_evidence_receiver,
        expert_claim_receiver=expert_claim_receiver,
        expert_result_receiver=expert_result_receiver,
        expert_recovery_receiver=expert_recovery_receiver,
        expert_slack_socket_mode=expert_slack_socket_mode)
    # The MCP SDK's .run() configures Uvicorn without a graceful timeout.
    # Keep its actual ASGI app/lifespan and bound only the HTTP connection drain.
    from .http_shutdown import run_http_server
    run_http_server(
        mcp.streamable_http_app(
            stateless_http=True,
            json_response=True,
            transport_security=_transport_security(
                target_startup.config.oauth_provider.resource if target_startup is not None else None),
        ),
        host="127.0.0.1",
        port=8000,
        log_level=mcp.settings.log_level.lower(),
        # Let a 60-second book call finish before closing its worker channel.
        timeout_graceful_shutdown=65,
    )
    if target_startup is not None and target_startup.restart_requested:
        raise SystemExit(75)


if __name__ == "__main__":
    main()
