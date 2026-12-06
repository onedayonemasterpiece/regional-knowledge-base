# Projects Hub reader activation (inert by default)

The optional `ProjectsHubReader` is mounted on the existing RKB app at
`POST /internal/projects-hub/knowledge-search` only when explicitly supplied to
`build_server`, or when main receives `RKB_PROJECTS_HUB_READER_CONFIG` with an
explicit target composition. It does not make a legacy backend compatible with
the target. No credential, link, grant, deployment or public-profile cutover is
performed by this implementation.

The loopback caller uses a dedicated service credential, never the owner's
OAuth bearer. Its private descriptor limits the existing `projects_hub` provider
tenant, PH actors, workspaces and exact RKB identity-link revisions. The descriptor
is a technical routing scope, not proof of the human link. Every request resolves
the current independently verified link through `ReadAuthority.resolve_adapter`.
The same participant capabilities, native source gate, shared admission,
absolute monotonic deadline and final HTTP issuance fence apply. A revoked human
link, technical scope or source withholds the whole evidence result. Public
forwarded addresses cannot satisfy the loopback check.

A reviewer must substitute the observed existing RKB loopback port and stable
private state paths. Neither service may point at a temporary artifact or venv.
Files are absolute, bounded regular files, mode 0600, outside source control.
The PH credential file is produced only by the existing local owner auth CLI.
RKB holds only the provisioned ID/epoch; the existing encrypted auth authority
verifies its token digest, fixed technical scope, enabled state and expiry.
Changing the descriptor invalidates the retained configuration;
a deliberate reviewed process restart loads a replacement.

RKB descriptor (`RKB_PROJECTS_HUB_READER_CONFIG`):

```json
{
  "codec": "rkb.ph-reader.v2",
  "service_id": "projects-hub-reader",
  "service_credential_id": "PROVISIONED_TECHNICAL_CREDENTIAL_UUID",
  "service_credential_epoch": 1,
  "provider_tenant": "REVIEWED_STABLE_PH_TENANT",
  "bindings": [{
    "actor_sub": "usr_VERIFIED_PH_ACTOR",
    "workspace_id": "ws_VERIFIED_PH_WORKSPACE",
    "link_id": "CANONICAL_VERIFIED_LINK_UUID",
    "link_revision": 2
  }]
}
```

Before adding a row, confirm the current RKB personal identity through the
existing participant account-binding flow: `AccountBegin(provider='projects_hub',
tenant=...,provider_subject=...)`; independent authenticated PH observation
recorded by trusted `Participants.observe_account` with audience
`rkb-account-binding`; then `AccountConfirm(method='provider_observation',
observation_id=...,expected_link_revision=...)`. Review the actual resulting
link revision and current `public_search` capability. An email, transcript,
caller-supplied canonical UUID or service credential is insufficient. The new
read route cannot create/confirm links or grant capabilities.

For the two locally administered application owners, use the existing protected
RKB owner CLI instead of introducing a browser invitation ceremony:

```sh
python -m regional_knowledge.personal_auth_cli bind-ph-owner \
  --database /PRIVATE/PH/projects-hub.sqlite3 --tenant https://PH_ORIGIN \
  --actor-id usr_EXISTING_OWNER --workspace-id ws_EXISTING_OWNER \
  --operation-key ph-owner-binding-UNIQUE --reason 'Owner provisions own local integration'
```

This is an **explicit owner attestation**, recorded as
`owner_confirmed_projects_hub`; it does not fabricate a provider observation or
claim a personal login happened. The command requires the current RKB owner
authority and an existing canonical profile, reads the actual PH database
read-only, and checks the exact `platform_owner` and owner membership. It maps
only that RKB owner, creates no grants or credentials, and reuses the existing
begin/confirm operation ledger on retry. Use the database and origin of the
running PH service. This method remains outside the public MCP mutation surface.
Other people's links still require independently authenticated provider proof.

The paired PH descriptor and its `PROJECTS_HUB_RKB_CONFIG` key are documented in
Projects Hub's `docs/operations/regional-knowledge-provider.md`. The body codec is
`rkb.knowledge-query.v2`; the response is `rkb.knowledge-search.v2`. Request ID,
turn generation, minimum data sequence and the same-host absolute monotonic
2-second deadline pass through unchanged. Status, actual observed data/projection
sequences, prior-write-pending and context gaps are explicit. Unavailable or stale
results carry no evidence or success mode. Normal acceptance requires actual
hybrid retrieval; lexical degradation is not product acceptance.

Technical issue/list/revoke/audit and crash reconciliation are documented in
[service credentials](service-credentials.md). The dedicated credential never
authenticates as a person and cannot be exchanged at the OAuth token endpoint.
Current service epoch and scope are rechecked without waiting on a busy auth
writer; contention withholds output. Revocation commits and reads back in the
existing encrypted store before returning, without a notebook/corpus command.

Activation remains blocked until reviewed configuration, verified links, compatible
API target composition and target readiness exist. Preserve all currently running
features: prove each running release is an ancestor of a main candidate before
switching either service. After reviewed activation independently verify an actual
PH request, native query receipt, current-source response, revoked-link denial and
phone/non-owner behavior. Unit/synthetic ASGI tests do not establish any of those
live acceptance results. Rollback removes the optional env key and restores the
previous reviewed main release; do not delete utterance or ingestion state.
