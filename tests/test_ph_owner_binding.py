"""Local owner provisioning uses real PH rows, never a fabricated login receipt."""
import sqlite3
from types import SimpleNamespace

import pytest

from test_participants import people, expect
from regional_knowledge.participant_contracts import AccountBegin, AccountConfirm, ParticipantUpsert
from regional_knowledge.personal_auth import PersonalPolicy


def test_local_ph_owner_binding_is_scoped_audited_and_replayable(people, tmp_path):
    from regional_knowledge.personal_auth_cli import bind_projects_hub_owner

    p = people
    p.registry.change(p.admin, p.owner.subject, 0,
        ParticipantUpsert(name="Owner", reason="Existing canonical owner"), "owner-profile")
    database = tmp_path / "projects-hub.sqlite3"
    with sqlite3.connect(database) as db:
        db.executescript("""
            CREATE TABLE platform_owner(slot INTEGER PRIMARY KEY, actor_id TEXT);
            CREATE TABLE memberships(workspace_id TEXT, actor_id TEXT, role TEXT);
            INSERT INTO platform_owner VALUES(1,'usr_owner');
            INSERT INTO memberships VALUES('ws_owner','usr_owner','owner');
            INSERT INTO memberships VALUES('ws_other','usr_member','member');
        """)
    provider = SimpleNamespace(personal_policy=PersonalPolicy(p.registry))
    args = dict(database=database, tenant="https://ph.example", actor_id="usr_owner",
        workspace_id="ws_owner", reason="Owner provisions own local integration",
        operation_key="ph-owner-binding")
    expect("capability_denied", bind_projects_hub_owner, provider, p.personal, **args)
    expect("ph_owner_scope_required", bind_projects_hub_owner, provider, p.admin,
        **{**args, "workspace_id": "ws_other"})
    result = bind_projects_hub_owner(provider, p.admin, **args)
    assert bind_projects_hub_owner(provider, p.admin, **args) == result
    profile = p.registry.get(p.admin, p.owner.subject)
    assert not profile["grants"]
    link, = profile["accounts"]
    assert (link["state"], link["provider"], link["method"]) == (
        "verified", "projects_hub", "owner_confirmed_projects_hub")
    assert p.registry.audit(p.admin, p.owner.subject)["items"][-1]["actor_id"] == p.owner.subject
    with p.corpus.connect() as db:
        assert db.execute("SELECT count(*) FROM rkb_identity_observations").fetchone()[0] == 0
    # Reusing a command key for a different exact provider tuple must conflict.
    expect("idempotency_conflict", bind_projects_hub_owner, provider, p.admin,
        **{**args, "tenant": "https://other.example"})
    # The new confirmation is not a general-purpose proof for other providers.
    pending = p.registry.change(p.admin, p.other.subject, 1,
        AccountBegin(provider="slack", tenant="T123", provider_subject="U123", reason="test"),
        "slack-pending")
    expect("invalid_identity_proof", p.registry.change, p.admin, p.other.subject, 2,
        AccountConfirm(link_id=pending["link_id"], expected_link_revision=1,
            method="owner_confirmed_projects_hub", reason="wrong provider"), "wrong-proof")
    pending_ph = p.registry.change(p.admin, p.other.subject, 2,
        AccountBegin(provider="projects_hub", tenant="https://ph.example",
            provider_subject="usr_other", reason="Other person's link"), "other-ph-pending")
    expect("invalid_identity_proof", p.registry.change, p.admin, p.other.subject, 3,
        AccountConfirm(link_id=pending_ph["link_id"], expected_link_revision=1,
            method="owner_confirmed_projects_hub", reason="Not the configured owner"), "other-owner-proof")
