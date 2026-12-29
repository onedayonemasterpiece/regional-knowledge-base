from uuid import uuid4

import pytest

from regional_knowledge.source_graph_native import _resolve


def _evidence():
    return {
        "chunk_id": str(uuid4()),
        "page_id": str(uuid4()),
        "region_id": str(uuid4()),
        "exact_quote": "Königsberg i. Pr.",
    }


def _bundle(node):
    return {"entities": [node], "entity_refs": {}, "relations": []}


def _node(key, evidence, *, kind="poi_ref", label="Königsberg", **extra):
    value = {
        "key": key,
        "kind": kind,
        "canonical_label": label,
        "exact_source_spelling": label,
        "evidence": evidence,
    }
    value.update(extra)
    return value


def _resolve_bundles(bundles):
    source_id = str(uuid4())
    person_id = str(uuid4())
    regions = {}
    passages = {}
    for bundle in bundles:
        for node in bundle["entities"]:
            proof = node["evidence"]
            page_id = str(proof["page_id"])
            region_id = str(proof["region_id"])
            chunk_id = str(proof["chunk_id"])
            regions[region_id] = {"page_id": page_id, "text": ""}
            passages[chunk_id] = {
                "body": "",
                "region_ids": [region_id],
                "page_ids": [page_id],
            }
    return _resolve(
        source_id=source_id,
        person_id=person_id,
        bundles=bundles,
        poi_facts=[],
        regions=regions,
        passages=passages,
        findings=[],
        batch_count=len(bundles),
        passage_evidence=True,
    )


def test_repeated_entity_key_merges_partial_metadata_and_preserves_mentions():
    first = _evidence()
    second = _evidence()
    first_node = _node(
        "poi_koenigsberg",
        first,
        place_kind="historical city",
        place_context="Provincial capital of East Prussia.",
        poi_locator={"names": ["Königsberg"], "external_ids": {}},
    )
    second_node = _node(
        "poi_koenigsberg",
        second,
        label="Königsberg",
        exact_source_spelling="Königsberg i. Pr.",
        place_kind=None,
        place_context=None,
        poi_locator={
            "names": ["Königsberg i. Pr.", "Königsberg"],
            "external_ids": {},
        },
    )

    resolved = _resolve_bundles([_bundle(first_node), _bundle(second_node)])

    assert len(resolved["entities"]) == 1
    entity = resolved["entities"][0]
    assert entity["key"] == "poi_koenigsberg"
    assert entity["kind"] == "poi_ref"
    assert entity["canonical_label"] == "Königsberg"
    assert len(entity["mentions"]) == 2
    assert entity["metadata"]["place_kind"] == "historical city"
    assert entity["metadata"]["place_context"] == "Provincial capital of East Prussia."
    assert set(entity["metadata"]["poi_locator"]["names"]) == {
        "Königsberg",
        "Königsberg i. Pr.",
    }


def test_repeated_entity_key_keeps_descriptive_variants_without_losing_them():
    a = _evidence()
    b = _evidence()
    left = _node(
        "poi_ostsee",
        a,
        label="Ostsee",
        place_kind="sea",
        place_context="Baltic Sea.",
        poi_locator={"names": ["Ostsee"], "external_ids": {}},
    )
    right = _node(
        "poi_ostsee",
        b,
        label="Ostsee",
        place_kind="sea and coastal resort region",
        place_context="Baltic Sea and its resort coast.",
        poi_locator={"names": ["Ostseebäder"], "external_ids": {}},
    )

    entity = _resolve_bundles([_bundle(left), _bundle(right)])["entities"][0]
    metadata = entity["metadata"]
    assert metadata["place_kind"] in {"sea", "sea and coastal resort region"}
    assert set(metadata["place_kind_variants"]) == {
        "sea",
        "sea and coastal resort region",
    }
    assert set(metadata["place_context_variants"]) == {
        "Baltic Sea.",
        "Baltic Sea and its resort coast.",
    }
    assert set(metadata["poi_locator"]["names"]) == {"Ostsee", "Ostseebäder"}


def test_reviewed_state_is_not_downgraded_by_a_later_candidate_mention():
    a = _evidence()
    b = _evidence()
    left = _node(
        "person-ada",
        a,
        kind="person",
        label="Ada",
        state="reviewed",
        review_note="Identity checked against the source.",
    )
    right = _node(
        "person-ada",
        b,
        kind="person",
        label="Ada",
        state="candidate",
        review_note="A later source mention remains unmerged with external identities.",
    )

    entity = _resolve_bundles([_bundle(left), _bundle(right)])["entities"][0]

    assert entity["state"] == "reviewed"
    assert len(entity["mentions"]) == 2
    assert set(entity["metadata"]["review_note_variants"]) == {
        "Identity checked against the source.",
        "A later source mention remains unmerged with external identities.",
    }


@pytest.mark.parametrize(
    ("left_kind", "left_label", "right_kind", "right_label"),
    [
        ("poi_ref", "Königsberg", "poi_ref", "Königsberg i. Pr."),
        ("poi_ref", "Königsberg", "person", "Königsberg"),
    ],
)
def test_reused_key_with_different_canonical_identity_still_fails_closed(
    left_kind, left_label, right_kind, right_label
):
    a = _evidence()
    b = _evidence()
    left_extra = {"poi_locator": {"names": ["Königsberg"]}} if left_kind == "poi_ref" else {}
    right_extra = {"poi_locator": {"names": ["Königsberg"]}} if right_kind == "poi_ref" else {}
    left = _node("same_key", a, kind=left_kind, label=left_label, **left_extra)
    right = _node("same_key", b, kind=right_kind, label=right_label, **right_extra)

    with pytest.raises(ValueError, match="conflicting explicit source graph identity"):
        _resolve_bundles([_bundle(left), _bundle(right)])


def test_same_poi_key_with_conflicting_owner_ids_fails_closed():
    a = _evidence()
    b = _evidence()
    left = _node(
        "poi_koenigsberg",
        a,
        poi_locator={"names": ["Königsberg"], "external_ids": {"wikidata": "Q1"}},
    )
    right = _node(
        "poi_koenigsberg",
        b,
        poi_locator={"names": ["Königsberg i. Pr."], "external_ids": {"wikidata": "Q2"}},
    )

    with pytest.raises(ValueError, match="conflicting explicit source POI external identity"):
        _resolve_bundles([_bundle(left), _bundle(right)])


def test_same_poi_key_with_conflicting_coordinates_fails_closed():
    a = _evidence()
    b = _evidence()
    left = _node(
        "poi_koenigsberg",
        a,
        poi_locator={
            "names": ["Königsberg"],
            "external_ids": {},
            "latitude": 54.7,
            "longitude": 20.5,
        },
    )
    right = _node(
        "poi_koenigsberg",
        b,
        poi_locator={
            "names": ["Königsberg"],
            "external_ids": {},
            "latitude": 55.0,
            "longitude": 21.0,
        },
    )

    with pytest.raises(ValueError, match="conflicting explicit source POI coordinates"):
        _resolve_bundles([_bundle(left), _bundle(right)])
