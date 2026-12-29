from uuid import uuid4

import pytest

from regional_knowledge.source_graph_native import _resolve


def _evidence(quote="Stadt Königsberg"):
    return {
        "chunk_id": str(uuid4()),
        "page_id": str(uuid4()),
        "region_id": str(uuid4()),
        "exact_quote": quote,
    }


def _bundle(spelling, proof):
    return {
        "entities": [{
            "key": "poi_koenigsberg",
            "kind": "poi_ref",
            "canonical_label": "Königsberg",
            "exact_source_spelling": spelling,
            "poi_locator": {
                "names": ["Königsberg", spelling],
                "external_ids": {},
            },
            "evidence": proof,
        }],
        "entity_refs": {},
        "relations": [],
    }


def _resolve(bundles):
    source_id = str(uuid4())
    regions = {}
    passages = {}
    for bundle in bundles:
        proof = bundle["entities"][0]["evidence"]
        page_id = str(proof["page_id"])
        region_id = str(proof["region_id"])
        chunk_id = str(proof["chunk_id"])
        regions[region_id] = {"page_id": page_id, "text": ""}
        passages[chunk_id] = {
            "body": "",
            "region_ids": [region_id],
            "page_ids": [page_id],
        }
    return _resolve_graph(
        source_id=source_id,
        person_id=str(uuid4()),
        bundles=bundles,
        poi_facts=[],
        regions=regions,
        passages=passages,
        findings=[],
        batch_count=len(bundles),
        passage_evidence=True,
    )


from regional_knowledge.source_graph_native import _resolve as _resolve_graph


def test_same_source_locator_with_two_exact_spellings_is_one_mention_plus_alias():
    proof = _evidence()
    graph = _resolve([
        _bundle("Königsberg", proof),
        _bundle("Stadt Königsberg", proof),
    ])
    assert len(graph["entities"]) == 1
    entity = graph["entities"][0]
    assert len(entity["mentions"]) == 1
    assert set(entity["mentions"][0]) == {
        "mention_id", "exact_source_spelling", "evidence"
    }
    alias = next(x for x in entity["aliases"] if x["value"] == "Stadt Königsberg")
    assert alias["alias_type"] == "spelling_variant"
    assert alias["evidence"] == entity["mentions"][0]["evidence"]
    assert alias["evidences"] == [entity["mentions"][0]["evidence"]]


def test_unverified_spelling_is_retained_as_metadata_not_promoted_to_alias():
    proof = _evidence("Königsberg")
    graph = _resolve([
        _bundle("Königsberg", proof),
        _bundle("Stadt Königsberg", proof),
    ])
    entity = graph["entities"][0]
    assert len(entity["mentions"]) == 1
    assert set(entity["metadata"]["source_spelling_variants"]) == {
        "Königsberg",
        "Stadt Königsberg",
    }
    assert not any(a["value"] == "Stadt Königsberg" for a in entity["aliases"])
