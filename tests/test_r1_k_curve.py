"""Synthetic, offline K-curve acceptance; no database, Kaggle, or BGE needed."""
import json
import os
import runpy
from pathlib import Path

import pytest
from test_kaggle_pg_driver import database
from test_kaggle_query import PASSAGE, PG, SOURCE, VECTOR, env, publish, query, tokenizer

MODULE = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'scripts/benchmarks/r1_k_curve.py'))


def test_rrf_equal_weight_full_branch_rankings():
    fused, scores = MODULE['fused_ids']([('a', .9), ('b', .7)], [('b', .1), ('c', .2)])
    assert fused == ['b', 'a', 'c']
    assert scores['b'] == 1 / 62 + 1 / 61
    assert scores['a'] == 1 / 61


def test_synthetic_complete_minimal_sets_and_read_volume():
    def row(ident, chars):
        return {'passage_id': ident, 'chars': chars}
    pool = {'families': [
        {'id': 'E01', 'stratum': 'RU→DE', 'fused': [row('p1', 10), row('p2', 20), row('p3', 30), row('p4', 40)]},
        {'id': 'N01', 'stratum': 'ложная предпосылка', 'fused': [row('n1', 4), row('n2', 8)]},
    ]}
    gold = {'E01': [['p1', 'p4'], ['p4', 'p2']], 'N01': [['n2']]}
    result = MODULE['score_pool'](pool, gold)['k_curve']
    assert result['RU→DE']['3']['complete'] == 0
    assert result['RU→DE']['5']['complete'] == 1
    assert result['RU→DE']['3']['mean_read_chars'] == 60
    assert result['RU→DE']['20']['mean_read_chars'] == 100
    assert result['ложная предпосылка']['3']['complete'] == 1
    assert result['ALL']['3']['complete_fraction'] == .5
    assert all(result['ALL'][str(a)]['complete'] <= result['ALL'][str(b)]['complete']
               for a, b in zip(MODULE['KS'], MODULE['KS'][1:]))
    assert 'p4' not in json.dumps(result)  # Gold identifiers never appear in aggregates.


def test_score_cli_is_offline_and_output_private(tmp_path, monkeypatch):
    import os
    import sys
    monkeypatch.delenv('RKB_R1_PG_DSN', raising=False)
    monkeypatch.delenv('RKB_R1_BGE_DIR', raising=False)
    pool = tmp_path / 'pool.json'
    gold = tmp_path / 'gold.json'
    out = tmp_path / 'report.json'
    pool.write_text(json.dumps({'families': [
        {'id': 'A', 'stratum': 'RU→RU', 'fused': [{'passage_id': 'a', 'chars': 7}]}
    ]}))
    gold.write_text(json.dumps({'A': [['a']]}))
    monkeypatch.setattr(sys, 'argv', ['r1_k_curve.py', 'score', str(pool), str(out), '--gold', str(gold)])
    MODULE['main']()
    assert json.loads(out.read_text())['k_curve']['ALL']['3']['complete'] == 1
    assert os.stat(out).st_mode & 0o077 == 0


def test_variant_ordering_and_sql_read_only():
    sql = MODULE['LEXICAL_VARIANT_SQL']
    assert 'websearch_to_tsquery(c, %s)' in sql
    assert "c = 'pg_catalog.simple'::regconfig" in sql
    assert "strpos(q::text, '!') > 0" in sql
    assert 'JOIN rkb_v4.active_revision' in sql and 's.accepted AND NOT s.withdrawn' in sql
    assert all(x not in sql.upper() for x in ('CREATE ', 'UPDATE ', 'DELETE ', 'INSERT '))
    assert 'ORDER BY coverage DESC, score DESC, passage_id' in sql.format(
        order='coverage DESC, score DESC, passage_id')


@pytest.mark.skipif(not (os.environ.get('RKB_KAGGLE_TEST_DSN')
                        or os.environ.get('RKB_PG_DRIVER_FIXTURE_SOCKET')),
                    reason='disposable PG17 fixture required')
@pytest.mark.asyncio
async def test_pg_lexical_pool_variants(database):
    ids = ['10000000-0000-0000-0000-000000000081',
           '10000000-0000-0000-0000-000000000082',
           '10000000-0000-0000-0000-000000000083']
    vec = '[1,' + ','.join(['0'] * 1023) + ']'
    async with database.transaction():
        for ordinal, ident, body, lang in [
            (81, ids[0], 'Университет дата обсерватория', 'ru'),
            (82, ids[1], 'Университет ' * 12, 'ru'),
            (83, ids[2], 'foo', 'simple'),
        ]:
            await database.execute("""INSERT INTO rkb_v4.passage_search
                (passage_id,source_id,revision,ordinal,locator,body,language,config,embedding)
                VALUES (%s,'00000000-0000-0000-0000-000000000001',1,%s,'test',%s,
                    %s,%s::regconfig,%s::public.vector)""",
                (ident, ordinal, body, lang, 'pg_catalog.' + ('russian' if lang == 'ru' else lang), vec))
        async def pool(kind, question):
            order = ('coverage DESC, score DESC, passage_id' if kind == 'coverage'
                     else 'score DESC, passage_id')
            sql = MODULE['LEXICAL_VARIANT_SQL'].format(order=order)
            result = await (await database.execute(sql, (question, 100, 100))).fetchall()
            return [str(row[0]) for row in result]
        question = 'университет дата обсерватория профессор'
        baseline = await (await database.execute(
            'SELECT passage_id FROM rkb_v4.lexical_candidates(%s,100)', (question,))).fetchall()
        assert baseline == []
        assert set(await pool('or', question)) == set(ids[:2])
        assert (await pool('coverage', question))[0] == ids[0]
        assert await pool('or', 'университет -обсерватория') == [ids[1]]
        assert await pool('or', 'foo missing') == []


@PG
@pytest.mark.asyncio
async def test_dense_candidate_cutoff_and_fusion_displacement(env):
    """The same public MISS@10/scoped second place has two distinguishable causes."""
    from math import sqrt
    from uuid import UUID
    from regional_knowledge.kaggle_protocol import QueryFilters
    from regional_knowledge.kaggle_query import execute_query
    from regional_knowledge.kaggle_search import vector_literal

    question = 'tower donor 1630'
    gold = UUID(int=2)
    other = UUID(int=202)
    admin, reader = env['admin'], env['connection']
    # The existing fixture passage is the near neighbour in SOURCE. The new
    # passage is the only one that names the donor. Ten unrelated register
    # entries repeat the question words, without providing that fact.
    rows = []
    for n in range(111):
        if n == 0:
            source, body, x, y = SOURCE, 'Ada Wren paid for the tower in 1630.', .9, -.1
        else:
            source = str(other)
            body = question if n <= 10 else 'Register entry.'
            x, y = .83 - n / 1000, .4 + n / 1000
        vector = [x, y, sqrt(1 - x*x - y*y)] + [0.] * 1021
        rows.append((UUID(int=n + 2), source, n + 1, f'page {n + 1}', body, vector_literal(vector)))
    async with admin.transaction():
        for migration in ('040_lexical_restore_and.sql', '043_hydrate_window.sql'):
            await admin.execute((Path(__file__).resolve().parents[1] / 'sql/kaggle' / migration).read_text(), prepare=False)
        await admin.execute("INSERT INTO rkb_v4.sources VALUES (%s,'register',true,false)", (other,))
        await admin.execute("INSERT INTO rkb_v4.revisions VALUES (%s,1)", (other,))
        await admin.execute("INSERT INTO rkb_v4.active_revision VALUES (%s,1)", (other,))
        async with admin.cursor() as cur:
            await cur.executemany("""INSERT INTO rkb_v4.passage_search
                (passage_id,source_id,revision,ordinal,locator,body,language,config,embedding)
                VALUES (%s,%s,1,%s,%s,%s,'simple','pg_catalog.simple',%s::vector)""", rows)
    await publish(env)
    # Isolate the two deterministic mechanisms from approximate-index recall.
    # The reader belongs exclusively to this disposable test and closes at teardown.
    async with reader.transaction():
        await reader.execute('SET enable_indexscan=off')

    for vector, expected_dense in ((VECTOR, 2), ([.8, .6] + [0.] * 1022, 112)):
        async with reader.transaction():
            literal = vector_literal(vector)
            dense = await (await reader.execute(
                'SELECT * FROM rkb_v4.dense_candidates(%s::vector,100)', (literal,))).fetchall()
            lexical = await (await reader.execute(
                'SELECT * FROM rkb_v4.lexical_candidates(%s,100)', (question,))).fetchall()
            exact = await (await reader.execute("""SELECT passage_id FROM rkb_v4.passage_search
                ORDER BY embedding <=> %s::vector,passage_id""", (literal,))).fetchall()
        assert len(exact) == 112 and exact[expected_dense - 1] == (gold,)
        assert [row[0] for row in dense] == [row[0] for row in exact[:100]]
        assert len(lexical) == 10 and gold not in [row[0] for row in lexical]
        ranked, _ = MODULE['fused_ids'](lexical, dense)
        if expected_dense == 2:
            assert ranked[11] == str(gold)
        else:
            assert str(gold) not in ranked

        async def encode(_):
            return vector

        for scope, expected in ((None, ranked[:10]), ((SOURCE,), [PASSAGE, str(gold)])):
            request = query(query=question, evidence_limit=10, filters=QueryFilters(source_ids=scope, kinds=('source',)))
            result = await execute_query(request, acquire=env['acquire'], tokenizer=tokenizer(), encode=encode)
            assert result.status == 'ok'
            actual = [item.id for item in result.evidence]
            assert actual == expected, (expected_dense, scope, actual, expected)


def test_pool_cli_passes_lexical_choice(tmp_path, monkeypatch):
    import sys
    pool_in, pool_out = tmp_path / 'bank.json', tmp_path / 'pool.json'
    pool_in.write_text('{"families":[]}')
    seen = []
    def collect(data, choice):
        seen.append(choice)
        return {'families': []}
    monkeypatch.setitem(MODULE['main'].__globals__, 'collect_pool', collect)
    monkeypatch.setattr(sys, 'argv', ['r1_k_curve.py', 'pool', str(pool_in),
                                     str(pool_out), '--lexical', 'coverage'])
    MODULE['main']()
    assert seen == ['coverage']
