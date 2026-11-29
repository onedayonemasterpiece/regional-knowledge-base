"""A requested preview uses the resident read channel, never cloud storage."""
import base64
import copy
import json
from types import SimpleNamespace

import pytest

from regional_knowledge.original_intake import canonical, digest
from regional_knowledge.original_intake_controller import OriginalIntakeController
from test_queue_writer import owner
from test_read_authority import auth
from test_participants import people
from test_kaggle_original_intake import native


@pytest.mark.asyncio
@pytest.mark.parametrize('already_issued', [False, True])
async def test_page_preview_works_with_denied_object_store(owner, already_issued):
    image = b'jpeg-fixture' * 13000  # Larger than one bounded control reply.
    page = dict(page_id='page', original_sha256='a'*64, parser_sha256='b'*64,
        width=100, height=200, image_size=len(image), image_sha256=digest(image),
        mime_type='image/jpeg', preview_render={'width':100,'height':200},
        native_text_info={}, physical_page_index=0)
    record = dict(handle='owned', sha256='a'*64, spec={'ingestion_id':'book','source_id':'source'})
    controller = object.__new__(OriginalIntakeController)
    controller.queue = owner.q
    controller.spool = SimpleNamespace(journal=SimpleNamespace(stream="fixture"))
    with owner.q.connect() as db:
        db.execute('CREATE TABLE rkb_original_image_issuance(ingestion_id TEXT,physical_page_index INTEGER,receipt_json TEXT)')
        if already_issued:
            db.execute('INSERT INTO rkb_original_image_issuance VALUES(?,?,?)',
                ('book',0,canonical(page).decode()))
    offsets = []
    async def phase(binding, operation, args, **kw):
        assert operation == 'original_pages'
        if 'image_offset' not in args:
            return copy.deepcopy(page)
        offset = args['image_offset']; offsets.append(offset)
        return dict(image_offset=offset, image_size=len(image), image_sha256=digest(image),
            image_b64=base64.b64encode(image[offset:offset+65536]).decode())
    async def forbidden(*args, **kw):
        pytest.fail('A page preview attempted the forbidden object-store archive/read')
    controller._phase = phase
    controller._archive = controller._head = controller._image_data = forbidden
    observed_record, observed_page, data = await controller._page_data(
        SimpleNamespace(run_id='run'), record, 0, {'block':0,'offset':0,'text':0}, restore=forbidden,
        page_read=forbidden)
    assert data == image
    assert offsets == list(range(0,len(image),65536))
    assert observed_record == record and observed_page['image_sha256'] == digest(image)


@pytest.mark.asyncio
async def test_native_preview_piece_keeps_source_and_live_lease(native):
    from regional_knowledge.original_intake import OriginalIntakeError
    n = native.handler
    image = b'preview' * 24000
    path = n.root / 'page-fixture.jpg'; path.write_bytes(image)
    n._records['owned'] = dict(sha256=digest(image),spec={'source_id':'source','ingestion_id':'book'},
        pages={0:dict(path=path,size=len(image),sha256=digest(image))})
    request = SimpleNamespace(connection_generation=1,source_id='source',page_start=0,
        original=SimpleNamespace(handle='owned',original_sha256=digest(image),
            ingestion_id='book',cursor={'block':0,'offset':0,'text':0},image_offset=65536))
    result = await n.read_page(request,lease_current=lambda:True)
    assert base64.b64decode(result['image_b64']) == image[65536:131072]
    assert result['image_sha256'] == digest(image)
    request.source_id = 'other'
    with pytest.raises(OriginalIntakeError,match='owned_ingestion'):
        await n.read_page(request,lease_current=lambda:True)
    request.source_id = 'source'
    checks = iter([True,False])
    with pytest.raises(OriginalIntakeError,match='current_binding'):
        await n.read_page(request,lease_current=lambda:next(checks))
    assert not native.transfer.calls
