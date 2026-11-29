"""Synthetic archived page bytes; no corpus, model, provider or live runtime."""
import base64
from contextlib import contextmanager
from io import BytesIO
import json
import sqlite3
from types import SimpleNamespace as N
from uuid import UUID, uuid5

from PIL import Image
import pytest

from regional_knowledge.original_intake import OriginalIntakeError, digest, issued_image_receipt
from regional_knowledge.original_intake_controller import OriginalIntakeController
from test_source_stage import original


def archived_owner(tmp_path, *, issued=True, corrupt=False, changed_binding=False):
    receipt=original(); path=tmp_path/'issued.sqlite'; calls=[]
    image=BytesIO(); Image.new('RGB',(20,30),'red').save(image,format='JPEG'); pixels=image.getvalue()
    prior=issued_image_receipt(receipt,dict(page_id=str(uuid5(UUID(receipt.source_id),'page:1:0')),
        physical_page_index=0,original_sha256=receipt.sha256,parser_sha256=receipt.parser_sha256,
        width=20.,height=30.,image_sha256=digest(pixels),mime_type='image/jpeg',
        preview_render=dict(width=20,height=30,preview_only=True)))
    @contextmanager
    def connect(**kwargs):
        assert kwargs.get('write') is False
        db=sqlite3.connect(path); db.row_factory=sqlite3.Row
        try:yield db
        finally:db.close()
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE rkb_original_intakes(ingestion_id TEXT,actor TEXT,spec_json TEXT,receipt_json TEXT,storage_sha256 TEXT,acquisition_json TEXT)')
        db.execute('CREATE TABLE rkb_original_image_issuance(ingestion_id TEXT,physical_page_index INTEGER,receipt_json TEXT)')
        db.execute('INSERT INTO rkb_original_intakes VALUES(?,?,?,?,?,?)',(receipt.ingestion_id,'owner',
            json.dumps(dict(source_id=receipt.source_id)),json.dumps(receipt.wire()),'store',
            json.dumps(dict(handle='evicted-native-original',sha256=receipt.sha256,spec=dict(source_id=receipt.source_id,ingestion_id=receipt.ingestion_id)))))
        if issued:db.execute('INSERT INTO rkb_original_image_issuance VALUES(?,?,?)',(receipt.ingestion_id,0,json.dumps(prior)))
    current=[True]; owner=object.__new__(OriginalIntakeController)
    owner.queue=N(connect=connect); owner._storage='store'; owner.binding_current=lambda binding:current[0]
    owner.spool=N(journal=N(stream='synthetic-stream'))
    def forbidden(**kwargs):
        pytest.fail('Illustration preview must not call object storage')
    owner.store=N(client=N(head_object=forbidden,get_object=forbidden))
    async def phase(binding,name,args,**kwargs):
        if 'image_offset' not in args:
            calls.append('native-render')
            return dict(prior,image_size=len(pixels))
        calls.append('image-read')
        if changed_binding:current[0]=False
        return dict(image_offset=args['image_offset'],image_size=len(pixels),
            image_sha256=digest(pixels),image_b64=base64.b64encode(b'x'*len(pixels) if corrupt else pixels).decode())
    owner._phase=phase
    return owner,N(source_id=receipt.source_id,ingestion_id=receipt.ingestion_id),pixels,calls


@pytest.mark.asyncio
async def test_issued_illustration_uses_exact_native_bytes_without_object_store(tmp_path):
    owner,figure,pixels,calls=archived_owner(tmp_path)
    assert await owner.illustration_page(dict(vars(figure),physical_page_index=0),N(run_id="fixture"))==pixels
    assert calls==['native-render','image-read']


@pytest.mark.asyncio
@pytest.mark.parametrize('corrupt,changed_binding,reason',[
    (True,False,'original_page_image_changed'),
    (False,True,'original_current_binding_required'),
])
async def test_issued_illustration_keeps_byte_and_current_binding_fences(tmp_path,corrupt,changed_binding,reason):
    owner,figure,_,calls=archived_owner(tmp_path,corrupt=corrupt,changed_binding=changed_binding)
    with pytest.raises(OriginalIntakeError,match=reason):
        await owner.illustration_page(dict(vars(figure),physical_page_index=0),N(run_id="fixture"))
    assert calls==['native-render','image-read']


@pytest.mark.asyncio
async def test_unissued_illustration_keeps_existing_native_page_route(tmp_path):
    owner,figure,_,calls=archived_owner(tmp_path,issued=False)
    async def page_data(binding,record,index,cursor,*,restore):
        calls.append('existing-page-route'); assert record['handle']=='evicted-native-original'
        return record,{},b'existing-route-bytes'
    owner._page_data=page_data
    assert await owner.illustration_page(dict(vars(figure),physical_page_index=0),N(run_id="fixture"))==b'existing-route-bytes'
    assert calls==['existing-page-route']


@pytest.mark.asyncio
async def test_changed_issued_receipt_cannot_authorize_native_pixels(tmp_path):
    owner,figure,_,calls=archived_owner(tmp_path)
    with sqlite3.connect(tmp_path/'issued.sqlite') as db:
        prior=json.loads(db.execute('SELECT receipt_json FROM rkb_original_image_issuance').fetchone()[0])
        prior['original_receipt_sha256']='f'*64
        db.execute('UPDATE rkb_original_image_issuance SET receipt_json=?',(json.dumps(prior),))
    with pytest.raises(OriginalIntakeError,match='original_source_image_receipt_changed'):
        await owner.illustration_page(dict(vars(figure),physical_page_index=0),N(run_id="fixture"))
    assert calls==[]
