"""Existing-owner original workflow; Dev handles metadata and scoped tickets only."""
from __future__ import annotations

import asyncio
import base64
import json
import logging
from collections import OrderedDict
import secrets
import time
from uuid import UUID,uuid5

from .backend import RenderedPage,RenderedPageBatch
from .kaggle_original_parser import MODEL_PAGE_BYTE_LIMIT
from .contracts import ChatFile
from .telegram_original import TelegramOriginalLocator
from .kaggle_recovery_dispatch import RecoveryPhaseDispatch,_RETRYABLE_TELEGRAM_ACQUIRE
from .native_snapshot_transfer import SnapshotTicket,origin
from .original_intake import (OriginalIntakeSpec,OriginalIntakeStatus,VerifiedOriginalReceipt,
    OriginalIntakeError,OriginalIntakeRejected,TERMINAL_REJECTIONS,NativePagesProof,PHASES,canonical,digest,text,uuid_value,
    decode_page_cursor,encode_page_cursor,assemble_native_page,issued_image_receipt)
from .recovery_s3 import _blocking,_missing
from .source_stage import MAX_BATCH_PAGES

_PAGE_PROOF_CACHE_MAX_ENTRIES = 64
_PAGE_PROOF_CACHE_MAX_BYTES = 32 * 1024 * 1024
_PAGE_CHUNK_CACHE_MAX_PAGES = 128
_PAGE_CHUNK_CACHE_MAX_FRAGMENTS = 4096
_PAGE_CHUNK_CACHE_MAX_BYTES = 32 * 1024 * 1024

_LOG=logging.getLogger(__name__)
_RESTORE_LOG=logging.getLogger(__name__+'.restore')
_RESTORE_LOG.setLevel(logging.INFO)


class OriginalIntakeController:
    def __init__(self,*,queue,spool,participants,object_store,binding_current,current_binding,
                 allowed_origins,max_bytes=128*1024*1024):
        from .dataset_recovery_store import DatasetRecoveryStore
        recovery=spool.journal.store
        if type(recovery) is DatasetRecoveryStore:
            same_storage=(recovery.queue is queue and getattr(recovery.writer_guard,'queue',None) is queue)
        else:
            same_storage=(object_store.client is getattr(recovery,'client',None)
                and object_store.bucket==getattr(recovery,'bucket',None))
        if (spool.queue is not queue or spool.participants is not participants
                or not same_storage
                or not callable(binding_current) or not callable(current_binding)
                or type(allowed_origins) is not frozenset or not 1<=len(allowed_origins)<=4
                or any(origin(s)!=s for s in allowed_origins)
                or type(max_bytes) is not int or not 1<=max_bytes<=512*1024*1024):
            raise TypeError('same configured original intake owners required')
        self.queue,self.spool,self.participants=queue,spool,participants
        self.store,self.binding_current,self.current_binding=object_store,binding_current,current_binding
        self.allowed_origins,self.max_bytes=allowed_origins,max_bytes
        self._private={};self._lock=asyncio.Lock()
        self._reset_page_chunk_cache()
        self._reset_page_proof_cache()
        self._storage=digest(canonical([self.store.client.meta.endpoint_url,self.store.bucket]))
        with queue.connect() as db:
            # Only bounded image identity metadata, not page text or pixels.
            # It survives controller restart so stage retry needs no re-render.
            db.execute('''CREATE TABLE IF NOT EXISTS rkb_original_image_issuance(
                ingestion_id TEXT NOT NULL,physical_page_index INTEGER NOT NULL,
                receipt_json TEXT NOT NULL,PRIMARY KEY(ingestion_id,physical_page_index))''')
            db.execute('''CREATE TABLE IF NOT EXISTS rkb_original_intakes(
                ingestion_id TEXT PRIMARY KEY,actor TEXT NOT NULL,operation_id TEXT NOT NULL,
                spec_json TEXT NOT NULL,storage_sha256 TEXT NOT NULL,acquisition_json TEXT,receipt_json TEXT,
                UNIQUE(actor,operation_id))''')
            if 'failure_code' not in {r['name'] for r in db.execute('PRAGMA table_info(rkb_original_intakes)')}:
                db.execute('ALTER TABLE rkb_original_intakes ADD COLUMN failure_code TEXT')
            if 'telegram_locator_json' not in {r['name'] for r in db.execute('PRAGMA table_info(rkb_original_intakes)')}:
                db.execute('ALTER TABLE rkb_original_intakes ADD COLUMN telegram_locator_json TEXT')
            if 'restore_json' not in {r['name'] for r in db.execute('PRAGMA table_info(rkb_original_intakes)')}:
                db.execute('ALTER TABLE rkb_original_intakes ADD COLUMN restore_json TEXT')

    async def _authorize(self,context):
        actor=await self.spool._authorize(context)
        binding=await asyncio.to_thread(self.current_binding)
        if not self.binding_current(binding):raise OriginalIntakeError('original_current_binding_required')
        return actor,binding

    def _row(self,actor,ingestion_id):
        uuid_value(ingestion_id)
        with self.queue.connect(write=False) as db:
            row=db.execute('SELECT * FROM rkb_original_intakes WHERE ingestion_id=? AND actor=?',(ingestion_id,actor)).fetchone()
            if row is None or row['storage_sha256']!=self._storage:raise OriginalIntakeError('original_owned_ingestion_required')
            return dict(row)

    def _bridge(self,binding):
        with self.queue.connect(write=False) as db:
            run=db.execute('SELECT * FROM runs WHERE id=?',(binding.run_id,)).fetchone()
            if run is None:raise OriginalIntakeError('original_runtime_unavailable')
            identity=(binding.run_id,run['launch_nonce'],binding.runtime_incarnation)
        bridge=getattr(self.queue,'_recovery_phases',None)
        if type(bridge) is not RecoveryPhaseDispatch or bridge.identity!=identity or not bridge.current(binding):
            raise OriginalIntakeError('original_maintenance_binding_changed')
        previous=getattr(bridge,'original_intake',None)
        if previous is not None and previous is not self:raise OriginalIntakeError('original_maintenance_owner_changed')
        bridge.original_intake=self
        return bridge

    async def dispatch_transfer(self,identity,binding):
        if identity['phase'] not in PHASES:raise PermissionError('original transfer binding unavailable')
        self._bridge(binding)
        if identity['phase']=='original_caption':return None
        if identity['phase']=='original_pages':return {}
        if (identity['phase'] in ('original_archive','original_verify') and 'page_index' not in identity['arguments']
                and identity['operation_key'] not in self._private):
            return None
        if identity['phase']=='original_acquire' and 'telegram_locator' in identity['arguments']:
            # Both source intake and verified restore use the same leased client.
            TelegramOriginalLocator.from_wire(identity['arguments']['telegram_locator'])
            return None
        private=self._private.get(identity['operation_key'])
        if private is None:raise OriginalIntakeError('original_ephemeral_ticket_requires_retry')
        return private

    async def _phase(self,binding,phase,args,private=None,*,operation_key=None,page_read=None):
        key=operation_key or digest(canonical(dict(phase=phase,args=args)))
        if private is not None:self._private[key]=private
        value=await self._bridge(binding).request(binding,phase,args,operation_key=key,**({'page_read':page_read} if page_read is not None else {}))
        self._private.pop(key,None)
        if type(value) is not dict:raise OriginalIntakeError('original_native_receipt_invalid')
        if 'error' in value:
            code=value.get('error')
            if value.get('terminal') is True and code in TERMINAL_REJECTIONS:raise OriginalIntakeRejected(code)
            if code in ('original_retained_bytes_unavailable','original_djvu_decoder_required','original_telegram_binding_required','original_telegram_send_unknown','original_telegram_caption_unknown','original_telegram_sender_unknown','original_telegram_editability_unknown','original_telegram_document_changed'):
                raise OriginalIntakeError(code)
            _LOG.warning('original_phase_error phase=%s code=%.80r',phase,code)
            raise OriginalIntakeError('original_native_receipt_unavailable')
        return value

    async def _head(self,key,size,version=None):
        def read():
            try:result=self.store.client.head_object(Bucket=self.store.bucket,Key=key)
            except Exception as exc:
                if _missing(exc):return None
                raise OriginalIntakeError('original_storage_head_unknown') from None
            etag=result.get('ETag');length=result.get('ContentLength')
            if (type(length) is not int or (length!=size if size is not None else not 1<=length<=MODEL_PAGE_BYTE_LIMIT)
                    or type(etag) is not str or not 1<=len(etag)<=512):
                raise OriginalIntakeError('original_storage_receipt_unverified')
            if version is not None and etag!=version:raise OriginalIntakeError('original_storage_version_changed')
            return (etag,length) if size is None else etag
        return await _blocking(read)

    async def _ticket(self,binding,operation,method,key,size,sha256,version=None):
        if not self.binding_current(binding):raise OriginalIntakeError('original_current_binding_required')
        params=dict(Bucket=self.store.bucket,Key=key)
        headers={'Content-Length':str(size),'Content-Type':'application/octet-stream','If-None-Match':'*'}
        if method=='PUT':params.update(ContentLength=size,ContentType='application/octet-stream',IfNoneMatch='*')
        else:params['IfMatch']=version;headers={'If-Match':version}
        url=await _blocking(lambda:self.store.client.generate_presigned_url('put_object' if method=='PUT' else 'get_object',
            Params=params,ExpiresIn=120,HttpMethod=method))
        if not self.binding_current(binding) or origin(url) not in self.allowed_origins:
            raise OriginalIntakeError('original_ticket_origin_or_generation')
        return SnapshotTicket(method,digest(operation.encode()),key,size,sha256,time.time()+120,url,tuple(headers.items())).wire()

    async def _archive(self,binding,record):
        args=dict(handle=record['handle'],original_sha256=record['sha256'])
        try:
            receipt=await self._phase(binding,'original_archive',args)
        except OriginalIntakeError as exc:
            if str(exc)!='original_telegram_send_unknown':raise
            try:
                receipt=await self._phase(binding,'original_verify',args,
                    operation_key='original-presence:'+secrets.token_hex(24))
            except OriginalIntakeError as observed:
                if str(observed)=='original_retained_bytes_unavailable':
                    raise OriginalIntakeError('original_telegram_send_unknown') from None
                raise
        locator=TelegramOriginalLocator.from_wire(receipt['telegram_locator'])
        if ((locator.sha256,locator.size)!=(record['sha256'],record['size'])
                or receipt.get('key')!='telegram/'+digest(canonical(locator.wire()))
                or receipt.get('acquisition_sha256')!=record['acquisition_sha256']):
            raise OriginalIntakeError('original_telegram_archive_receipt_changed')
        return receipt

    async def begin(self,context,*,operation_id,source_id,ingestion_id,file,max_bytes=128*1024*1024):
        actor,binding=await self._authorize(context)
        text(operation_id);uuid_value(source_id);uuid_value(ingestion_id)
        telegram=type(file) is TelegramOriginalLocator
        if not isinstance(file,ChatFile) and not telegram:raise OriginalIntakeError('original_chat_file_required')
        locator_json=canonical(file.wire()).decode() if telegram else None
        if type(max_bytes) is not int or not 1<=max_bytes<=self.max_bytes:raise OriginalIntakeError('original_byte_bound')
        # The caller may now offer a larger size/page budget, but it must
        # never mutate an already persisted operation's canonical input.
        # Historical 2MiB/32-page jobs remain valid exact replay inputs.
        request_id=str(uuid5(UUID(ingestion_id),'original:'+operation_id))
        spec=OriginalIntakeSpec(source_id,ingestion_id,request_id,file.file_id,
            file_name=file.file_name,mime_type=file.mime_type,max_bytes=max_bytes,
            **(dict(expected_sha256=file.sha256,expected_size=file.size) if telegram else {}))
        async with self._lock:
            with self.queue.connect() as db:
                prior=db.execute('SELECT * FROM rkb_original_intakes WHERE ingestion_id=?',(ingestion_id,)).fetchone()
                if prior is not None:
                    stored=OriginalIntakeSpec.from_wire(json.loads(prior['spec_json']))
                    if (prior['actor']!=actor or prior['operation_id']!=operation_id
                            or prior['storage_sha256']!=self._storage
                            or telegram and (stored.expected_sha256,stored.expected_size)!=(spec.expected_sha256,spec.expected_size)
                            or (stored.source_id,stored.ingestion_id,stored.request_id,stored.file_id,
                                stored.file_name,stored.mime_type)!=(source_id,ingestion_id,request_id,
                                    file.file_id,file.file_name,file.mime_type)
                            or stored.max_bytes>self.max_bytes):
                        raise OriginalIntakeError('original_operation_changed')
                    spec=stored
                else:
                    db.execute('INSERT INTO rkb_original_intakes(ingestion_id,actor,operation_id,spec_json,storage_sha256,telegram_locator_json) VALUES(?,?,?,?,?,?)',
                        (ingestion_id,actor,operation_id,canonical(spec.wire()).decode(),self._storage,locator_json))
            row=self._row(actor,ingestion_id)
            try:
                if row['failure_code'] is not None:return OriginalIntakeStatus(ingestion_id,'rejected',reason=row['failure_code'])
                if row['receipt_json'] is not None:return await self.status(context,ingestion_id)
                if row['acquisition_json'] is None:
                    args={'spec':spec.wire()}
                    if telegram:args['telegram_locator']=file.wire()
                    record=await self._phase(binding,'original_acquire',args,
                        None if telegram else {'download_url':str(file.download_url)})
                    if record.get('spec')!=spec.wire():raise OriginalIntakeError('original_acquisition_changed')
                    with self.queue.connect() as db:db.execute('UPDATE rkb_original_intakes SET acquisition_json=? WHERE ingestion_id=?',
                        (canonical(record).decode(),ingestion_id))
                else:record=json.loads(row['acquisition_json'])
                receipt=await self._complete(context,binding,record)
                return OriginalIntakeStatus(ingestion_id,'verified',receipt)
            except asyncio.CancelledError:raise
            except OriginalIntakeRejected as exc:return self._reject(ingestion_id,exc.code)
            except OriginalIntakeError as exc:
                if str(exc)=='original_telegram_document_changed':return self._reject(ingestion_id,str(exc))
                if str(exc)=='original_telegram_binding_required':
                    return OriginalIntakeStatus(ingestion_id,'pending',reason=str(exc))
                return OriginalIntakeStatus(ingestion_id,'pending',reason='original_intake_unknown_retry_same_operation')
            except Exception:
                _LOG.warning('original_intake state=pending run_id=%s ingestion_id=%s reason=receipt_unresolved',binding.run_id,ingestion_id)
                return OriginalIntakeStatus(ingestion_id,'pending',reason='original_intake_unknown_retry_same_operation')

    def _reject(self,ingestion_id,code):
        if code not in TERMINAL_REJECTIONS and code!='original_telegram_document_changed':raise OriginalIntakeError('original_rejection_invalid')
        with self.queue.connect() as db:db.execute('UPDATE rkb_original_intakes SET failure_code=? WHERE ingestion_id=?',(code,ingestion_id))
        return OriginalIntakeStatus(ingestion_id,'rejected',reason=code)

    async def _complete(self,context,binding,record):
        native=await self._archive(binding,record);spec=OriginalIntakeSpec.from_wire(record['spec'])
        receipt=VerifiedOriginalReceipt(spec.source_id,spec.ingestion_id,spec.request_id,1,record['sha256'],record['size'],
            native['key'],native['native_version'],record['format'],record['page_count'],record['parser_sha256'],
            record['acquisition_sha256'],native['native_verification_sha256'])
        await self._authorize(context)
        with self.queue.connect() as db:db.execute(
            'UPDATE rkb_original_intakes SET receipt_json=?,telegram_locator_json=? WHERE ingestion_id=?',
            (canonical(receipt.wire()).decode(),canonical(native['telegram_locator']).decode(),spec.ingestion_id))
        _LOG.info('original_intake state=verified run_id=%s ingestion_id=%s',binding.run_id,spec.ingestion_id)
        return receipt

    async def verified(self,context,ingestion_id):
        actor,binding=await self._authorize(context);row=self._row(actor,ingestion_id)
        if row['receipt_json'] is None:return None
        receipt=VerifiedOriginalReceipt.from_wire(json.loads(row['receipt_json']))
        if row['telegram_locator_json'] is not None or receipt.key.startswith('telegram/'):
            locator=TelegramOriginalLocator.from_wire(json.loads(row['telegram_locator_json']))
            if (receipt.key.startswith('telegram/') and receipt.key!='telegram/'+digest(canonical(locator.wire()))
                    or (receipt.sha256,receipt.size)!=(locator.sha256,locator.size)):
                raise OriginalIntakeError('original_telegram_receipt_changed')
        elif await self._head(receipt.key,receipt.size,receipt.native_version) is None:
            raise OriginalIntakeError('original_verified_object_missing')
        if not self.binding_current(binding):raise OriginalIntakeError('original_current_binding_required')
        return receipt

    async def caption(self,context,ingestion_id,*,caption=None):
        """Owner-only metadata observation/update via the existing ORIGINAL lease."""
        actor,binding=await self._authorize(context)
        row=self._row(actor,ingestion_id)
        if row['receipt_json'] is None or row['telegram_locator_json'] is None:return None
        receipt=VerifiedOriginalReceipt.from_wire(json.loads(row['receipt_json']))
        locator=TelegramOriginalLocator.from_wire(json.loads(row['telegram_locator_json']))
        if ((locator.sha256,locator.size)!=(receipt.sha256,receipt.size)
                or receipt.key.startswith('telegram/') and receipt.key!='telegram/'+digest(canonical(locator.wire()))):
            raise OriginalIntakeError('original_telegram_receipt_changed')
        args=dict(telegram_locator=locator.wire(),ingestion_id=ingestion_id)
        if caption is not None:args['caption']=caption
        return await self._phase(binding,'original_caption',args)

    async def status(self,context,ingestion_id):
        actor,binding=await self._authorize(context);row=self._row(actor,ingestion_id)
        if row['failure_code'] is not None:return OriginalIntakeStatus(ingestion_id,'rejected',reason=row['failure_code'])
        try:
            receipt=await self.verified(context,ingestion_id)
            if receipt is not None:
                if row['telegram_locator_json'] is None:
                    try:await self._archive_verified_original(context,ingestion_id)
                    except Exception as exc:
                        _LOG.warning('original_archive state=pending run_id=%s ingestion_id=%s error_class=%s',
                            binding.run_id,ingestion_id,type(exc).__name__)
                return OriginalIntakeStatus(ingestion_id,'verified',receipt)
            record=json.loads(row['acquisition_json']) if row['acquisition_json'] else None
            if record is None:
                spec=json.loads(row['spec_json']);args={'spec':spec}
                if row['telegram_locator_json'] is not None:
                    args['telegram_locator']=TelegramOriginalLocator.from_wire(json.loads(row['telegram_locator_json'])).wire()
                key=digest(canonical(dict(phase='original_acquire',args=args)))
                with self.queue.connect(write=False) as db:
                    job=db.execute('SELECT * FROM jobs WHERE actor=? AND idempotency=?',
                        ('maintenance:'+binding.run_id,'recovery:'+key)).fetchone()
                if job is None or job['state']!='done':
                    reason=('original_attachment_retry_same_file_required' if job is None and key not in self._private
                            else 'original_acquisition_pending')
                    return OriginalIntakeStatus(ingestion_id,'pending',reason=reason)
                identity=json.loads(job['identity']);result=json.loads(job['result'])
                if (identity['phase']!='original_acquire' or identity['arguments']!=args
                        or result['request_sha256']!=identity['request_sha256'] or result['phase']!='original_acquire'):
                    raise OriginalIntakeError('original_acquisition_receipt_unavailable')
                if ((result.get('value',{}).get('terminal') is True
                        and result['value'].get('error') in TERMINAL_REJECTIONS)
                        or result.get('value',{}).get('error')=='original_telegram_document_changed'):
                    return self._reject(ingestion_id,result['value']['error'])
                record=result['value']
                if row['telegram_locator_json'] is not None and record.get('error') in _RETRYABLE_TELEGRAM_ACQUIRE:
                    record=await self._phase(binding,'original_acquire',args)
                if record.get('spec')!=spec:
                    raise OriginalIntakeError('original_acquisition_receipt_unavailable')
                with self.queue.connect() as db:db.execute('UPDATE rkb_original_intakes SET acquisition_json=? WHERE ingestion_id=?',
                    (canonical(record).decode(),ingestion_id))
            receipt=await self._complete(context,binding,record)
            return OriginalIntakeStatus(ingestion_id,'verified',receipt)
        except asyncio.CancelledError:raise
        except OriginalIntakeRejected as exc:return self._reject(ingestion_id,exc.code)
        except Exception:return OriginalIntakeStatus(ingestion_id,'pending',reason='original_intake_unknown_retry_same_operation')

    async def pages(self,context,ingestion_id,cursor=None,batch_size=1,*,page_read=None,_page_image=None):
        actor,binding=await self._authorize(context);row=self._row(actor,ingestion_id)
        receipt=await self.verified(context,ingestion_id)
        if receipt is None:raise OriginalIntakeError('original_verified_receipt_required')
        if batch_size!=1:raise OriginalIntakeError('original_one_page_batch_required')
        index,native_cursor=decode_page_cursor(cursor)
        if index==receipt.page_count:
            # The exact physical page_count is a valid EOF sentinel. Do not
            # dispatch an impossible renderer request or turn EOF into a
            # misleading native_original_page_unavailable error.
            if native_cursor!=dict(block=0,offset=0,text=0):
                raise OriginalIntakeError('original_page_cursor_invalid')
            await self._authorize(context)
            return RenderedPageBatch((),None)
        if index<0 or index>receipt.page_count:
            raise OriginalIntakeError('original_page_cursor_invalid')
        record=json.loads(row['acquisition_json'])
        record,page,data=await self._page_data(binding,record,index,native_cursor,
            restore=lambda prior:self._restore_handle(context,actor,binding,receipt,prior),page_read=page_read,
            **({'_page_image':_page_image} if _page_image is not None else {}))
        await self._authorize(context)
        expected_page=str(uuid5(UUID(receipt.source_id),f'page:1:{index}'))
        if (page.get('page_id')!=expected_page or page.get('original_sha256')!=receipt.sha256
                or page.get('parser_sha256')!=receipt.parser_sha256 or page.get('native_cursor')!=native_cursor
                or page.get('page_receipt_sha256')!=digest(canonical({k:v for k,v in page.items() if k!='page_receipt_sha256'}))):
            raise OriginalIntakeError('original_page_provenance_changed')
        if index not in self._page_proofs.get(ingestion_id,{}):
            chunks=self._page_chunks.get(ingestion_id,{}).get(index,{})
            part_key=canonical(native_cursor).decode();raw=canonical(page)
            prior=chunks.get(part_key)
            if prior is not None and prior!=raw:
                self._drop_page_chunks(ingestion_id,index)
                self._remove_page_proof((ingestion_id,index))
                raise OriginalIntakeError('original_page_fragment_changed')
            self._store_page_chunk(ingestion_id,index,part_key,raw)
            chunks=self._page_chunks.get(ingestion_id,{}).get(index)
            if chunks is not None:
                self._assemble_available(ingestion_id,index,chunks)
        issued=self._record_issued_image(receipt,page)
        next_cursor=(encode_page_cursor(index,page['next_native']) if page['next_native'] is not None
            else str(index+1) if index+1<receipt.page_count else None)
        return RenderedPageBatch((RenderedPage(page['page_id'],index,None,'image/jpeg',data,
            page['native_text'],tuple(page['native_blocks']),dict(page['native_text_info'],
                original_sha256=record['sha256'],page_receipt_sha256=page['page_receipt_sha256'],
                source_image_receipt_sha256=issued['source_image_receipt_sha256'],
                image_sha256=issued['image_sha256'])),),
            next_cursor)

    async def _page_data(self,binding,record,index,native_cursor,*,restore,page_read=None,_page_image=None):
        args=dict(handle=record['handle'],original_sha256=record['sha256'],index=index,cursor=native_cursor)
        try:page=await self._phase(binding,'original_pages',args,page_read=page_read)
        except OriginalIntakeError as exc:
            if str(exc)!='original_retained_bytes_unavailable':raise
            record=await restore(record)
            args=dict(args,handle=record['handle'])
            page=await self._phase(binding,'original_pages',args,page_read=page_read)
        with self.queue.connect(write=False) as db:
            old=db.execute('SELECT receipt_json FROM rkb_original_image_issuance WHERE ingestion_id=? AND physical_page_index=?',
                (record['spec']['ingestion_id'],index)).fetchone()
        prior=json.loads(old['receipt_json']) if old else None
        if prior is not None:
            if any(prior.get(k)!=page.get(k) for k in
                    ('page_id','original_sha256','parser_sha256','width','height','image_sha256')):
                raise OriginalIntakeError('original_issued_image_changed')
        elif _page_image is not None:raise OriginalIntakeError('original_issued_image_changed')
        started=time.monotonic()
        if _page_image is None:
            if type(page['image_size']) is not int or not 1<=page['image_size']<=MODEL_PAGE_BYTE_LIMIT:
                raise OriginalIntakeError('original_render_byte_bound')
            data=bytearray()
            for offset in range(0,page['image_size'],65536):
                part=await self._phase(binding,'original_pages',dict(args,image_offset=offset),page_read=page_read)
                if (part.get('image_offset'),part.get('image_size'),part.get('image_sha256'))!=(
                        offset,page['image_size'],page['image_sha256']):
                    raise OriginalIntakeError('original_page_image_changed')
                chunk=base64.b64decode(part['image_b64'],validate=True)
                if len(chunk)!=min(65536,page['image_size']-offset):
                    raise OriginalIntakeError('original_page_image_changed')
                data.extend(chunk)
            data=bytes(data)
            if digest(data)!=page['image_sha256']:raise OriginalIntakeError('original_page_image_changed')
        else:
            if (not isinstance(_page_image,RenderedPage) or
                    (_page_image.page_id,_page_image.physical_page_index,_page_image.mime_type,len(_page_image.data),
                     _page_image.native_text_info.get('original_sha256'),_page_image.native_text_info.get('image_sha256'),
                     _page_image.native_text_info.get('source_image_receipt_sha256'))!=
                    (page['page_id'],index,page['mime_type'],page['image_size'],record['sha256'],page['image_sha256'],
                     prior['source_image_receipt_sha256'])):
                raise OriginalIntakeError('original_issued_image_changed')
            data=_page_image.data
        _LOG.info('original_page_read stage=%s run_id=%s ingestion_id=%s page_index=%s image_bytes=%s elapsed_ms=%.3f',
            'image_downloaded' if _page_image is None else 'image_reused',binding.run_id,record['spec']['ingestion_id'],index,len(data),(time.monotonic()-started)*1000)
        return record,page,data

    def _record_issued_image(self,receipt,page):
        issued=issued_image_receipt(receipt,page)
        raw=canonical(issued).decode()
        with self.queue.connect() as db:
            previous=db.execute('SELECT receipt_json FROM rkb_original_image_issuance '
                'WHERE ingestion_id=? AND physical_page_index=?',
                (receipt.ingestion_id,issued['physical_page_index'])).fetchone()
            if previous is not None and previous['receipt_json']!=raw:
                raise OriginalIntakeError('original_issued_image_changed')
            db.execute('INSERT OR IGNORE INTO rkb_original_image_issuance VALUES(?,?,?)',
                (receipt.ingestion_id,issued['physical_page_index'],raw))
        return issued

    async def selected_image_receipts(self,context,ingestion_id,selections):
        """Read only already issued pages; never download, render or scan a book."""
        actor,_=await self._authorize(context)
        self._row(actor,ingestion_id)
        receipt=await self.verified(context,ingestion_id)
        if receipt is None or type(selections) is not tuple or not 1<=len(selections)<=MAX_BATCH_PAGES:
            raise OriginalIntakeError('original_selected_image_bound')
        result=[];seen=set()
        with self.queue.connect(write=False) as db:
            for index,expected in selections:
                if type(index) is not int or not 0<=index<receipt.page_count or index in seen:
                    raise OriginalIntakeError('original_selected_image_bound')
                seen.add(index)
                row=db.execute('SELECT receipt_json FROM rkb_original_image_issuance '
                    'WHERE ingestion_id=? AND physical_page_index=?',(ingestion_id,index)).fetchone()
                if row is None:raise OriginalIntakeError('original_source_image_not_issued')
                value=json.loads(row['receipt_json'])
                if (value!=issued_image_receipt(receipt,value)
                        or (expected is not None and value['source_image_receipt_sha256']!=expected)):
                    raise OriginalIntakeError('original_source_image_receipt_changed')
                result.append(value)
        await self._authorize(context)
        return tuple(result)

    def _reset_page_chunk_cache(self):
        """Reset bounded transient fragments; the source remains durably archived."""
        self._page_chunks={}
        self._page_chunk_lru=OrderedDict()
        self._page_chunk_bytes=0
        self._page_chunk_max_pages=_PAGE_CHUNK_CACHE_MAX_PAGES
        self._page_chunk_max_fragments=_PAGE_CHUNK_CACHE_MAX_FRAGMENTS
        self._page_chunk_max_bytes=_PAGE_CHUNK_CACHE_MAX_BYTES

    def _drop_page_chunks(self,ingestion_id,index):
        chunks=self._page_chunks.get(ingestion_id,{}).pop(index,None)
        if chunks is None:return
        for part_key in chunks:
            key=(ingestion_id,index,part_key)
            size=self._page_chunk_lru.pop(key,None)
            if size is not None:self._page_chunk_bytes-=size
        if not self._page_chunks.get(ingestion_id):
            self._page_chunks.pop(ingestion_id,None)

    def _trim_page_chunk_cache(self):
        while (len(self._page_chunk_lru)>self._page_chunk_max_fragments
                or self._page_chunk_bytes>self._page_chunk_max_bytes
                or len({key[:2] for key in self._page_chunk_lru})>self._page_chunk_max_pages):
            key,size=self._page_chunk_lru.popitem(last=False)
            self._page_chunk_bytes-=size
            ingestion_id,index,part_key=key
            chunks=self._page_chunks.get(ingestion_id,{}).get(index)
            if chunks is not None:
                chunks.pop(part_key,None)
                if not chunks:self._drop_page_chunks(ingestion_id,index)

    def _store_page_chunk(self,ingestion_id,index,part_key,raw):
        if type(raw) is not bytes:raise TypeError('canonical page fragment bytes required')
        if len(raw)>self._page_chunk_max_bytes:
            raise OriginalIntakeError('original_page_fragment_capacity')
        key=(ingestion_id,index,part_key)
        old_size=self._page_chunk_lru.pop(key,None)
        if old_size is not None:self._page_chunk_bytes-=old_size
        self._page_chunks.setdefault(ingestion_id,{}).setdefault(index,{})[part_key]=raw
        self._page_chunk_lru[key]=len(raw)
        self._page_chunk_bytes+=len(raw)
        self._trim_page_chunk_cache()
        chunks=self._page_chunks.get(ingestion_id,{}).get(index)
        return chunks is not None and chunks.get(part_key)==raw

    def _reset_page_proof_cache(self):
        """Reset the bounded RAM cache; durable image receipts remain in SQLite."""
        self._page_proofs={}
        self._page_proof_lru=OrderedDict()
        self._page_proof_bytes=0
        self._page_proof_pins={}
        self._page_proof_max_entries=_PAGE_PROOF_CACHE_MAX_ENTRIES
        self._page_proof_max_bytes=_PAGE_PROOF_CACHE_MAX_BYTES

    def _remove_page_proof(self,key):
        size=self._page_proof_lru.pop(key,None)
        if size is not None:self._page_proof_bytes-=size
        ingestion_id,index=key
        pages=self._page_proofs.get(ingestion_id)
        if pages is not None:
            pages.pop(index,None)
            if not pages:self._page_proofs.pop(ingestion_id,None)

    def _trim_page_proof_cache(self):
        while (len(self._page_proof_lru)>self._page_proof_max_entries
                or self._page_proof_bytes>self._page_proof_max_bytes):
            victim=next((key for key in self._page_proof_lru if not self._page_proof_pins.get(key)),None)
            if victim is None:break
            self._remove_page_proof(victim)

    def _store_page_proof(self,ingestion_id,index,raw):
        if type(raw) is not bytes:raise TypeError('canonical page proof bytes required')
        if len(raw)>self._page_proof_max_bytes:
            raise OriginalIntakeError('original_page_proof_capacity')
        key=(ingestion_id,index)
        old_size=self._page_proof_lru.get(key,0)
        projected_count=len(self._page_proof_lru)+(0 if key in self._page_proof_lru else 1)
        projected_bytes=self._page_proof_bytes-old_size+len(raw)
        while (projected_count>self._page_proof_max_entries or projected_bytes>self._page_proof_max_bytes):
            victim=next((candidate for candidate in self._page_proof_lru
                         if candidate!=key and not self._page_proof_pins.get(candidate)),None)
            if victim is None:
                raise OriginalIntakeError('original_page_proof_capacity')
            self._remove_page_proof(victim)
            projected_count=len(self._page_proof_lru)+(0 if key in self._page_proof_lru else 1)
            projected_bytes=self._page_proof_bytes-old_size+len(raw)
        if key in self._page_proof_lru:
            self._page_proof_lru.pop(key)
            self._page_proof_bytes-=old_size
        self._page_proofs.setdefault(ingestion_id,{})[index]=raw
        self._page_proof_lru[key]=len(raw)
        self._page_proof_bytes+=len(raw)
        self._trim_page_proof_cache()

    def page_proof(self,ingestion_id,index):
        pages=self._page_proofs.get(ingestion_id)
        raw=pages.get(index) if pages is not None else None
        if raw is None:return None
        key=(ingestion_id,index)
        if key not in self._page_proof_lru:
            # Cache metadata is authoritative; an untracked proof is stale cache.
            self._remove_page_proof(key)
            return None
        self._page_proof_lru.move_to_end(key)
        self._trim_page_proof_cache()
        return raw

    def _pin_page_proofs(self,keys):
        for key in keys:self._page_proof_pins[key]=self._page_proof_pins.get(key,0)+1

    def _unpin_page_proofs(self,keys):
        for key in keys:
            count=self._page_proof_pins.get(key,0)
            if count<=1:self._page_proof_pins.pop(key,None)
            else:self._page_proof_pins[key]=count-1
        self._trim_page_proof_cache()

    def _assemble_available(self,ingestion_id,index,chunks):
        cursor=dict(block=0,offset=0,text=0);parts=[];seen=set()
        for _ in range(4096):
            key=canonical(cursor).decode()
            if key not in chunks:return
            if key in seen:raise OriginalIntakeError('original_page_cursor_did_not_advance')
            seen.add(key);part=json.loads(chunks[key]);parts.append(part);cursor=part['next_native']
            if cursor is None:
                self._store_page_proof(ingestion_id,index,canonical(assemble_native_page(parts)))
                self._drop_page_chunks(ingestion_id,index)
                return
        raise OriginalIntakeError('original_page_continuation_bound')

    @staticmethod
    def _restore_terminal(db,identity):
        """Persisted native proof, never a lease expiry or STOP acknowledgement."""
        from .kaggle_provider_terminal import CONTRACT
        try:
            prior,incarnation=identity
            run=db.execute('SELECT r.*,t.receipt_json FROM runs r JOIN bge_provider_terminal_receipts t '
                "ON t.run_id=r.id WHERE r.id=? AND r.launch_state='terminal'",(prior,)).fetchone()
            if run is None:return False
            proof=json.loads(run['receipt_json']);sealed=proof['identity']
            return (proof['contract']==CONTRACT and proof['status'] in ('COMPLETE','ERROR','CANCEL_ACKNOWLEDGED')
                and sealed['id']==prior and sealed['runtime_incarnation']==incarnation==run['runtime_incarnation']
                and all(sealed[k]==run[k] for k in ('provider_ref','provider_version','launch_nonce'))
                and not run['attachment_conflict'] and not run['channel_active'])
        except (TypeError,ValueError,KeyError):return False

    async def _restore_handle(self,context,actor,binding,receipt,old_record,*,recheck=None):
        async with self._lock:
            row=self._row(actor,receipt.ingestion_id)
            if row['receipt_json'] is None or VerifiedOriginalReceipt.from_wire(json.loads(row['receipt_json']))!=receipt:
                raise OriginalIntakeError('original_verified_restore_receipt_required')
            fresh=json.loads(row['acquisition_json'])
            if fresh['handle']!=old_record['handle']:return fresh
            locator=(TelegramOriginalLocator.from_wire(json.loads(row['telegram_locator_json']))
                if row['telegram_locator_json'] is not None else None)
            if locator is not None and ((locator.sha256,locator.size)!=(receipt.sha256,receipt.size)
                    or receipt.key.startswith('telegram/') and receipt.key!=
                    'telegram/'+digest(canonical(locator.wire()))):
                raise OriginalIntakeError('original_telegram_receipt_changed')
            if locator is None:
                if receipt.key.startswith('telegram/'):
                    raise OriginalIntakeError('original_telegram_locator_required')
                if await self._head(receipt.key,receipt.size,receipt.native_version) is None:
                    raise OriginalIntakeError('original_verified_object_missing')
            pending=json.loads(row['restore_json']) if row['restore_json'] else None
            # Reconnect may bind a fresh socket generation while the same
            # retained native transfer/result still owns its original claim.
            identity=[binding.run_id,binding.runtime_incarnation]
            if pending is not None and (type(pending) is not dict
                    or type(pending.get('identity')) not in (list,tuple) or len(pending['identity'])!=2
                    or any(type(v) is not str or not v for v in pending['identity']) or type(pending.get('args')) is not dict):
                raise OriginalIntakeError('original_restore_unknown_requires_reconciliation')
            if pending is None:
                args=dict(spec=json.loads(row['spec_json']),restore_receipt=receipt.wire(),
                    restore_nonce=secrets.token_hex(24))
                if locator is not None:args['telegram_locator']=locator.wire()
                pending=dict(identity=identity,args=args)
                with self.queue.connect() as db:db.execute('UPDATE rkb_original_intakes SET restore_json=? WHERE ingestion_id=?',
                    (canonical(pending).decode(),receipt.ingestion_id))
            elif pending['identity']!=identity:
                prior_run=pending['identity'][0]
                with self.queue.connect() as db:
                    if (prior_run==binding.run_id or not self.binding_current(binding)
                            or not self._restore_terminal(db,pending['identity'])
                            or canonical(pending['args'].get('spec'))!=canonical(json.loads(row['spec_json']))
                            or canonical(pending['args'].get('restore_receipt'))!=canonical(receipt.wire())):
                        raise OriginalIntakeError('original_restore_unknown_requires_reconciliation')
                    # Restore is a pinned GET/hash/parse into a local handle. Once the old
                    # execution is terminal, its lost/success/error job outcome is immaterial.
                    rebound=dict(pending,identity=identity)
                    changed=db.execute('UPDATE rkb_original_intakes SET restore_json=? '
                        'WHERE ingestion_id=? AND actor=? AND restore_json=? AND acquisition_json=? AND receipt_json=?',
                        (canonical(rebound).decode(),receipt.ingestion_id,actor,row['restore_json'],
                            row['acquisition_json'],row['receipt_json'])).rowcount
                    if changed!=1:raise OriginalIntakeError('original_restore_unknown_requires_reconciliation')
                    pending=rebound
                _RESTORE_LOG.info('original_restore state=terminal_rebound old_run_id=%s run_id=%s reason=verified_original_restore',prior_run,binding.run_id)
            args=pending['args'];operation=digest(canonical(dict(phase='original_acquire',args=args)))
            private=None
            if locator is None:
                ticket=await self._ticket(binding,operation,'GET',receipt.key,receipt.size,receipt.sha256,receipt.native_version)
                private={'ticket':ticket}
            restored=await self._phase(binding,'original_acquire',args,private)
            if (restored.get('spec')!=args['spec'] or restored.get('restored_from_receipt_sha256')!=receipt.receipt_sha256
                    or tuple(restored.get(k) for k in ('sha256','size','format','page_count','parser_sha256','acquisition_sha256'))!=(
                        receipt.sha256,receipt.size,receipt.format,receipt.page_count,receipt.parser_sha256,receipt.acquisition_sha256)):
                raise OriginalIntakeError('original_restore_receipt_changed')
            if recheck is None:await self._authorize(context)
            else:await recheck()
            with self.queue.connect() as db:db.execute('UPDATE rkb_original_intakes SET acquisition_json=?,restore_json=NULL WHERE ingestion_id=?',
                (canonical(restored).decode(),receipt.ingestion_id))
            return restored

    async def _archive_verified_original(self,context,ingestion_id):
        """Finish the normal archive for a retained original without rewriting its receipt."""
        actor,binding=await self._authorize(context)
        row=self._row(actor,ingestion_id)
        if row['receipt_json'] is None:
            raise OriginalIntakeError('original_verified_receipt_required')
        receipt=VerifiedOriginalReceipt.from_wire(json.loads(row['receipt_json']))
        if row['telegram_locator_json'] is not None:
            locator=TelegramOriginalLocator.from_wire(json.loads(row['telegram_locator_json']))
            if (locator.sha256,locator.size)!=(receipt.sha256,receipt.size):
                raise OriginalIntakeError('original_telegram_receipt_changed')
            return locator
        if receipt.key.startswith('telegram/'):
            raise OriginalIntakeError('original_telegram_locator_required')
        old=json.loads(row['acquisition_json'])
        restored=old
        if old.get('restored_from_receipt_sha256')!=receipt.receipt_sha256:
            restored=await self._restore_handle(context,actor,binding,receipt,old)
        try:native=await self._archive(binding,restored)
        except OriginalIntakeError as exc:
            if str(exc)!='original_retained_bytes_unavailable':raise
            restored=await self._restore_handle(context,actor,binding,receipt,restored)
            native=await self._archive(binding,restored)
        locator=TelegramOriginalLocator.from_wire(native['telegram_locator'])
        if (locator.sha256,locator.size)!=(receipt.sha256,receipt.size):
            raise OriginalIntakeError('original_telegram_receipt_changed')
        await self._authorize(context)
        with self.queue.connect() as db:
            applied=db.execute('UPDATE rkb_original_intakes SET telegram_locator_json=? '
                'WHERE ingestion_id=? AND receipt_json=? AND telegram_locator_json IS NULL',
                (canonical(locator.wire()).decode(),ingestion_id,row['receipt_json'])).rowcount
            if applied!=1:
                raise OriginalIntakeError('original_telegram_migration_conflict')
        return locator

    async def prepare_pdf_original(self,source_id,binding):
        """Restore only after a source-gated native PDF read identified a figure.

        No page data or private original inventory is returned to the read caller.
        """
        async def current():
            if not self.binding_current(binding):
                raise OriginalIntakeError('original_current_binding_required')
        await current()
        with self.queue.connect(write=False) as db:
            rows=db.execute('''SELECT * FROM rkb_original_intakes
                WHERE json_extract(spec_json,'$.source_id')=?
                AND receipt_json IS NOT NULL AND storage_sha256=?''',
                (source_id,self._storage)).fetchall()
        if len(rows)!=1:raise OriginalIntakeError('original_verified_receipt_required')
        row=rows[0]
        receipt=VerifiedOriginalReceipt.from_wire(json.loads(row['receipt_json']))
        if receipt.source_id!=source_id or row['acquisition_json'] is None:
            raise OriginalIntakeError('original_verified_receipt_required')
        await self._restore_handle(None,row['actor'],binding,receipt,
            json.loads(row['acquisition_json']),recheck=current)

    async def illustration_page(self,figure,binding):
        """Internal page renderer for the already authorized accepted-figure read.

        Whole-page pixels stay inside the crop callback. The stored importer
        selects the existing original; it never impersonates the requesting user.
        """
        async def recheck():
            if not self.binding_current(binding):
                raise OriginalIntakeError('original_current_binding_required')
        await recheck()
        with self.queue.connect(write=False) as db:
            row=db.execute('''SELECT * FROM rkb_original_intakes
                WHERE ingestion_id=? AND json_extract(spec_json,'$.source_id')=?
                AND receipt_json IS NOT NULL AND storage_sha256=?''',
                (figure['ingestion_id'],figure['source_id'],self._storage)).fetchone()
            issued=db.execute('SELECT receipt_json FROM rkb_original_image_issuance WHERE ingestion_id=? AND physical_page_index=?',
                (figure['ingestion_id'],figure['physical_page_index'])).fetchone()
        if row is None:raise OriginalIntakeError('original_verified_receipt_required')
        receipt=VerifiedOriginalReceipt.from_wire(json.loads(row['receipt_json']))
        record=json.loads(row['acquisition_json'])
        if issued is not None:
            prior=json.loads(issued['receipt_json'])
            if prior!=issued_image_receipt(receipt,prior):
                raise OriginalIntakeError('original_source_image_receipt_changed')
        _,_,data=await self._page_data(binding,record,figure['physical_page_index'],
            dict(block=0,offset=0,text=0),restore=lambda prior:self._restore_handle(
                None,row['actor'],binding,receipt,prior,recheck=recheck))
        await recheck()
        return data

    async def native_pages(self,context,ingestion_id):
        receipt=await self.verified(context,ingestion_id)
        if receipt is None or receipt.page_count>32:raise OriginalIntakeError('original_bounded_page_proof_required')
        pinned=tuple((ingestion_id,index) for index in range(receipt.page_count))
        self._pin_page_proofs(pinned)
        try:
            for index in range(receipt.page_count):
                if self.page_proof(ingestion_id,index) is None:
                    cursor=str(index);seen=set()
                    for _ in range(4096):
                        if cursor in seen:raise OriginalIntakeError('original_page_cursor_did_not_advance')
                        seen.add(cursor);batch=await self.pages(context,ingestion_id,cursor=cursor,batch_size=1)
                        cursor=batch.next_cursor
                        if self.page_proof(ingestion_id,index) is not None:break
                        if cursor is None or decode_page_cursor(cursor)[0]!=index:
                            raise OriginalIntakeError('original_page_continuation_required')
                    else:raise OriginalIntakeError('original_page_continuation_bound')
            await self._authorize(context)
            page_bytes=tuple(self.page_proof(ingestion_id,index) for index in range(receipt.page_count))
            if any(raw is None for raw in page_bytes):
                raise OriginalIntakeError('original_page_continuation_required')
            return NativePagesProof(receipt.receipt_sha256,page_bytes)
        finally:
            self._unpin_page_proofs(pinned)
