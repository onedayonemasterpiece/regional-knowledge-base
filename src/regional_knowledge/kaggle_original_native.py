"""Fixed private original acquisition and direct archive transfer beside PG.

No original bytes, arbitrary paths, credentials or model choices cross control.
PDF metadata is produced by the pinned isolated parser, never caller labels.
"""
from __future__ import annotations

import asyncio
import base64
from dataclasses import dataclass
import importlib.metadata
import json
import logging
import os
from pathlib import Path
import secrets
import shutil
import sys
import time
from uuid import UUID,uuid5

from .kaggle_original_parser import MODEL_PAGE_BYTE_LIMIT
from .original_intake import (OriginalIntakeSpec,OriginalIntakeError,OriginalIntakeRejected,
    VerifiedOriginalReceipt,PHASES,canonical,digest,hash_value)
from .native_snapshot_transfer import NativeSnapshotTransfer,SnapshotTicket,_blocking

PRIVATE_ROOT=Path('/kaggle/temp')
_LOG=logging.getLogger(__name__)

# Already-issued PDF receipts use this exact historical script identity. It is
# receipt compatibility data, not another executable parser or a new code gate.
HISTORICAL_PDF_SCRIPT_SHA256='f614e3acbfc32f1bf3ca339a11a8edbf08cd3c3de3d72b0d5fcba2db8b09e159'

# -I intentionally ignores PYTHONPATH and the parent's dynamic sys.path. Stage0
# installs verified wheels into a private --target directory, so pass only the
# already version-checked PyMuPDF distribution root, never request paths. Keep
# the parser resource limits and dependency binding intact.
_ISOLATED_PARSER_BOOTSTRAP = '''
import importlib.metadata, importlib.util, json, pathlib, runpy, sys
try:
    site, version, script = sys.argv[1:4]
    root = pathlib.Path(site).resolve(strict=True)
    if not root.is_dir() or str(root) != site:
        raise RuntimeError('parser dependency root changed')
    sys.path.insert(0, site)
    distribution = importlib.metadata.distribution('PyMuPDF')
    spec = importlib.util.find_spec('pymupdf')
    if (distribution.version != version
        or pathlib.Path(distribution.locate_file('')).resolve(strict=True) != root
        or spec is None or spec.origin is None
        or pathlib.Path(spec.origin).resolve(strict=True).parent.parent != root):
        raise RuntimeError('parser dependency binding changed')
    sys.argv = [script, *sys.argv[4:]]
    runpy.run_path(script, run_name='__main__')
except Exception as error:
    print(json.dumps(dict(error='original_pdf_parser_unavailable', terminal=False,
        error_type=type(error).__name__)))
    raise SystemExit(1)
'''


@dataclass(frozen=True)
class OriginalIntakeConfig:
    allowed_origins:tuple[str,...]
    parser_packages:tuple[tuple[str,str],...]
    max_bytes:int=128*1024*1024
    seconds:int=120

    def __post_init__(self):
        from .native_snapshot_transfer import origin
        if (type(self.allowed_origins) is not tuple or not 1<=len(self.allowed_origins)<=4
                or any(origin(s)!=s for s in self.allowed_origins)
                or type(self.parser_packages) is not tuple or not self.parser_packages
                or not any(k.lower().replace('_','-')=='pymupdf' for k,_ in self.parser_packages)
                or len(dict(self.parser_packages))!=len(self.parser_packages)
                or any(type(k) is not str or type(v) is not str or not k or not v for k,v in self.parser_packages)
                or type(self.max_bytes) is not int or not 1<=self.max_bytes<=512*1024*1024
                or type(self.seconds) is not int or not 1<=self.seconds<=120):
            raise OriginalIntakeError('original_deployment_invalid')
    def wire(self):return dict(allowed_origins=list(self.allowed_origins),parser_packages=[list(p) for p in self.parser_packages],max_bytes=self.max_bytes,seconds=self.seconds)
    @classmethod
    def from_wire(cls,v):
        if type(v) is not dict or set(v)!={'allowed_origins','parser_packages','max_bytes','seconds'}:
            raise OriginalIntakeError('original_deployment_invalid')
        return cls(tuple(v['allowed_origins']),tuple(tuple(p) for p in v['parser_packages']),v['max_bytes'],v['seconds'])


async def read_page_image_piece(record,index,offset):
    """One bounded preview fragment over the existing private read channel."""
    if (type(index) is not int or index not in record['pages']
            or type(offset) is not int or not 0<=offset<record['pages'][index]['size']):
        raise OriginalIntakeError('original_page_image_offset_invalid')
    page=record['pages'][index]
    def read():
        with page['path'].open('rb') as stream:
            stream.seek(offset)
            return stream.read(65536)
    data=await _blocking(read)
    return dict(image_offset=offset,image_size=page['size'],image_sha256=page['sha256'],
        image_b64=base64.b64encode(data).decode())


class NativeOriginalIntake:
    def __init__(self,*,config,database,identity,workspace,current,downloader=None,parser=None,transfer=None,telegram_downloader=None,native_bundle=None):
        if type(config) is not OriginalIntakeConfig or not callable(current):raise TypeError('retained original owner required')
        root=Path(workspace)
        if not root.is_absolute() or not root.is_relative_to(PRIVATE_ROOT) or root.resolve(strict=True)!=root or root.stat().st_mode&0o077:
            raise OriginalIntakeError('original_private_workspace_required')
        actual={k:importlib.metadata.version(k) for k,_ in config.parser_packages}
        if actual!=dict(config.parser_packages):raise OriginalIntakeError('original_parser_dependency_mismatch')
        pdf_name=next(k for k in actual if k.lower().replace('_','-')=='pymupdf')
        self._pdf_dependency_root=str(Path(importlib.metadata.distribution(pdf_name).locate_file('')).resolve(strict=True))
        self._pdf_dependency_version=actual[pdf_name]
        # Preserve existing accepted PDF and DjVu receipt identities without
        # running a second copy of the PDF parser.
        legacy_code=HISTORICAL_PDF_SCRIPT_SHA256
        self.legacy_parser_sha256=digest(canonical(dict(packages=actual,code=legacy_code)))
        self.previous_parser_sha256=digest(canonical(dict(packages=actual,code='20532723f1fc88d895e639f5f82427b6e600e5ffea9a6bf8790d81a2f6c2ca0c',djvu_inspector_sha256=digest(Path(__file__).with_name('kaggle_djvu_inspect.py').read_bytes()),legacy_pdf_parser_sha256=legacy_code)))
        self.fragmented_parser_sha256=digest(canonical(dict(packages=actual,code='bc219e131e0e63892e361f76d19e96fddc3222d02eb011507b4e18c40180b363',djvu_inspector_sha256=digest(Path(__file__).with_name('kaggle_djvu_inspect.py').read_bytes()),legacy_pdf_parser_sha256=legacy_code)))
        self.parser_sha256=digest(canonical(dict(packages=actual,
            code=digest(Path(__file__).with_name('kaggle_original_parser.py').read_bytes()),
            djvu_inspector_sha256=digest(Path(__file__).with_name('kaggle_djvu_inspect.py').read_bytes()),
            legacy_pdf_parser_sha256=legacy_code)))
        self.config,self.database,self.identity,self.root,self.current=config,database,identity,root,current
        from .file_ingress import ChatFileDownloader
        self.downloader=downloader or ChatFileDownloader()
        from .telegram_original import NativeTelegramOriginalDownloader
        if telegram_downloader is not None and type(telegram_downloader) is not NativeTelegramOriginalDownloader:
            raise OriginalIntakeError('original_telegram_binding_required')
        self.telegram_downloader=telegram_downloader
        self.parser=parser or self._parse
        self.native_bundle=native_bundle
        self.transfer=transfer or NativeSnapshotTransfer(allowed_origins=frozenset(config.allowed_origins),max_bytes=max(config.max_bytes,MODEL_PAGE_BYTE_LIMIT),timeout_seconds=config.seconds)
        self.generation=None;self.closed=False;self._records={};self._requests={};self._results={};self._lock=asyncio.Lock()
        self._prebinding_retry=set();self.telegram_channel=None;self.snapshot_io=None

    def attached(self,generation):self.generation=generation
    def detached(self,generation):
        if self.generation==generation:self.generation=None

    async def bind_telegram_downloader(self,downloader,*,identity,generation):
        from .telegram_original import NativeTelegramOriginalDownloader
        async with self._lock:
            if (type(downloader) is not NativeTelegramOriginalDownloader or identity!=self.identity
                    or self.closed or generation!=self.generation or generation is None
                    or not self.current((identity[0],identity[2],generation))
                    or self.telegram_downloader is not None and self.telegram_downloader is not downloader):
                raise OriginalIntakeError('original_telegram_binding_changed')
            self.telegram_downloader=downloader

    def _parser_script(self,pin):
        # Historical receipts keep their original identity. Both accepted PDF
        # revisions retain twelve-segment fragments inside the same isolated parser.
        if pin not in (self.parser_sha256,self.legacy_parser_sha256,self.previous_parser_sha256,self.fragmented_parser_sha256):
            raise OriginalIntakeError('original_parser_pin_unavailable')
        return Path(__file__).with_name('kaggle_original_parser.py')

    async def _parse_selected(self,path,action,index=0,*,cursor=None,parser_sha256,page_metadata=None):
        self._parser_script(parser_sha256)
        # Injected test parser follows the same pin admission; the native
        # production child executes the immutable script matching the receipt.
        if (getattr(self.parser,'__self__',None) is self
                and getattr(self.parser,'__func__',None) is type(self)._parse):
            return await self._parse(path,action,index,cursor=cursor,parser_sha256=parser_sha256,page_metadata=page_metadata)
        # Inspect/first-page peers historically take positional args only;
        # preserve their exact call form when no continuation is requested.
        if cursor is None:return await self.parser(path,action,index)
        return await self.parser(path,action,index,cursor=cursor)

    async def _parse(self,path,action,index=0,*,cursor=None,parser_sha256=None,page_metadata=None):
        cursor=cursor or dict(block=0,offset=0,text=0)
        pin=self.parser_sha256 if parser_sha256 is None else parser_sha256
        script=self._parser_script(pin)
        child=await asyncio.create_subprocess_exec(sys.executable,'-I','-c',_ISOLATED_PARSER_BOOTSTRAP,
            self._pdf_dependency_root,self._pdf_dependency_version,str(script),
            action,str(path),str(index),*(str(cursor[k]) for k in ('block','offset','text')),
            'packed' if pin==self.parser_sha256 else 'legacy',canonical(page_metadata or {}).decode(),
            stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.DEVNULL,
            env={'PATH':'/usr/bin:/bin','LANG':'C','LC_ALL':'C'})
        try:
            async with asyncio.timeout(60):
                chunks=[];used=0
                while chunk:=await child.stdout.read(65536):
                    used+=len(chunk)
                    if used>12*1024*1024:raise OriginalIntakeError('original_parser_output_bound')
                    chunks.append(chunk)
                status=await child.wait()
            value=json.loads(b''.join(chunks))
            if status!=0:
                from .original_intake import TERMINAL_REJECTIONS
                if value.get('terminal') is True and value.get('error') in TERMINAL_REJECTIONS:
                    raise OriginalIntakeRejected(value['error'])
                if value.get('error')=='original_djvu_decoder_required' and value.get('terminal') is False:
                    raise OriginalIntakeError('original_djvu_decoder_required')
                error_type=value.get('error_type')
                if error_type not in {'ImportError','ModuleNotFoundError','PackageNotFoundError','RuntimeError','ValueError','FileNotFoundError'}:
                    error_type='unreported'
                _LOG.warning('original_parser state=unavailable action=%s error_type=%s returncode=%s',
                    action if action in ('inspect','page','text') else 'invalid',error_type,status)
                raise OriginalIntakeError('original_parser_unavailable')
            return value
        finally:
            if child.returncode is None:
                try:child.kill()
                except ProcessLookupError:pass
            waiting=asyncio.create_task(child.wait())
            while not waiting.done():
                try:await asyncio.shield(waiting)
                except asyncio.CancelledError:continue
            waiting.result()

    def _validate(self,frame):
        fields={'type','protocol_version','connection_generation','id','claim','kind','run_id','launch_nonce',
            'runtime_incarnation','database_generation','writer_generation','phase','operation_key','request_sha256',
            'arguments','compute_claim','dispatch_generation'}
        if (type(frame) is not dict or set(frame)-{'original_transfer'}!=fields or frame['type']!='DISPATCH'
                or frame['protocol_version']!=2 or frame['kind']!='recovery_phase' or frame['phase'] not in PHASES
                or tuple(frame[k] for k in ('run_id','launch_nonce','runtime_incarnation'))!=self.identity
                or (frame['database_generation'],frame['writer_generation'])!=(self.database.database_generation,self.database.writer_generation)
                or type(frame['connection_generation']) is not int or frame['connection_generation']<1
                or type(frame['dispatch_generation']) is not int or not 1<=frame['dispatch_generation']<=frame['connection_generation']
                or frame['connection_generation']!=self.generation or self.closed
                or not self.current((frame['run_id'],frame['runtime_incarnation'],frame['connection_generation']))
                or any(type(frame[k]) is not str or not 1<=len(frame[k])<=256 for k in ('id','claim','compute_claim','operation_key'))
                or len(canonical(frame))>128*1024):raise OriginalIntakeError('original_dispatch_binding')
        if frame['request_sha256']!=digest(canonical(dict(phase=frame['phase'],arguments=frame['arguments']))):
            raise OriginalIntakeError('original_request_hash')

    def _remember_request(self,key,request):
        if key in self._requests:
            if self._requests[key]!=request:raise OriginalIntakeError('original_operation_changed')
            if key in self._results:return self._results[key]
            if key not in self._prebinding_retry:raise OriginalIntakeError('original_operation_unknown_reconcile')
            self._prebinding_retry.remove(key)
        if len(self._requests)>=4096:raise OriginalIntakeError('original_retention_bound')
        self._requests[key]=request

    def _receipt(self,frame,value):
        key=frame['operation_key']
        result=dict(phase=frame['phase'],request_sha256=frame['request_sha256'],value=value)
        if value.get('error') and frame['phase'] in ('original_acquire','original_pages','original_verify'):
            value['retryable']=True
            self._prebinding_retry.add(key)
        elif (value.get('error')=='original_telegram_binding_required'
                or frame['phase']=='original_archive' and value.get('error')=='original_telegram_presence_unknown'):
            self._prebinding_retry.add(key)  # No native effect occurred.
            if frame['phase']=='original_archive':value['retryable']=True
        else:self._results[key]=result
        return result

    async def __call__(self,frame):
        self._validate(frame);key=frame['operation_key'];request=frame['request_sha256']
        # No await separates validation, exact replay and a page's short I/O
        # receipt. Only the actual file/record work waits on the original lock.
        if key in self._results:
            if self._requests[key]!=request:raise OriginalIntakeError('original_operation_changed')
            return self._results[key]
        if frame['phase']=='original_pages' and self.snapshot_io is not None:
            prior=self._remember_request(key,request)
            if prior is not None:return prior
            value=self._start_page(frame,key)
            return self._receipt(frame,value)
        # The existing WSS compute claim already serializes these phases.
        # They must not wait on an unrelated background page renderer.
        prior=self._remember_request(key,request)
        if prior is not None:return prior
        return self._receipt(frame,await self._execute_logged(frame))

    def _start_page(self,frame,key):
        record=self._record(frame['arguments'])
        page_lock=self._page_lock_for_record(record)
        async def render(operation):
            queued=time.monotonic()
            async with page_lock:
                _LOG.info('native_original_page stage=book_lock_acquired run_id=%s job_id=%s wait_ms=%.3f',
                    self.identity[0],frame['id'],(time.monotonic()-queued)*1000)
                value=await self._execute_logged(frame)
                if value.get('error'):value['retryable']=True
                return value
        from .kaggle_pg_snapshot_native import SnapshotError
        try:
            value=self.snapshot_io.start(key,(frame['run_id'],frame['runtime_incarnation'],
                frame['connection_generation']),render,phase=frame['phase'])
        except SnapshotError:
            _LOG.warning('native_original_phase state=unavailable run_id=%s phase=original_pages boundary=io_start',self.identity[0])
            value={'error':'original_intake_unavailable'}
        return value

    async def read_page(self,request,*,lease_current):
        binding=(self.identity[0],self.identity[2],request.connection_generation)
        if (self.closed or self.generation!=request.connection_generation or not self.current(binding)
                or not callable(lease_current) or lease_current() is not True):
            raise OriginalIntakeError('original_current_binding_required')
        selector=request.original
        args=dict(handle=selector.handle,original_sha256=selector.original_sha256,
            index=request.page_start,cursor=dict(selector.cursor))
        record=self._record(args)
        if (record['spec']['source_id'],record['spec']['ingestion_id'])!=(request.source_id,selector.ingestion_id):
            raise OriginalIntakeError('original_owned_ingestion_required')
        if selector.image_offset is not None:
            async with self._page_lock_for_record(record):
                value=await read_page_image_piece(record,request.page_start,selector.image_offset)
            if lease_current() is not True:raise OriginalIntakeError('original_current_binding_required')
            return value
        key=digest(canonical(dict(phase='original_pages',args=args)))
        if selector.attempt:key+=':retry:'+str(selector.attempt)
        if selector.io_handle is not None:
            operation=self.snapshot_io.operations.get(selector.io_handle)
            if (selector.io_handle!=digest(key.encode()) or operation is None or operation.phase!='original_pages'):
                raise OriginalIntakeError('original_page_handle_changed')
            value=self.snapshot_io.status(selector.io_handle,binding)
        else:
            value=self._start_page(dict(phase='original_pages',arguments=args,id=request.request_id,
                operation_key=key,request_sha256=digest(canonical(dict(phase='original_pages',arguments=args))),
                run_id=self.identity[0],runtime_incarnation=self.identity[2],connection_generation=self.generation),key)
            operation=self.snapshot_io.operations.get(value.get('handle'))
            if operation is not None and operation.task.done():value=self.snapshot_io.status(value['handle'],binding)
        if lease_current() is not True:raise OriginalIntakeError('original_current_binding_required')
        return value

    async def _execute_logged(self,frame):
        started=time.monotonic();operation_ref=digest(frame['operation_key'].encode())
        _LOG.info('native_original_phase state=start run_id=%s phase=%s operation_sha256=%s',self.identity[0],frame['phase'],operation_ref)
        try:
            async with asyncio.timeout(self.config.seconds):value=await self._execute(frame)
        except asyncio.CancelledError:raise
        except OriginalIntakeRejected as exc:value={'error':exc.code,'terminal':True}
        except OriginalIntakeError as exc:value={'error':str(exc)}
        except Exception as exc:
            value={'error':'original_intake_unavailable','error_class':type(exc).__name__}
            _LOG.warning('native_original_phase state=unavailable run_id=%s phase=%s operation_sha256=%s error_class=%s',
                self.identity[0],frame['phase'],operation_ref,type(exc).__name__)
        if len(canonical(dict(phase=frame['phase'],request_sha256=frame['request_sha256'],value=value)))>120*1024:
            raise OriginalIntakeError('original_result_bound')
        _LOG.info('native_original_phase state=%s run_id=%s phase=%s operation_sha256=%s elapsed_ms=%.3f',
            'unavailable' if 'error' in value else 'complete',self.identity[0],frame['phase'],operation_ref,(time.monotonic()-started)*1000)
        return value

    def _record(self,args):
        if type(args) is not dict or type(args.get('handle')) is not str:raise OriginalIntakeError('original_handle_required')
        record=self._records.get(args['handle'])
        if record is None or args.get('original_sha256')!=record['sha256']:raise OriginalIntakeError('original_retained_bytes_unavailable')
        return record

    @staticmethod
    def _page_lock_for_record(record):
        # One book owns one renderer lock. Different books can render in
        # parallel; repeat reads for one book cannot race its page cache/files.
        lock=record.get('page_lock')
        if lock is None:
            lock=asyncio.Lock()
            record['page_lock']=lock
        return lock

    async def _render_original_page(self,record,index):
        """Reuse the verified PDF/DjVu page decoder for intake and accepted PDF."""
        if record['format']=='djvu':
            from .kaggle_djvu_inspect import inspect_djvu,DjvuStructureError
            from .kaggle_djvu_pixels import render_verified_djvu_page,DjvuPixelsUnavailable
            try:
                if 'inventory' not in record:
                    record['inventory']=await _blocking(inspect_djvu,record['path'])
                inventory=record['inventory']
                if inventory.page_count!=record['page_count']:
                    raise DjvuPixelsUnavailable('djvu_page_identity_invalid')
                return await render_verified_djvu_page(bundle=self.native_bundle,
                    original_path=record['path'],original_bytes=record['size'],
                    inventory=inventory,index=index)
            except (DjvuStructureError,DjvuPixelsUnavailable) as error:
                _LOG.warning(
                    'original_page state=unavailable format=djvu run_id=%s ingestion_id=%s page_index=%s reason=%s',
                    self.identity[0],record['spec']['ingestion_id'],index,str(error))
                raise OriginalIntakeError('original_djvu_decoder_required') from None
        return await self._parse_selected(record['path'],'page',index,
            parser_sha256=record['parser_sha256'],page_metadata=dict(
                page_id=str(uuid5(UUID(record['spec']['source_id']),f'page:1:{index}')),
                original_sha256=record['sha256'],parser_sha256=record['parser_sha256'],mime_type='image/jpeg'))

    async def _execute(self,frame):
        phase,args,private=frame['phase'],frame['arguments'],frame.get('original_transfer')
        if phase=='original_acquire':
            restore=type(args) is dict and {'spec','restore_receipt','restore_nonce'}<=set(args)
            telegram=type(args) is dict and set(args)=={'spec','telegram_locator'}
            tg_restore=restore and 'telegram_locator' in args
            if (type(args) is not dict or set(args) not in ({'spec'},{'spec','telegram_locator'},
                    {'spec','restore_receipt','restore_nonce'},{'spec','restore_receipt','restore_nonce','telegram_locator'})
                    or (private is not None if telegram or tg_restore else
                        type(private) is not dict or set(private)!=({'ticket'} if restore else {'download_url'}))):
                raise OriginalIntakeError('original_acquire_contract')
            spec=OriginalIntakeSpec.from_wire(args['spec'])
            if spec.max_bytes>self.config.max_bytes or len(self._records)>=32:raise OriginalIntakeError('original_capacity_bound')
            locator=None
            if telegram:
                from .telegram_original import TelegramOriginalLocator
                locator=TelegramOriginalLocator.from_wire(args['telegram_locator'])
                if (spec.file_id,spec.expected_sha256,spec.expected_size)!=(locator.file_id,locator.sha256,locator.size):
                    raise OriginalIntakeError('original_telegram_spec_changed')
                if self.telegram_downloader is None:
                    raise OriginalIntakeError('original_telegram_binding_required')
            folder=self.root/secrets.token_hex(24);folder.mkdir(mode=0o700)
            acquired=False
            try:
                if shutil.disk_usage(folder).free<2*spec.max_bytes+32*MODEL_PAGE_BYTE_LIMIT+16*1024*1024:
                    raise OriginalIntakeError('original_private_disk_reservation_unavailable')
                prior=None
                if restore:
                    prior=VerifiedOriginalReceipt.from_wire(args['restore_receipt'])
                    if ((prior.source_id,prior.ingestion_id,prior.request_id,prior.revision)!=(
                            spec.source_id,spec.ingestion_id,spec.request_id,spec.revision)
                            or prior.parser_sha256 not in (self.parser_sha256,self.legacy_parser_sha256,self.previous_parser_sha256,self.fragmented_parser_sha256)
                            or (prior.parser_sha256==self.legacy_parser_sha256 and prior.format!='pdf')
                            or prior.size>spec.max_bytes
                            or type(args['restore_nonce']) is not str or len(args['restore_nonce'])!=48):
                        raise OriginalIntakeError('original_restore_receipt_mismatch')
                    if tg_restore:
                        from .telegram_original import TelegramOriginalLocator
                        locator=TelegramOriginalLocator.from_wire(args['telegram_locator'])
                        if ((locator.sha256,locator.size)!=(prior.sha256,prior.size)
                                or prior.key.startswith('telegram/') and prior.key!=
                                'telegram/'+digest(canonical(locator.wire()))):
                            raise OriginalIntakeError('original_restore_receipt_mismatch')
                        if self.telegram_downloader is None:
                            raise OriginalIntakeError('original_telegram_binding_required')
                        downloaded=await self.telegram_downloader.download(locator,folder,
                            max_bytes=spec.max_bytes,current=lambda: not self.closed
                            and self.generation==frame['connection_generation']
                            and self.current((frame['run_id'],frame['runtime_incarnation'],frame['connection_generation'])))
                    else:
                        ticket=SnapshotTicket.from_wire(private['ticket'])
                        if ((ticket.key,ticket.size,ticket.sha256)!=(prior.key,prior.size,prior.sha256)
                                or {k.lower():v for k,v in ticket.headers}.get('if-match')!=prior.native_version):
                            raise OriginalIntakeError('original_restore_receipt_mismatch')
                        restored=await self.transfer.download(ticket,folder/'restored.source',operation_key=frame['operation_key'])
                        from .file_ingress import sha256_file,DownloadedFile
                        actual_hash,actual_size=await _blocking(sha256_file,restored)
                        if (actual_hash,actual_size)!=(prior.sha256,prior.size):raise OriginalIntakeError('original_restore_bytes_mismatch')
                        downloaded=DownloadedFile(restored,actual_hash,actual_size)
                elif telegram:
                    downloaded=await self.telegram_downloader.download(locator,folder,max_bytes=spec.max_bytes,
                        current=lambda:not self.closed and self.generation==frame['connection_generation']
                            and self.current((frame['run_id'],frame['runtime_incarnation'],frame['connection_generation'])))
                    locator=downloaded.telegram_locator
                else:downloaded=await self.downloader.download(private['download_url'],folder,max_bytes=spec.max_bytes)
                with downloaded.path.open('rb') as stream:header=stream.read(16)
                if header.startswith(b'%PDF-'):
                    detected_format='pdf'
                elif header.startswith(b'AT&TFORM') and header[12:16] in (b'DJVM',b'DJVU'):
                    detected_format='djvu'
                else:
                    raise OriginalIntakeRejected('original_format_unsupported')
                if ((spec.expected_sha256 is not None and spec.expected_sha256!=downloaded.sha256)
                        or (spec.expected_size is not None and spec.expected_size!=downloaded.size_bytes)):
                    raise OriginalIntakeRejected('original_expected_bytes_mismatch')
                selected_pin=prior.parser_sha256 if prior is not None else self.parser_sha256
                info=await self._parse_selected(downloaded.path,'inspect',parser_sha256=selected_pin)
                if (info.get('format')!=detected_format or type(info.get('page_count')) is not int
                        or not 1<=info['page_count']<=2500):
                    raise OriginalIntakeError('original_parser_invalid')
                if info['page_count']>spec.max_pages:raise OriginalIntakeRejected('original_page_count_limit')
                if prior is not None and (info['format'],info['page_count'])!=(prior.format,prior.page_count):
                    raise OriginalIntakeError('original_restore_parser_mismatch')
                handle=secrets.token_hex(24)
                value=dict(handle=handle,spec=spec.wire(),sha256=downloaded.sha256,size=downloaded.size_bytes,
                    format=detected_format,page_count=info['page_count'],parser_sha256=selected_pin)
                value['acquisition_sha256']=digest(canonical(value))
                if prior is not None:
                    value['acquisition_sha256']=prior.acquisition_sha256
                    value['restored_from_receipt_sha256']=prior.receipt_sha256
                    value['native_restore_sha256']=digest(canonical(dict(original=prior.receipt_sha256,
                        sha256=downloaded.sha256,size=downloaded.size_bytes,parser_sha256=selected_pin)))
                self._records[handle]=dict(value,path=downloaded.path,pages={},page_lock=asyncio.Lock(),
                    verified=prior.wire() if prior is not None else None,
                    telegram_locator=locator.wire() if locator is not None else None)
                acquired=True
                return value
            finally:
                if not acquired:await _blocking(shutil.rmtree,folder)
        if phase=='original_caption':
            if (type(args) is not dict or set(args) not in (
                    {'telegram_locator','ingestion_id'},
                    {'telegram_locator','ingestion_id','caption'})
                    or private is not None):
                raise OriginalIntakeError('original_caption_contract')
            from .telegram_original import TelegramOriginalLocator
            from .original_intake import uuid_value
            uuid_value(args['ingestion_id'])
            caption=args.get('caption')
            if caption is not None and (type(caption) is not str
                    or len(caption.encode('utf-16-le'))>2048
                    or not caption.endswith('\nRKB-original '+args['ingestion_id'])):
                raise OriginalIntakeError('original_caption_contract')
            if self.telegram_downloader is None:
                raise OriginalIntakeError('original_telegram_binding_required')
            locator=TelegramOriginalLocator.from_wire(args['telegram_locator'])
            return await self.telegram_downloader.caption(locator,caption=caption,
                current=lambda:not self.closed and self.generation==frame['connection_generation']
                    and self.current((frame['run_id'],frame['runtime_incarnation'],frame['connection_generation']))
            )
        record=self._record(args)
        if phase in ('original_archive','original_verify') and private is None and set(args)=={'handle','original_sha256'}:
            if self.telegram_downloader is None:
                raise OriginalIntakeError('original_telegram_binding_required')
            from .telegram_original import TelegramOriginalLocator
            old=record.get('telegram_locator')
            options=dict(
                sha256=record['sha256'],size=record['size'],
                ingestion_id=record['spec']['ingestion_id'],
                current=lambda:not self.closed and self.generation==frame['connection_generation']
                    and self.current((frame['run_id'],frame['runtime_incarnation'],frame['connection_generation'])))
            if phase=='original_verify':
                locator=await self.telegram_downloader.find_archive(**options)
                if locator is None:raise OriginalIntakeError('original_telegram_send_unknown')
            else:
                locator=await self.telegram_downloader.archive(record['path'],**options,
                    file_name=record['spec'].get('file_name') or 'original.'+record['format'],
                    mime_type='application/pdf' if record['format']=='pdf' else 'image/vnd.djvu',
                    previous=TelegramOriginalLocator.from_wire(old) if old is not None else None)
            value=dict(key='telegram/'+digest(canonical(locator.wire())),
                native_version='message:'+str(locator.message_id),telegram_locator=locator.wire(),
                acquisition_sha256=record['acquisition_sha256'],
                size=record['size'],sha256=record['sha256'])
            value['native_verification_sha256']=digest(canonical(value))
            record['verified']=value
            return value
        if phase in ('original_archive','original_verify'):
            if (set(args) not in ({'handle','original_sha256'},{'handle','original_sha256','page_index'})
                    or type(private) is not dict or set(private)!={'ticket'}):
                raise OriginalIntakeError('original_archive_contract')
            artifact=record
            if 'page_index' in args:
                if type(args['page_index']) is not int or args['page_index'] not in record['pages']:
                    raise OriginalIntakeError('original_render_not_retained')
                artifact=record['pages'][args['page_index']]
            ticket=SnapshotTicket.from_wire(private['ticket'])
            if (ticket.sha256,ticket.size)!=(artifact['sha256'],artifact['size']):raise OriginalIntakeError('original_archive_bytes_changed')
            if phase=='original_archive':
                version=await self.transfer.upload(ticket,artifact['path'],operation_key=frame['operation_key'])
                return dict(key=ticket.key,native_version=version,size=ticket.size,sha256=ticket.sha256)
            path=record['path'].parent/('verify-'+secrets.token_hex(12))
            try:await self.transfer.download(ticket,path,operation_key=frame['operation_key'])
            finally:path.unlink(missing_ok=True)
            value=dict(key=ticket.key,native_version={k.lower():v for k,v in ticket.headers}['if-match'],size=ticket.size,sha256=ticket.sha256,
                acquisition_sha256=record['acquisition_sha256'],parser_sha256=record['parser_sha256'])
            value['native_verification_sha256']=digest(canonical(value));artifact['verified']=value
            return value
        if phase=='original_pages':
            if set(args)=={'handle','original_sha256','index','cursor','image_offset'}:
                return await read_page_image_piece(record,args['index'],args['image_offset'])
            if (set(args) not in ({'handle','original_sha256','index'},{'handle','original_sha256','index','cursor'})
                    or type(args['index']) is not int or not 0<=args['index']<record['page_count']):
                raise OriginalIntakeError('original_page_contract')
            cursor=args.get('cursor') or dict(block=0,offset=0,text=0)
            if (type(cursor) is not dict or set(cursor)!={'block','offset','text'}
                    or any(type(v) is not int or not 0<=v<2**31 for v in cursor.values())):
                raise OriginalIntakeError('original_page_cursor_invalid')
            if record['verified'] is None:raise OriginalIntakeError('original_archive_verification_required')
            if record['format']=='djvu' and cursor!=dict(block=0,offset=0,text=0):
                raise OriginalIntakeError('original_page_cursor_invalid')
            index=args['index']
            started=time.monotonic()
            if index not in record['pages']:
                result=await self._render_original_page(record,index)
                _LOG.info('native_original_page stage=parse_render_complete run_id=%s job_id=%s page_index=%s format=%s elapsed_ms=%.3f',
                    self.identity[0],frame['id'],index,record['format'],(time.monotonic()-started)*1000)
                image=base64.b64decode(result.pop('image_b64'),validate=True)
                if not 1<=len(image)<=MODEL_PAGE_BYTE_LIMIT:
                    raise OriginalIntakeError('original_page_render_invalid')
                page_path=record['path'].parent/f'page-{index}.jpg'
                with page_path.open('xb') as stream:stream.write(image)
                result.update(page_id=str(uuid5(UUID(record['spec']['source_id']),f'page:1:{index}')),
                    original_sha256=record['sha256'],parser_sha256=record['parser_sha256'],image_size=len(image),
                    mime_type='image/jpeg')
                result['page_receipt_sha256']=digest(canonical(result))
                record['pages'][index]=dict(result=result,path=page_path,sha256=digest(image),size=len(image),verified=None,
                    chunks={canonical(dict(block=0,offset=0,text=0)).decode():result})
                if record['format']=='djvu':
                    _LOG.info('original_page state=rendered format=djvu run_id=%s ingestion_id=%s page_index=%s image_bytes=%s',
                        self.identity[0],record['spec']['ingestion_id'],index,len(image))
            artifact=record['pages'][index];key=canonical(cursor).decode()
            if key not in artifact['chunks']:
                result=await self._parse_selected(record['path'],'text',index,cursor=cursor,
                    parser_sha256=record['parser_sha256'],page_metadata={name:artifact['result'][name] for name in
                        ('page_id','original_sha256','parser_sha256','image_size','image_sha256','mime_type','preview_render')})
                for name in ('page_id','original_sha256','parser_sha256','image_size','image_sha256','mime_type','preview_render'):
                    result[name]=artifact['result'][name]
                result['native_text_info']['preview_render']=artifact['result']['preview_render']
                result['page_receipt_sha256']=digest(canonical(result));artifact['chunks'][key]=result
            return artifact['chunks'][key]
        raise OriginalIntakeError('original_phase_unsupported')

    async def accepted_illustration_page(self, figure):
        """Already verified original/page renderer; no new archive or byte proxy."""
        from .source_unit_pdf import SourceUnitPdfError
        if (self.closed or self.generation is None or
                not self.current((self.identity[0],self.identity[2],self.generation))):
            raise SourceUnitPdfError('pdf_illustration_original_unavailable')
        async with self._lock:
            if (self.closed or self.generation is None
                    or not self.current((self.identity[0],self.identity[2],self.generation))):
                raise SourceUnitPdfError('pdf_illustration_original_unavailable')
            matches=[record for record in self._records.values()
                if record['spec']['source_id']==figure['source_id']
                and record['spec']['ingestion_id']==figure['ingestion_id']
                and record['sha256']==figure['original_sha256']
                and record.get('verified') is not None]
            if not matches:raise SourceUnitPdfError('pdf_original_restore_required')
            if len(matches)!=1:
                raise SourceUnitPdfError('pdf_illustration_original_unavailable')
            record=matches[0]
            index=figure['physical_page_index']
            if not 0<=index<record['page_count']:
                raise SourceUnitPdfError('pdf_illustration_original_unavailable')
            page_lock=self._page_lock_for_record(record)
            await page_lock.acquire()
        try:
            if index in record['pages']:
                return await _blocking(record['pages'][index]['path'].read_bytes)
            try:rendered=await self._render_original_page(record,index)
            except OriginalIntakeError:
                raise SourceUnitPdfError('pdf_illustration_original_unavailable') from None
            image=base64.b64decode(rendered['image_b64'],validate=True)
            if not 1<=len(image)<=MODEL_PAGE_BYTE_LIMIT:
                raise SourceUnitPdfError('pdf_illustration_original_unavailable')
            return image
        finally:
            page_lock.release()

    async def aclose(self):
        self.closed=True
        # SnapshotIo is shared with WorkerRecoveryPhases and is owned by
        # TargetRuntime. Closing it here would double-close the shared
        # recovery transport during the runtime's ordered shutdown.
        if self.telegram_channel is not None:await self.telegram_channel.aclose()
        async with self._lock:
            locks=[self._page_lock_for_record(record) for record in self._records.values()]
            acquired=[]
            try:
                for lock in locks:
                    await lock.acquire()
                    acquired.append(lock)
                await _blocking(shutil.rmtree,self.root)
            finally:
                for lock in reversed(acquired):lock.release()
