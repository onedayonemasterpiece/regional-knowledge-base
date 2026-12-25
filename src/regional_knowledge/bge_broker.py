"""Narrow run-authenticated worker routes. Never exposes search/corpus credentials."""
import asyncio
import json
import logging
import re
import time
from starlette.responses import JSONResponse
from .bge_contract import SPACE,REVISION
from .bge_queue import StaleClaim, StaleAttachment, RevokedRun

_LOG=logging.getLogger(__name__)


def register_routes(mcp,queue):
    for action in ('heartbeat','claim','complete','activation'):
        def endpoint(action):
            async def handler(request):
                started=time.monotonic();run_id=None
                try:
                    if int(request.headers.get('content-length','0'))>65536:
                        return JSONResponse({'error':'request_size'},status_code=413)
                    authorization=request.headers.get('authorization','')
                    if not authorization.startswith('Bearer '):raise PermissionError('worker credential required')
                    raw=bytearray()
                    async for chunk in request.stream():
                        raw.extend(chunk)
                        if len(raw)>65536:return JSONResponse({'error':'request_size'},status_code=413)
                    payload=json.loads(raw)
                    token=authorization[7:];run_id=payload['run_id']
                    if payload.get('space')!=SPACE:raise ValueError('BGE space mismatch')
                    if action=='activation':
                        _LOG.info('bge_broker_activation_start run_id=%s',run_id)
                        result=await asyncio.to_thread(queue.activation_status,run_id,token)
                        _LOG.info('bge_broker_activation run_id=%s activate=%s reason=%s elapsed_ms=%.3f',
                            run_id,result['activate'],result.get('reason','current_writer') if not result['activate'] else 'granted',
                            (time.monotonic()-started)*1000)
                    elif action=='heartbeat':
                        if payload.get('ready') is True and payload.get('model_revision')!=REVISION:raise ValueError('BGE revision mismatch')
                        result=await asyncio.to_thread(queue.heartbeat,run_id,token,ready=payload.get('ready') is True,diagnostics=payload.get('diagnostics'))
                    elif action=='claim':
                        result={'job':await asyncio.to_thread(queue.claim,run_id,token)}
                    else:
                        result={'status':await asyncio.to_thread(queue.complete,run_id,token,payload['job_id'],payload['claim'],payload['space'],payload['vectors'],payload.get('timings',{}))}
                    return JSONResponse(result,headers={'Cache-Control':'no-store'})
                except StaleClaim as error:
                    if action=='activation':
                        _LOG.warning('bge_broker_activation_rejected run_id=%s error_type=%s elapsed_ms=%.3f',
                            run_id,type(error).__name__,(time.monotonic()-started)*1000)
                    return JSONResponse({'error':'stale_claim'},status_code=409)
                except StaleAttachment as error:
                    if action=='activation':
                        _LOG.warning('bge_broker_activation_rejected run_id=%s error_type=%s elapsed_ms=%.3f',
                            run_id,type(error).__name__,(time.monotonic()-started)*1000)
                    return JSONResponse({'error':'stale_attachment'},status_code=409)
                except RevokedRun as error:
                    if action=='activation':
                        _LOG.warning('bge_broker_activation_rejected run_id=%s error_type=%s elapsed_ms=%.3f',
                            run_id,type(error).__name__,(time.monotonic()-started)*1000)
                    return JSONResponse({'error':'revoked_run'},status_code=403)
                except PermissionError as error:
                    if action=='activation':
                        _LOG.warning('bge_broker_activation_rejected run_id=%s error_type=%s elapsed_ms=%.3f',
                            run_id,type(error).__name__,(time.monotonic()-started)*1000)
                    return JSONResponse({'error':'invalid_or_stale_worker'},status_code=403)
                except (ValueError,KeyError,TypeError) as error:
                    if action=='activation':
                        _LOG.warning('bge_broker_activation_rejected run_id=%s error_type=%s elapsed_ms=%.3f',
                            run_id,type(error).__name__,(time.monotonic()-started)*1000)
                    return JSONResponse({'error':'invalid_worker_payload'},status_code=400)
                except Exception as error:
                    if action!='activation':raise
                    sqlite_errorcode=getattr(error,'sqlite_errorcode',None)
                    sqlite_errorname=getattr(error,'sqlite_errorname',None)
                    if type(sqlite_errorcode) is not int:sqlite_errorcode=None
                    if (type(sqlite_errorname) is not str
                            or re.fullmatch(r'SQLITE_[A-Z0-9_]{1,48}',sqlite_errorname) is None):
                        sqlite_errorname=None
                    _LOG.warning('bge_broker_activation_failed run_id=%s error_type=%s '
                        'sqlite_errorcode=%s sqlite_errorname=%s elapsed_ms=%.3f',
                        run_id,type(error).__name__,sqlite_errorcode,sqlite_errorname,
                        (time.monotonic()-started)*1000)
                    return JSONResponse({'error':'activation_unavailable'},status_code=503)
            return handler
        mcp.custom_route('/bge-worker/'+action,methods=['POST'])(endpoint(action))
