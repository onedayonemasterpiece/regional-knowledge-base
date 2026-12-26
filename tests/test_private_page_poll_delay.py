"""Real dispatch polling with concurrent fictional transport and background work."""
import asyncio
from types import SimpleNamespace

import pytest

from regional_knowledge.kaggle_recovery_dispatch import RecoveryPhaseDispatch


@pytest.mark.asyncio
async def test_six_private_page_reads_return_completed_work_within_existing_deadline(monkeypatch):
    bridge=SimpleNamespace(timeout=.5)
    original_sleep=asyncio.sleep
    ready=asyncio.Event();calls=[0]*6;active=0;peak=0
    poll_waits=[]
    async def finish():
        await original_sleep(.08);ready.set()
    async def read(slot,args,handle):
        nonlocal active,peak
        calls[slot]+=1;active+=1;peak=max(peak,active)
        try:await original_sleep(.02)  # The existing asynchronous WSS round trip.
        finally:active-=1
        return {'status':'complete','value':{'page':slot}} if ready.is_set() else {'status':'pending','handle':handle}
    async def observed_sleep(seconds):
        poll_waits.append(seconds)
        await original_sleep(seconds)
    monkeypatch.setattr(asyncio, 'sleep', observed_sleep)
    completion=asyncio.create_task(finish())
    try:
        result=await asyncio.gather(*(RecoveryPhaseDispatch._resolve_io(
            bridge,None,'original_pages',{},str(i),{'status':'pending','handle':str(i)},
            page_read=lambda args,handle,i=i:read(i,args,handle)) for i in range(6)))
        assert result==[{'page':i} for i in range(6)]
        assert peak==6 and calls==[2]*6
        assert poll_waits and all(wait==0.1 for wait in poll_waits)
    finally:await completion


@pytest.mark.asyncio
async def test_private_pending_read_keeps_original_timeout_and_propagates_authority_failure():
    bridge=SimpleNamespace(timeout=.08);calls=0
    async def pending(args,handle):
        nonlocal calls
        calls+=1;await asyncio.sleep(.02)
        return {'status':'pending','handle':handle}
    with pytest.raises(TimeoutError):
        await RecoveryPhaseDispatch._resolve_io(bridge,None,'original_pages',{},'same',
            {'status':'pending','handle':'same'},page_read=pending)
    assert 1<=calls<=5
    async def denied(args,handle):raise PermissionError('fictional-current-authority-withdrawn')
    with pytest.raises(PermissionError,match='withdrawn'):
        await RecoveryPhaseDispatch._resolve_io(bridge,None,'original_pages',{},'same',
            {'status':'pending','handle':'same'},page_read=denied)


@pytest.mark.asyncio
async def test_snapshot_poll_retains_existing_two_second_pause(monkeypatch):
    waits=[];calls=0;real_sleep=asyncio.sleep
    async def observe_sleep(seconds):
        waits.append(seconds);await real_sleep(0)
    async def request(*args,**kwargs):
        nonlocal calls
        calls+=1
        return {'status':'pending'} if calls==1 else {'status':'complete','value':{'saved':True}}
    monkeypatch.setattr(asyncio,'sleep',observe_sleep)
    result=await RecoveryPhaseDispatch._resolve_io(SimpleNamespace(timeout=1,request=request,current=lambda binding:True,
        _completed_status=lambda binding,handle:None),
        None,'capture',{},'saved',{'status':'pending','handle':'same'})
    assert result=={'saved':True} and calls==2 and waits==[2]


@pytest.mark.asyncio
async def test_private_page_poll_backoff_doubles_and_caps(monkeypatch):
    bridge=SimpleNamespace(timeout=5)
    original_sleep=asyncio.sleep
    ready=asyncio.Event();waits=[]
    async def finish():
        await original_sleep(2.6);ready.set()
    async def page_read(args,handle):
        return {'status':'complete','value':{'page':'ready'}} if ready.is_set() else {'status':'pending','handle':handle}
    async def observed_sleep(seconds):
        waits.append(seconds)
        await original_sleep(seconds)
    monkeypatch.setattr(asyncio,'sleep',observed_sleep)
    completion=asyncio.create_task(finish())
    result=await RecoveryPhaseDispatch._resolve_io(bridge,None,'original_pages',{},'same',
        {'status':'pending','handle':'same'},page_read=page_read)
    await completion
    assert result=={'page':'ready'}
    assert waits[:5]==[0.1,0.2,0.4,0.8,1.0]
    assert all(0<wait<=1.0 for wait in waits)
