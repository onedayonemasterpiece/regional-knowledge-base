from starlette.applications import Starlette
from starlette.routing import Route
from starlette.testclient import TestClient
from regional_knowledge.bge_broker import register_routes
from regional_knowledge.bge_queue import BgeQueue
from regional_knowledge.bge_contract import SPACE,REVISION

def test_worker_routes_bound_credentials_contract_and_payload(tmp_path):
    queue=BgeQueue(tmp_path/'queue.sqlite');queue.enqueue('owner','one',['authorized query'])
    with queue.connect() as db:run=db.execute('select id from runs').fetchone()[0]
    token=(queue.path.parent/'bge-worker-credentials'/run).read_text()
    class Registrar:
        routes=[]
        def custom_route(self,path,methods):
            def register(handler):self.routes.append(Route(path,handler,methods=methods))
            return register
    registrar=Registrar();register_routes(registrar,queue)
    with TestClient(Starlette(routes=registrar.routes)) as client:
        url='/bge-worker/heartbeat';payload={'run_id':run,'space':SPACE,'ready':True,'model_revision':REVISION}
        assert client.post(url,json=payload).status_code==403
        assert client.post(url,json=payload,headers={'Authorization':'Bearer ordinary-user-token'}).status_code==403
        headers={'Authorization':'Bearer '+token}
        activation={'run_id':run,'space':SPACE}
        assert client.post('/bge-worker/activation',json=activation).status_code==403
        assert client.post('/bge-worker/activation',json=activation,headers=headers).json()=={'activate':True}
        assert client.post(url,json={**payload,'model_revision':'wrong'},headers=headers).status_code==400
        assert queue.status()['state']=='starting'
        assert client.post(url,json={**payload,'diagnostics':{'rss_kib':-1}},headers=headers).status_code==400
        assert client.post(url,json={**payload,'diagnostics':['invalid']},headers=headers).status_code==400
        assert client.post(url,content=b'x'*65537,headers=headers).status_code==413
        assert client.post(url,json=payload,headers=headers).status_code==200
        assert queue.status()['state']=='ready'
        claimed=client.post('/bge-worker/claim',json={'run_id':run,'space':SPACE},headers=headers)
        assert claimed.status_code==200 and claimed.json()['job']['texts']==['authorized query']
        assert client.post('/bge-worker/execute',json=payload,headers=headers).status_code==404



def test_activation_route_reports_why_successor_is_still_parked(tmp_path,caplog):
    import logging
    queue=BgeQueue(tmp_path/'parked.sqlite')
    current=queue.request_startup()['run_id'];ref='owner/rkb-bge-m3-cpu'
    current_token=queue.launch_claim(current,provider_ref=ref)
    queue.launch_record(current,ref,provider_version=7)
    queue.heartbeat(current,current_token,ready=True)
    successor=queue.reserve_successor()
    successor_token=queue.launch_claim(successor,provider_ref=ref)
    queue.launch_record(successor,ref,provider_version=8)
    class Registrar:
        routes=[]
        def custom_route(self,path,methods):
            def register(handler):self.routes.append(Route(path,handler,methods=methods))
            return register
    registrar=Registrar();register_routes(registrar,queue)
    caplog.set_level(logging.INFO,'regional_knowledge.bge_broker')
    with TestClient(Starlette(routes=registrar.routes)) as client:
        response=client.post('/bge-worker/activation',
            json={'run_id':successor,'space':SPACE},
            headers={'Authorization':'Bearer '+successor_token})
    assert response.status_code==200
    assert response.json()=={'activate':False,'reason':'predecessor_serving'}
    assert any('bge_broker_activation' in record.message and successor in record.message
        and 'reason=predecessor_serving' in record.message for record in caplog.records)
