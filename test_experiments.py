import concurrent.futures
import json
import time
import datetime
import httpx
import pytest
from fastapi import HTTPException
from test_app import client, key, call
import app as m

ADMIN={'Authorization':'Bearer test-admin'}

def team_id(c):
    return c.get('/api/teams',headers=ADMIN).json()[-1]['id']

def wait_report(c,tid,field):
    for _ in range(100):
        data=c.get('/api/experiments/'+tid+'/report',headers=ADMIN).json()
        if data[field]:return data
        time.sleep(.02)
    pytest.fail('Experiment report was not written')

def test_atomic_reservation_under_contention(client):
    body={'messages':[{'role':'user','content':'hello'}],'max_tokens':32}
    tokens,amount=m.estimate('openai',body)
    h=key(client,budget_inr=amount/m.MICRO,token_budget=tokens)
    tid=team_id(client);t={'id':tid}
    def try_hold(i):
        try:return m.hold(t,'openai',body)
        except HTTPException as e:
            assert e.status_code==429
            return None
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results=list(pool.map(try_hold,range(8)))
    ids=[r for r in results if r]
    assert len(ids)==1
    assert client.get('/v1/usage',headers=h).json()['reserved_inr']==amount/m.MICRO
    assert client.patch('/api/teams/'+tid,headers=ADMIN,json={'budget_inr':0}).status_code==409
    m.settle_hold(ids[0],{'prompt_tokens':10,'completion_tokens':2,'total_tokens':12})
    m.settle_hold(ids[0],{'prompt_tokens':10,'completion_tokens':2,'total_tokens':12})
    usage=client.get('/v1/usage',headers=h).json()
    assert usage['reserved_tokens']==0 and usage['tokens']==12
    assert usage['spent']==m.micros(m.token_cost('openai',10,2))/m.MICRO

def test_global_cap_and_release(client,monkeypatch):
    body={'messages':[{'role':'user','content':'hello'}],'max_tokens':32};_,amount=m.estimate('openai',body)
    monkeypatch.setenv('DAILY_SPEND_INR',str(amount/m.MICRO)); monkeypatch.setenv('LIFETIME_SPEND_INR','100')
    key(client);a=team_id(client);key(client);b=team_id(client)
    rid=m.hold({'id':a},'openai',body)
    with pytest.raises(HTTPException) as exc:m.hold({'id':b},'openai',body)
    assert exc.value.status_code==429
    m.settle_hold(rid,release=True); rid=m.hold({'id':b},'openai',body)
    m.settle_hold(rid);assert m.pending_budget(b)['uncertain_tokens']>0
    assert m.pending_budget(b)['reserved_tokens']==0

def test_lifetime_cap(client,monkeypatch):
    body={'messages':[{'role':'user','content':'hello'}],'max_tokens':32};_,amount=m.estimate('openai',body)
    monkeypatch.setenv('LIFETIME_SPEND_INR',str(amount/m.MICRO));key(client);a=team_id(client)
    m.settle_hold(m.hold({'id':a},'openai',body))
    with pytest.raises(HTTPException) as exc:m.hold({'id':a},'openai',body)
    assert exc.value.status_code==429

def test_actual_overrun_not_hidden(client):
    h=key(client);tid=team_id(client);b={'messages':[{'role':'user','content':'hi'}],'max_tokens':1}
    rid=m.hold({'id':tid},'openai',b)
    m.settle_hold(rid,{'prompt_tokens':1000,'completion_tokens':5,'total_tokens':1005})
    u=client.get('/v1/usage',headers=h).json();assert u['budget_overruns']==1 and u['tokens']==1005

def test_ab_assignment_and_explicit_model(client):
    h=key(client);tid=team_id(client)
    assert client.put('/api/experiments/'+tid,json={'ab_percent':100}).status_code==401
    assert client.put('/api/experiments/'+tid,headers=ADMIN,json={'ab_percent':101}).status_code==400
    assert client.put('/api/experiments/'+tid,headers=ADMIN,json={'ab_percent':100,'ab_provider':'gemini'}).status_code==200
    assert call(client,h).json()['tomato_provider']=='gemini'
    assert call(client,h,model='openai').json()['tomato_provider']=='openai'
    r=wait_report(client,tid,'ab');assert r['ab'][0]['assigned']=='gemini' and r['ab'][0]['actual']=='gemini'

def test_shadow_report_and_charge(client):
    h=key(client);tid=team_id(client)
    client.put('/api/experiments/'+tid,headers=ADMIN,json={'shadow_percent':100,'shadow_provider':'gemini'}).raise_for_status()
    r=call(client,h,model='openai');assert r.status_code==200 and r.json()['tomato_provider']=='openai'
    row=wait_report(client,tid,'shadow')['shadow'][0]
    assert row['status']=='ok' and row['candidate']=='gemini' and row['exact_match']==1
    assert client.get('/v1/usage',headers=h).json()['tokens']==24
    assert '9876543210' not in json.dumps(row)

def test_mcp_authenticated_tools(client):
    def rpc(method,params=None,headers=ADMIN):return client.post('/mcp',headers=headers,json={'jsonrpc':'2.0','id':1,'method':method,'params':params or {}})
    assert rpc('tools/list',headers={}).status_code==401
    assert rpc('initialize',{'protocolVersion':'2025-11-25'}).json()['result']['protocolVersion']=='2025-11-25'
    assert {x['name'] for x in rpc('tools/list').json()['result']['tools']}=={'top_spending_team','platform_metrics'}
    h=key(client,name='Example team');call(client,h)
    date=datetime.datetime.now(datetime.timezone.utc).date().isoformat()
    r=rpc('tools/call',{'name':'top_spending_team','arguments':{'date':date}}).json()
    data=json.loads(r['result']['content'][0]['text']);assert data['team']['name']=='Example team' and data['team']['spend_inr']>0
    assert rpc('tools/call',{'name':'top_spending_team','arguments':{'date':'bad'}}).json()['error']['code']==-32602
    assert rpc('tools/list',headers=dict(ADMIN,Origin='https://untrusted.example')).status_code==403
    assert client.get('/mcp',headers=ADMIN).status_code==405

def test_stream_missing_usage_conservative_charge(client,monkeypatch):
    async def events(p,b):yield {'choices':[{'delta':{'content':'ok'}}]}
    monkeypatch.setattr(m,'provider_events',events);h=key(client)
    assert call(client,h,stream=True).status_code==200
    u=client.get('/v1/usage',headers=h).json();assert u['tokens']==0 and u['uncertain_tokens']>0 and u['reserved_tokens']==0

def test_ab_split_control_and_candidate(client,monkeypatch):
    h=key(client);tid=team_id(client)
    client.put('/api/experiments/'+tid,headers=ADMIN,json={'ab_percent':50,'ab_provider':'gemini'}).raise_for_status()
    monkeypatch.setattr(m.secrets,'randbelow',lambda n:0)
    assert call(client,h).json()['tomato_provider']=='gemini'
    monkeypatch.setattr(m.secrets,'randbelow',lambda n:99)
    assert call(client,h).json()['tomato_provider']=='openai'

def test_shadow_never_on_tool_requests(client):
    h=key(client);tid=team_id(client)
    client.put('/api/experiments/'+tid,headers=ADMIN,json={'shadow_percent':100,'shadow_provider':'gemini'}).raise_for_status()
    r=call(client,h,model='openai',tools=[{'type':'function','function':{'name':'lookup_order','parameters':{'type':'object'}}}]);assert r.status_code==200
    time.sleep(.03)
    assert not client.get('/api/experiments/'+tid+'/report',headers=ADMIN).json()['shadow']
