import pytest
from fastapi.testclient import TestClient
import app as m
@pytest.fixture
def client(tmp_path,monkeypatch):
 monkeypatch.setattr(m,'DB',str(tmp_path/'test.db'));monkeypatch.setattr(m,'HOOKS',True);monkeypatch.setenv('ADMIN_API_KEY','test-admin');monkeypatch.setenv('SEMANTIC_CACHE','false')
 async def fake(p,b):
  assert '9876543210' not in str(b)
  return {'id':'test','model':p,'choices':[{'index':0,'message':{'role':'assistant','content':'ok'},'finish_reason':'stop'}],'usage':{'prompt_tokens':10,'completion_tokens':2,'total_tokens':12}}
 monkeypatch.setattr(m,'upstream',fake)
 async def fake_events(p,b):
  assert '9876543210' not in str(b)
  yield {'choices':[{'delta':{'content':'ok'},'index':0}]}
  yield {'choices':[],'usage':{'prompt_tokens':10,'completion_tokens':2,'total_tokens':12}}
 monkeypatch.setattr(m,'provider_events',fake_events)
 with TestClient(m.app) as c:yield c

def key(c,**opts):return {'Authorization':'Bearer '+c.post('/api/eval/team',json=opts).json()['api_key']}
def call(c,h,**opts):return c.post('/v1/chat/completions',headers=h,json=dict({'model':'auto','messages':[{'role':'user','content':'hello 9876543210'}]},**opts))
def test_auth(client):assert call(client,{}).status_code==401
def test_fallback(client):
 h=key(client);h['X-Tomato-Chaos']='fail-provider=openai';r=call(client,h);assert r.status_code==200 and r.json()['tomato_provider']=='gemini'
def test_rate(client):
 h=key(client,rpm=1);assert call(client,h).status_code==200;assert call(client,h).status_code==429
def test_budget(client):assert call(client,key(client,budget_inr=0)).status_code==429
def test_topic(client):assert call(client,key(client,blocked_topics=['hello'])).status_code==400
def test_sse(client):assert 'data: [DONE]' in call(client,key(client),stream=True).text
def test_admin(client):assert client.get('/api/teams').status_code==401
