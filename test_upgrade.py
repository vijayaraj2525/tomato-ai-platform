from test_app import client, key, call
import app as m

def test_public_metrics_privacy(client):
 h=key(client,name='private-team'); assert call(client,h).status_code==200
 r=client.get('/api/public/overview'); assert r.status_code==200
 assert r.json()['teams']==1 and 'private-team' not in r.text and h['Authorization'][7:] not in r.text
 assert len(r.json()['activity'])==12

def test_demo_limit(client,monkeypatch):
 monkeypatch.setenv('DAILY_DEMO_CALLS','1')
 assert client.post('/api/demo',json={'message':'hello'}).status_code==200
 assert client.post('/api/demo',json={'message':'hello'}).status_code==429

def test_team_management(client):
 h=key(client); admin={'Authorization':'Bearer test-admin'}; tid=client.get('/api/teams',headers=admin).json()[0]['id']
 assert client.patch('/api/teams/'+tid,json={'rpm':3}).status_code==401
 assert client.patch('/api/teams/'+tid,headers=admin,json={'rpm':3,'policy':'fastest'}).status_code==200
 assert client.get('/v1/usage',headers=h).json()['rpm']==3
 assert client.get('/v1/traces').status_code==401
 assert client.get('/v1/traces',headers=h).status_code==200

def test_daily_team_limit(client,monkeypatch):
 monkeypatch.setenv('DAILY_EVAL_TEAMS','1'); assert client.post('/api/eval/team',json={}).status_code==200
 assert client.post('/api/eval/team',json={}).status_code==429

def test_prompt_promotion(client,monkeypatch):
 h=key(client); a={'Authorization':'Bearer test-admin'}
 for txt in ['Old {status}','New {status}']: assert client.post('/api/prompts/demo',headers=a,json={'template':txt}).status_code==200
 assert client.post('/api/prompts/demo/2/promote',headers=a).status_code==200
 async def fake(p,b):
  assert b['messages'][0]['content']=='New damaged'
  return {'choices':[{'message':{'content':'ok'}}],'usage':{'total_tokens':2}}
 monkeypatch.setattr(m,'upstream',fake)
 assert call(client,h,prompt_name='demo',prompt_variables={'status':'damaged'}).status_code==200

def test_daily_provider_reservation(client):
 m.reserve_daily('test-bucket',1)
 import pytest
 from fastapi import HTTPException
 with pytest.raises(HTTPException) as e:m.reserve_daily('test-bucket',1)
 assert e.value.status_code==429
