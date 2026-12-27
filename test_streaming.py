from test_app import client, key, call
import app as m
import httpx
import json

def test_stream_usage_and_fallback(client):
 h=key(client);h['X-Tomato-Chaos']='fail-provider=openai'
 r=call(client,h,stream=True)
 assert r.status_code==200 and r.headers['x-tomato-provider']=='gemini'
 assert 'data: [DONE]' in r.text
 assert client.get('/v1/usage',headers=h).json()['tokens']==12

def test_stream_budget_and_guardrail(client):
 assert call(client,key(client,token_budget=1),stream=True).status_code==429
 assert call(client,key(client,blocked_topics=['hello']),stream=True).status_code==400

def test_budget_admission(client):
 assert call(client,key(client,token_budget=1)).status_code==429

def test_hindi_identifiers():
 text=m.redact('फ़ोन ९८७६५४३२१०, आधार १२३४ ५६७८ ९०१२, वर्ष २०२६')
 assert '[REDACTED_PHONE]' in text and '[REDACTED_AADHAAR]' in text and '२०२६' in text

def test_stream_fallback_before_first_event(client,monkeypatch):
 async def events(p,b):
  if p=='openai':raise httpx.ReadTimeout('test')
  yield {'choices':[{'delta':{'content':'first'}}]}
  yield {'choices':[{'delta':{'content':'second'}}]}
  yield {'choices':[],'usage':{'prompt_tokens':4,'completion_tokens':2,'total_tokens':6}}
 monkeypatch.setattr(m,'provider_events',events)
 h=key(client); r=call(client,h,stream=True)
 assert r.headers['x-tomato-provider']=='gemini'
 assert r.text.index('first')<r.text.index('second')
 assert client.get('/v1/usage',headers=h).json()['tokens']==6

def test_upstream_sse_adapter(monkeypatch,tmp_path):
 import asyncio
 real_client=httpx.AsyncClient
 monkeypatch.setattr(m,'DB',str(tmp_path/'stream.db'));m.init()
 monkeypatch.setenv('OPENAI_API_KEY','fake')
 def handler(req):
  body=json.loads(req.content);assert body['stream'] is True and body['stream_options']['include_usage'] is True
  return httpx.Response(200,content=b'data: {"choices":[{"delta":{"content":"a"}}]}\n\ndata: {"choices":[{"delta":{"content":"b"}}]}\n\ndata: [DONE]\n\n')
 monkeypatch.setattr(m.httpx,'AsyncClient',lambda **kw:real_client(transport=httpx.MockTransport(handler),**kw))
 async def run():
  out=[e async for e in m.provider_events('openai',{'messages':[{'role':'user','content':'hi'}]})]
  assert [e['choices'][0]['delta']['content'] for e in out]==['a','b']
 asyncio.run(run())
