import asyncio, hashlib, json, os, re, secrets, sqlite3, time, uuid
from collections import defaultdict, deque
from datetime import datetime, timezone, timedelta
from decimal import Decimal, ROUND_CEILING
from fastapi.responses import Response
from pathlib import Path
from contextlib import asynccontextmanager
import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from jsonschema import validate, ValidationError
load_dotenv()
DB=os.getenv('DATABASE_PATH','tomato.db')
PROVIDERS={
 'openai':('https://api.openai.com/v1', 'OPENAI_API_KEY',os.getenv('OPENAI_MODEL','gpt-4o-mini'),float(os.getenv('OPENAI_INPUT_USD','0.15')),float(os.getenv('OPENAI_OUTPUT_USD','0.60'))),
 'gemini':('https://generativelanguage.googleapis.com/v1beta/openai','GEMINI_API_KEY',os.getenv('GEMINI_MODEL','gemini-3.5-flash-lite'),float(os.getenv('GEMINI_INPUT_USD','0.30')),float(os.getenv('GEMINI_OUTPUT_USD','2.50')))}
FX=float(os.getenv('USD_INR','90')); HOOKS=os.getenv('ENABLE_TEST_HOOKS','false').lower()=='true'
queue=asyncio.Queue(maxsize=10000); rates=defaultdict(deque); locks=defaultdict(asyncio.Lock); health=defaultdict(lambda:[0,0]); cache=defaultdict(list); jobs={}; datasets={}; dropped=0

def db(sql,args=(),fetch=False):
 with sqlite3.connect(DB,timeout=10) as c:
  c.row_factory=sqlite3.Row
  r=c.execute(sql,args)
  return [dict(x) for x in r.fetchall()] if fetch else r.lastrowid

def init():
 db('PRAGMA journal_mode=WAL',fetch=True)
 for s in ['CREATE TABLE IF NOT EXISTS teams(id TEXT PRIMARY KEY,name TEXT,keyhash TEXT UNIQUE,rpm INTEGER,budget REAL,token_budget INTEGER,policy TEXT,topics TEXT,spent REAL DEFAULT 0,tokens INTEGER DEFAULT 0)', 'CREATE TABLE IF NOT EXISTS traces(id TEXT PRIMARY KEY,team TEXT,ts REAL,provider TEXT,route TEXT,tokens INTEGER,cost REAL,latency REAL,cache_hit INTEGER,fallback INTEGER,error INTEGER)', 'CREATE TABLE IF NOT EXISTS prompts(name TEXT,version INTEGER,template TEXT,active INTEGER,PRIMARY KEY(name,version))']:
  db(s)
 init_experiments()

def reserve_daily(bucket, limit):
 # A transaction makes the attempt quota shared by all teams in this process/database.
 day=datetime.now(timezone.utc).date().isoformat()
 with sqlite3.connect(DB,timeout=10) as c:
  c.execute('CREATE TABLE IF NOT EXISTS daily_limits(day TEXT,bucket TEXT,count INTEGER,PRIMARY KEY(day,bucket))')
  c.execute('BEGIN IMMEDIATE')
  row=c.execute('SELECT count FROM daily_limits WHERE day=? AND bucket=?',(day,bucket)).fetchone()
  if row and row[0]>=limit:raise HTTPException(429,'Service daily limit reached')
  if limit<=0:raise HTTPException(429,'Service daily limit reached')
  c.execute('INSERT INTO daily_limits VALUES(?,?,1) ON CONFLICT(day,bucket) DO UPDATE SET count=count+1',(day,bucket))

def digest(k): return hashlib.sha256(k.encode()).hexdigest()
def bearer(r): return r.headers.get('authorization','').removeprefix('Bearer ') if hasattr(str,'removeprefix') else (r.headers.get('authorization','')[7:] if r.headers.get('authorization','').startswith('Bearer ') else '')
def admin(r):
 k=os.getenv('ADMIN_API_KEY','')
 if not k or not secrets.compare_digest(bearer(r),k): raise HTTPException(401,'Admin key required')
def team(r):
 rows=db('SELECT * FROM teams WHERE keyhash=?',(digest(bearer(r)),),True)
 if not rows: raise HTTPException(401,'Invalid API key')
 return rows[0]
def create(b):
 k='tomato_'+secrets.token_urlsafe(24); i=uuid.uuid4().hex
 rpm=int(b.get('rpm',60)); budget=float(b.get('budget_inr',100)); tb=int(b.get('token_budget',1000000)); policy=b.get('policy','cheapest'); topics=b.get('blocked_topics',[])
 if rpm<1 or not __import__("math").isfinite(budget) or budget<0 or tb<0 or policy not in ('cheapest','fastest','best quality') or not isinstance(topics,list) or any(not isinstance(t,str) for t in topics): raise HTTPException(400,'Invalid team settings')
 db('INSERT INTO teams(id,name,keyhash,rpm,budget,token_budget,policy,topics) VALUES(?,?,?,?,?,?,?,?)',(i,str(b.get('name','Evaluation team')),digest(k),rpm,budget,tb,policy,json.dumps(topics)))
 return {'team_id':i,'api_key':k}
PATTERNS=[(r'\b[A-Z]{5}[0-9]{4}[A-Z]\b','PAN'),(r'[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}','EMAIL'),(r'(?<!\d)\d{4}[ -]?\d{4}[ -]?\d{4}(?!\d)','AADHAAR'),(r'(?<!\d)(?:\+91[ -]?)?[6-9]\d{4}[ -]?\d{5}(?!\d)','PHONE')]
def redact(s):
 # Normalize Devanagari digits in candidate numeric identifiers.
 for p,n in PATTERNS:
  normalized=s.translate(str.maketrans('०१२३४५६७८९','0123456789'))
  for match in reversed(list(re.finditer(p,normalized,flags=re.I))):
   s=s[:match.start()]+'[REDACTED_'+n+']'+s[match.end():]
 return s
def scrub(x):
 if isinstance(x,str): return redact(x)
 if isinstance(x,list): return [scrub(v) for v in x]
 if isinstance(x,dict): return {k:scrub(v) for k,v in x.items()}
 return x
async def worker():
 while True:
  row=await queue.get()
  try: await asyncio.get_running_loop().run_in_executor(None,write_trace,row)
  except sqlite3.Error:
   global dropped
   dropped+=1
  finally: queue.task_done()
def write_trace(item):
 row,ab=item
 with sqlite3.connect(DB,timeout=10) as c:
  c.execute('INSERT INTO traces VALUES(?,?,?,?,?,?,?,?,?,?,?)',row)
  if ab:c.execute('INSERT INTO ab_results VALUES(?,?,?,?,?,?,?,?,?)',ab)
def trace(t,p,tokens,cost,start,hit,fb,err):
 global dropped
 ts=time.time();lat=(time.monotonic()-start)*1000;ident=uuid.uuid4().hex
 ab=(ident,t['id'],ts,t['ab_assigned'],p,int(err),tokens,cost,lat) if t.get('ab_assigned') else None
 try: queue.put_nowait(((ident,t['id'],ts,p,t['policy'],tokens,cost,lat,int(hit),int(fb),int(err)),ab))
 except asyncio.QueueFull: dropped+=1
@asynccontextmanager
async def lifespan(app):
 global queue
 queue=asyncio.Queue(maxsize=10000); init(); w=asyncio.create_task(worker())
 global shadow_queue
 shadow_queue=asyncio.Queue(maxsize=32); sw=asyncio.create_task(shadow_worker())
 try: yield
 finally:
  sw.cancel()
  await asyncio.gather(sw,return_exceptions=True)
  await queue.join(); w.cancel(); await asyncio.gather(w,return_exceptions=True)
app=FastAPI(title='Tomato AI Gateway',lifespan=lifespan)
@app.get('/')
def home(): return FileResponse(Path(__file__).with_name('index.html'))
@app.get('/health')
def status(): return {'status':'ok','providers':[p for p,v in PROVIDERS.items() if os.getenv(v[1])],'trace_queue':queue.qsize(),'dropped_traces':dropped}
@app.post('/api/eval/team')
async def evalteam(r:Request):
 if not HOOKS: raise HTTPException(404)
 reserve_daily('team_creation',int(os.getenv('DAILY_EVAL_TEAMS','100')))
 return create(await r.json())
@app.get('/api/eval/providers')
def evalproviders():
 if not HOOKS: raise HTTPException(404)
 return {'providers':list(PROVIDERS)}
@app.post('/api/teams')
async def newteam(r:Request): admin(r); return create(await r.json())
@app.get('/api/teams')
def teams(r:Request): admin(r); return db('SELECT id,name,rpm,budget,token_budget,policy,spent,tokens FROM teams',fetch=True)
@app.get('/api/traces')
def traces(r:Request): admin(r); return db('SELECT * FROM traces ORDER BY ts DESC LIMIT 100',fetch=True)
@app.get('/api/metrics')
def metrics(r:Request):
 admin(r); rows=db('SELECT * FROM traces',fetch=True); n=len(rows); l=sorted(x['latency'] for x in rows)
 return {'requests':n,'p50_ms':l[int((n-1)*.5)] if n else 0,'p95_ms':l[int((n-1)*.95)] if n else 0,'error_rate':sum(x['error'] for x in rows)/max(n,1),'cache_hit_rate':sum(x['cache_hit'] for x in rows)/max(n,1),'spend_inr':db('SELECT COALESCE(SUM(spent),0) AS n FROM teams',fetch=True)[0]['n'],'spend_by_team':db('SELECT id AS team,spent AS cost FROM teams',fetch=True)}
def order(t,model):
 p=list(PROVIDERS)
 if t['policy']=='best quality': p.reverse()
 if t['policy']=='fastest':
  history=db('SELECT provider,AVG(latency) AS avg_ms FROM traces WHERE error=0 AND cache_hit=0 AND fallback=0 GROUP BY provider',fetch=True); measured={x['provider']:x['avg_ms'] for x in history}; p.sort(key=lambda x:measured.get(x,float('inf')))
 if t['policy']=='cheapest':p.sort(key=lambda x:PROVIDERS[x][3]+PROVIDERS[x][4])
 if model in PROVIDERS: p=[model]+[x for x in p if x!=model]
 elif model in [v[2] for v in PROVIDERS.values()]: p.sort(key=lambda x:PROVIDERS[x][2]!=model)
 if t.get("ab_assigned") and model not in PROVIDERS and model not in [v[2] for v in PROVIDERS.values()]:
  p.sort(key=lambda x:x!=t["ab_assigned"])
 return p
async def upstream(p,b):
 reserve_daily('provider_calls',int(os.getenv('DAILY_PROVIDER_CALLS','300')))
 url,key,model,_,_=PROVIDERS[p]
 if not os.getenv(key): raise RuntimeError('Provider not configured')
 body={k:v for k,v in b.items() if k in ('messages','tools','tool_choice','temperature','max_tokens','response_format','top_p','stop')}; body.update(model=model,stream=False)
 body['max_tokens']=min(int(body.get('max_tokens') or 512),int(os.getenv('MAX_OUTPUT_TOKENS','1024')))
 async with httpx.AsyncClient(timeout=25) as c:
  r=await c.post(url+'/chat/completions',headers={'Authorization':'Bearer '+os.environ[key]},json=body); r.raise_for_status(); return r.json()
def cosine(a,b): return sum(x*y for x,y in zip(a,b))/max((sum(x*x for x in a)*sum(y*y for y in b))**.5,1e-12)
def preflight(t,b):
 tid=t['id']
 t=db('SELECT * FROM teams WHERE id=?',(tid,),True)[0]; now=time.monotonic(); q=rates[tid]
 while q and q[0]<now-60:q.popleft()
 if len(q)>=t['rpm']:raise HTTPException(429,'Rate limit exceeded')
 q.append(now)
 if t['spent']>=t['budget'] or t['tokens']>=t['token_budget']:raise HTTPException(429,'Budget exhausted')
 if not isinstance(b.get('messages'),list) or not b['messages']:raise HTTPException(400,'messages required')
 raw=json.dumps(b['messages'],ensure_ascii=False)
 if len(json.dumps(b,ensure_ascii=False))>int(os.getenv('MAX_REQUEST_CHARS','24000')):raise HTTPException(413,'Request too large')
 if any(not isinstance(msg,dict) or (msg.get('content') is not None and not isinstance(msg.get('content'),str)) for msg in b['messages']):raise HTTPException(400,'Text messages only')
 if 'max_tokens' in b and (type(b['max_tokens']) is not int or b['max_tokens']<1):raise HTTPException(400,'Invalid max_tokens')
 if any(re.search(r'(?<!\w)'+re.escape(x)+r'(?!\w)',raw,re.I) for x in json.loads(t['topics']) if x):raise HTTPException(400,'Blocked topic')
 return assign_experiment(t,b),scrub(b),now

async def complete(t,b,chaos=''):
 start=time.monotonic(); tid=t['id']; p='none'; cost=0; tokens=0; fb=False; hit=False
 async with locks[tid]:
  try:
   t,b,now=preflight(t,b)
   schema=b.get('response_format',{}).get('json_schema',{}).get('schema'); eligible=not b.get('tools') and not schema and not chaos and len(b['messages'])==1 and b['messages'][0].get('role')=='user' and not b.get('stream') and not t.get('ab_assigned') and not t.get('experiment_enabled')
   text=b['messages'][0].get('content',''); eligible=eligible and isinstance(text,str) and '[REDACTED_' not in text
   sig=json.dumps([t['policy'],{k:v for k,v in b.items() if k!='messages'}],sort_keys=True); vec=None
   if eligible:
    for stamp,s,original,v,result in cache[tid]:
     if now-stamp<float(os.getenv('CACHE_TTL','300')) and s==sig and original==text:
      hit=True; return dict(result,usage={'prompt_tokens':0,'completion_tokens':0,'total_tokens':0},tomato_cache_hit=True)
    if os.getenv('SEMANTIC_CACHE','true')=='true':vec=await budget_embedding(t,text)
    if vec:
     for stamp,s,original,v,result in cache[tid]:
      # Conservative lexical gate avoids matching different amounts/order identifiers.
      if now-stamp<float(os.getenv('CACHE_TTL','300')) and s==sig and v and re.findall(r'\d+',original)==re.findall(r'\d+',text) and set(original.lower().split())==set(text.lower().split()) and cosine(vec,v)>=float(os.getenv('CACHE_THRESHOLD','0.98')):
       hit=True; return dict(result,usage={'prompt_tokens':0,'completion_tokens':0,'total_tokens':0},tomato_cache_hit=True)
   candidates=order(t,b.get('model','auto')); result=None
   for i,p in enumerate(candidates):
    fb=i>0
    if chaos=='fail-provider='+p or health[p][1]>time.monotonic():continue
    for attempt in range(2):
     try:
      result=await charged_completion(t,p,b); health[p]=[0,0]; break
     except (httpx.HTTPError,RuntimeError,ValueError):
      health[p][0]+=1
      if health[p][0]>=3:health[p][1]=time.monotonic()+30
      if attempt==0:await asyncio.sleep(.15)
    if result is not None:break
   if result is None:raise HTTPException(503,'All providers unavailable')
   def account(res):
    u=res.get('usage',{}); a=u.get('prompt_tokens',0); z=u.get('completion_tokens',0); return int(u.get('total_tokens',a+z)),(a*PROVIDERS[p][3]+z*PROVIDERS[p][4])*FX/1e6
   tokens,cost=account(result)
   if schema:
    try:validate(json.loads(result['choices'][0]['message']['content']),schema)
    except (ValueError,ValidationError):
     b['messages'].append({'role':'user','content':'Return valid JSON matching this schema: '+json.dumps(schema)})
     repaired=await charged_completion(t,p,b); nt,nc=account(repaired); tokens+=nt;cost+=nc;result=repaired
     try:validate(json.loads(result['choices'][0]['message']['content']),schema)
     except (ValueError,ValidationError):raise HTTPException(422,'Schema validation failed after repair')
   result=scrub(result); result['tomato_provider']=p; result['tomato_cache_hit']=False
   if eligible and not result['choices'][0]['message'].get('tool_calls'):
    cache[tid]=[(a,s,o,v,r) for a,s,o,v,r in cache[tid] if now-a<float(os.getenv('CACHE_TTL','300'))][-99:]+[(now,sig,text,vec,result)]
   if not chaos and not schema and not b.get("tools") and not b.get("stream"): enqueue_shadow(t,b,p,result,start)
   return result
  except Exception:
   trace(t,p,tokens,cost,start,hit,fb,True); raise
  finally:
   # Accounting is settled transactionally per upstream attempt.
   # Success trace is emitted separately from failed requests.
   import sys
   if sys.exc_info()[0] is None:trace(t,p,tokens,cost,start,hit,fb,False)
async def provider_events(p,b):
 reserve_daily('provider_calls',int(os.getenv('DAILY_PROVIDER_CALLS','300')))
 url,key,model,_,_=PROVIDERS[p]
 if not os.getenv(key):raise RuntimeError('Provider not configured')
 body={k:v for k,v in b.items() if k in ('messages','tools','tool_choice','temperature','max_tokens','top_p','stop')}
 body.update(model=model,stream=True)
 body['max_tokens']=min(int(body.get('max_tokens') or 512),int(os.getenv('MAX_OUTPUT_TOKENS','1024')))
 body['stream_options']={'include_usage':True}
 async with httpx.AsyncClient(timeout=25) as c:
  async with c.stream('POST',url+'/chat/completions',headers={'Authorization':'Bearer '+os.environ[key]},json=body) as r:
   r.raise_for_status()
   async for line in r.aiter_lines():
    if not line.startswith('data:'):continue
    data=line[5:].strip()
    if data=='[DONE]':return
    if not data:continue
    event=json.loads(data)
    if 'error' in event:raise RuntimeError('Provider stream error')
    yield event
   raise RuntimeError('Provider stream ended without DONE')

async def live_stream(t,b,chaos):
 start=time.monotonic();tid=t['id'];p='none';fb=False;tokens=0;cost=0;err=True;source=None
 # Reservations provide concurrency safety without serializing same-team streams.
 try:
  t,b,_=preflight(t,b)
  first=None
  for i,p in enumerate(order(t,b.get('model','auto'))):
   fb=i>0
   if chaos=='fail-provider='+p or health[p][1]>time.monotonic():continue
   for attempt in range(2):
    source=charged_events(t,p,b)
    try:
     first=await source.__anext__();health[p]=[0,0];break
    except (httpx.HTTPError,RuntimeError,ValueError,StopAsyncIteration):
     await source.aclose();source=None;health[p][0]+=1
     if health[p][0]>=3:health[p][1]=time.monotonic()+30
     if attempt==0:await asyncio.sleep(.15)
   if first is not None:break
  if first is None:raise HTTPException(503,'All providers unavailable')
 except BaseException:
  if source is not None:await source.aclose()
  trace(t,p,0,0,start,False,fb,True);raise
 async def events():
  nonlocal tokens,cost,err
  usage_seen=False
  def encode(event):
   nonlocal tokens,cost,usage_seen
   u=event.get('usage') or {}
   if u:
    usage_seen=True
    a=u.get('prompt_tokens',0);z=u.get('completion_tokens',0)
    tokens=int(u.get('total_tokens',a+z));cost=(a*PROVIDERS[p][3]+z*PROVIDERS[p][4])*FX/1e6
   return 'data: '+json.dumps(event,ensure_ascii=False)+'\n\n'
  try:
   yield encode(first)
   async for event in source:yield encode(event)
   err=not usage_seen
   yield 'data: [DONE]\n\n'
  except (httpx.HTTPError,RuntimeError,ValueError):
   health[p][0]+=1
   if health[p][0]>=3:health[p][1]=time.monotonic()+30
   yield 'data: '+json.dumps({'error':{'message':'Upstream stream interrupted','type':'upstream_error'}})+'\n\n'
  finally:
   try:
    await source.aclose()
    trace(t,p,tokens,cost,start,False,fb,err)
   finally:pass
 return StreamingResponse(events(),media_type='text/event-stream',headers={'Cache-Control':'no-cache','X-Accel-Buffering':'no','X-Tomato-Provider':p})

@app.post('/v1/chat/completions')
async def chat(r:Request):
 b=await r.json(); t=team(r)
 if b.get('prompt_name'):
  active=db('SELECT template FROM prompts WHERE name=? AND active=1',(b['prompt_name'],),True)
  if not active:raise HTTPException(404,'Active prompt not found')
  try: rendered=active[0]['template'].format(**b.get('prompt_variables',{}))
  except (KeyError,ValueError,TypeError):raise HTTPException(400,'Invalid prompt variables')
  b['messages']=[{'role':'system','content':rendered}]+b.get('messages',[])
 chaos=r.headers.get('X-Tomato-Chaos','') if HOOKS else ''
 # Schema-constrained responses are buffered to validate/repair before release.
 if b.get('stream') and not b.get('response_format',{}).get('json_schema'):
  return await live_stream(t,b,chaos)
 result=await complete(t,b,chaos)
 if not b.get('stream'):return result
 async def events():
  for choice in result['choices']:
   msg=choice['message']; base={'id':result.get('id','chatcmpl-'+uuid.uuid4().hex),'object':'chat.completion.chunk','created':int(time.time()),'model':result.get('model','auto')}
   for delta,finish in [({'role':'assistant'},None),({k:v for k,v in msg.items() if k in ('content','tool_calls') and v is not None},None),({},choice.get('finish_reason','stop'))]:
    yield 'data: '+json.dumps(dict(base,choices=[{'index':choice.get('index',0),'delta':delta,'finish_reason':finish}]))+'\n\n'
  yield 'data: [DONE]\n\n'
 return StreamingResponse(events(),media_type='text/event-stream')
@app.get('/api/prompts')
def prompts(r:Request):admin(r);return db('SELECT * FROM prompts ORDER BY name,version',fetch=True)
@app.post('/api/prompts/{name}')
async def addprompt(name:str,r:Request):
 admin(r); b=await r.json(); v=db('SELECT COALESCE(MAX(version),0)+1 AS v FROM prompts WHERE name=?',(name,),True)[0]['v'];db('INSERT INTO prompts VALUES(?,?,?,?)',(name,v,b['template'],int(v==1)));return {'name':name,'version':v}
@app.post('/api/prompts/{name}/{version}/promote')
def promote(name:str,version:int,r:Request):
 admin(r)
 if not db('SELECT * FROM prompts WHERE name=? AND version=?',(name,version),True):raise HTTPException(404)
 db('UPDATE prompts SET active=(version=?) WHERE name=?',(version,name));return {'active':version}
@app.post('/api/datasets/{name}')
async def dataset(name:str,r:Request):admin(r);datasets[name]=await r.json();return {'name':name,'size':len(datasets[name])}
@app.post('/api/evals')
async def evalrun(r:Request):
 admin(r);b=await r.json(); rows=db('SELECT * FROM teams WHERE keyhash=?',(digest(b['api_key']),),True)
 if not rows:raise HTTPException(400,'Team key required')
 versions=db('SELECT * FROM prompts WHERE name=? ORDER BY version DESC LIMIT 2',(b['prompt'],),True); data=datasets.get(b['dataset'],[])
 if len(versions)<2 or not data:raise HTTPException(400,'Need two versions and dataset')
 j=uuid.uuid4().hex;jobs[j]={'status':'running','results':[]}
 async def run():
  try:
   for v in versions:
    for p in PROVIDERS:
     correct=0; times=[];cost=0
     for item in data:
      start=time.monotonic();res=await complete(rows[0],{'model':p,'messages':[{'role':'user','content':v['template'].format(**item['variables'])}]},'fail-provider='+next(x for x in PROVIDERS if x!=p)); times.append((time.monotonic()-start)*1000);correct+=int(res['choices'][0]['message']['content'].strip().lower()==item['expected'].strip().lower());u=res.get('usage',{}); actual=res.get('tomato_provider',p);cost+=(u.get('prompt_tokens',0)*PROVIDERS[actual][3]+u.get('completion_tokens',0)*PROVIDERS[actual][4])*FX/1e6
     jobs[j]['results'].append({'version':v['version'],'requested_provider':p,'accuracy':correct/len(data),'latency_ms':sum(times)/len(times),'cost_inr':cost})
   jobs[j]['status']='complete'
  except Exception:jobs[j]['status']='failed'
 asyncio.create_task(run());return {'job_id':j}
@app.get('/api/evals/{j}')
def evalstatus(j:str,r:Request):admin(r);return jobs.get(j,{'status':'missing'})
ORDERS={'ORD-1001':{'status':'damaged','amount_inr':450},'ORD-1002':{'status':'delivered','amount_inr':320}}
@app.post('/api/agent')
async def agent(r:Request):
 t=team(r);b=await r.json();msgs=[{'role':'system','content':'You are a refund agent. Use lookup_order to verify orders. Damaged orders qualify; delivered orders do not. Never claim a refund was actually issued.'},{'role':'user','content':b['message']}]
 tools=[{'type':'function','function':{'name':'lookup_order','description':'Look up mock order by ID','parameters':{'type':'object','properties':{'order_id':{'type':'string'}},'required':['order_id']}}}]
 for _ in range(4):
  res=await complete(t,{'model':'auto','messages':msgs,'tools':tools});msg=res['choices'][0]['message'];calls=msg.get('tool_calls') or []
  if not calls:return {'answer':msg.get('content'),'provider':res.get('tomato_provider'),'tool_steps':[{'tool':'lookup_order','result':x['content']} for x in msgs if x.get('role')=='tool']}
  msgs.append(msg)
  for call in calls:
   args=json.loads(call['function']['arguments']);value=ORDERS.get(args.get('order_id'),{'status':'not found'}) if call['function']['name']=='lookup_order' else {'error':'unknown tool'};msgs.append({'role':'tool','tool_call_id':call['id'],'content':json.dumps(value)})
 raise HTTPException(422,'Agent step limit')

@app.get('/api/public/overview')
def public_overview():
 # No messages, team IDs, names, API keys or trace IDs leave this endpoint.
 rows=db('SELECT provider,tokens,cost,latency,cache_hit,fallback,error,ts FROM traces',fetch=True)
 n=len(rows); lat=sorted(x['latency'] for x in rows)
 def percentile(q):return round(lat[int((n-1)*q)],2) if n else None
 providers=[]
 for p,v in PROVIDERS.items():
  group=[x for x in rows if x['provider']==p]
  providers.append({'name':p,'model':v[2],'configured':bool(os.getenv(v[1])),'requests':len(group),'errors':sum(x['error'] for x in group),'tokens':sum(x['tokens'] for x in group),'spend_inr':round(sum(x['cost'] for x in group),6),'circuit':'open' if health[p][1]>time.monotonic() else 'closed'})
 now=time.time(); buckets=[]
 for i in range(11,-1,-1):
  end=int(now//300)*300+300-i*300; start=end-300
  buckets.append({'ts':start,'requests':sum(start<=x['ts']<end for x in rows),'errors':sum(start<=x['ts']<end and x['error'] for x in rows)})
 return {'requests':n,'teams':db('SELECT COUNT(*) AS n FROM teams',fetch=True)[0]['n'],'tokens':db('SELECT COALESCE(SUM(tokens),0) AS n FROM teams',fetch=True)[0]['n'],'spend_inr':round(db('SELECT COALESCE(SUM(spent),0) AS n FROM teams',fetch=True)[0]['n'],6),'p50_ms':percentile(.5),'p95_ms':percentile(.95),'error_rate':sum(x['error'] for x in rows)/n if n else None,'cache_hit_rate':sum(x['cache_hit'] for x in rows)/n if n else None,'fallbacks':sum(x['fallback'] for x in rows),'providers':providers,'activity':buckets,'trace_queue':queue.qsize(),'dropped_traces':dropped,'budget_ledger':db('SELECT state,COUNT(*) AS calls,SUM(charged_micros)/1000000.0 AS charged_inr FROM reservations GROUP BY state',fetch=True),'shadow_comparisons':db('SELECT COUNT(*) AS n FROM shadow_results',fetch=True)[0]['n'],'ab_requests':db('SELECT COUNT(*) AS n FROM ab_results',fetch=True)[0]['n'],'scope':'current database lifetime','updated_at':now}

@app.get('/v1/models')
def models():
 return {'object':'list','data':[{'id':m,'object':'model','owned_by':'tomato'} for m in ['auto']+[v[2] for v in PROVIDERS.values()]]}

@app.get('/v1/usage')
def usage(r:Request):
 t=team(r);return dict({k:t[k] for k in ('name','policy','rpm','budget','spent','token_budget','tokens')},**pending_budget(t['id']))

@app.get('/v1/traces')
def team_traces(r:Request):
 t=team(r);return db('SELECT * FROM traces WHERE team=? ORDER BY ts DESC LIMIT 100',(t['id'],),True)

@app.patch('/api/teams/{tid}')
async def edit_team(tid:str,r:Request):
 admin(r); b=await r.json(); old=db('SELECT * FROM teams WHERE id=?',(tid,),True)
 if not old:raise HTTPException(404,'Team not found')
 t=old[0]
 try:
  rpm=int(b.get('rpm',t['rpm']));budget=float(b.get('budget_inr',t['budget']));tokens=int(b.get('token_budget',t['token_budget']));policy=b.get('policy',t['policy'])
 except (TypeError,ValueError):raise HTTPException(400,'Invalid team settings')
 import math
 if rpm<1 or not math.isfinite(budget) or budget<0 or tokens<0 or policy not in ('cheapest','fastest','best quality'):raise HTTPException(400,'Invalid team settings')
 with sqlite3.connect(DB,timeout=10) as c:
  c.execute('BEGIN IMMEDIATE')
  used=c.execute('SELECT spent_micros,tokens FROM teams WHERE id=?',(tid,)).fetchone()
  pending=c.execute("SELECT COALESCE(SUM(micros),0),COALESCE(SUM(tokens),0) FROM reservations WHERE team=? AND state='pending'",(tid,)).fetchone()
  uncertain=c.execute("SELECT COALESCE(SUM(charged_tokens),0) FROM reservations WHERE team=? AND state='estimated'",(tid,)).fetchone()[0]
  if used[0]+pending[0]>int(Decimal(str(budget))*MICRO) or used[1]+pending[1]+uncertain>tokens:raise HTTPException(409,'New limits must cover consumed and reserved usage')
  c.execute('UPDATE teams SET rpm=?,budget=?,token_budget=?,policy=? WHERE id=?',(rpm,budget,tokens,policy,tid))
 return {'updated':True}

@app.post('/api/demo')
async def demo(r:Request):
 b=await r.json(); text=b.get('message','')
 if not isinstance(text,str) or not text.strip() or len(text)>400:raise HTTPException(400,'Enter a message of 1–400 characters')
 reserve_daily('public_demo',int(os.getenv('DAILY_DEMO_CALLS','20')))
 # Dedicated, bounded demo team; never reveal the key.
 tid='public-demo'
 db('INSERT OR IGNORE INTO teams(id,name,keyhash,rpm,budget,token_budget,policy,topics) VALUES(?,?,?,?,?,?,?,?)',(tid,'Public demo',digest(secrets.token_urlsafe(32)),6,20,30000,'cheapest','[]'))
 t=db('SELECT * FROM teams WHERE id=?',(tid,),True)[0]
 res=await complete(t,{'model':'auto','messages':[{'role':'user','content':text}],'max_tokens':96})
 return {'answer':res['choices'][0]['message'].get('content'),'provider':res.get('tomato_provider'),'cache_hit':res.get('tomato_cache_hit',False)}

# V4: database-backed reservations and opt-in routing experiments.
# Money is rounded UP to integer micro-rupees for admission and settlement.
MICRO = 1000000
shadow_queue = asyncio.Queue(maxsize=32)

def init_experiments():
 # Migrate existing databases without deleting teams, keys or traces.
 with sqlite3.connect(DB,timeout=10) as c:
  cols={r[1] for r in c.execute('PRAGMA table_info(teams)')}
  if 'spent_micros' not in cols:
   c.execute('ALTER TABLE teams ADD COLUMN spent_micros INTEGER NOT NULL DEFAULT 0')
   for tid,spent in c.execute('SELECT id,spent FROM teams').fetchall():
    c.execute('UPDATE teams SET spent_micros=? WHERE id=?',(micros(spent),tid))
 for sql in (
  'CREATE TABLE IF NOT EXISTS reservations(id TEXT PRIMARY KEY,team TEXT,provider TEXT,kind TEXT,ts REAL,micros INTEGER,tokens INTEGER,state TEXT,charged_micros INTEGER DEFAULT 0,charged_tokens INTEGER DEFAULT 0)',
  'CREATE INDEX IF NOT EXISTS reservation_team_state ON reservations(team,state)',
  'CREATE TABLE IF NOT EXISTS experiments(team TEXT PRIMARY KEY,ab_percent INTEGER DEFAULT 0,ab_provider TEXT DEFAULT "gemini",shadow_percent INTEGER DEFAULT 0,shadow_provider TEXT DEFAULT "gemini")',
  'CREATE TABLE IF NOT EXISTS ab_results(id TEXT PRIMARY KEY,team TEXT,ts REAL,assigned TEXT,actual TEXT,error INTEGER,tokens INTEGER,cost REAL,latency REAL)',
  'CREATE TABLE IF NOT EXISTS shadow_results(id TEXT PRIMARY KEY,team TEXT,ts REAL,primary_provider TEXT,candidate TEXT,status TEXT,primary_ms REAL,candidate_ms REAL,primary_tokens INTEGER,candidate_tokens INTEGER,primary_cost REAL,candidate_cost REAL,exact_match INTEGER)'):
  db(sql)
 # A crash can leave pending calls with unknown billing. Retain their holds;
 # an administrator may reconcile them only after checking provider usage.

def micros(value):
 return int((Decimal(str(value))*MICRO).to_integral_value(rounding=ROUND_CEILING))

def token_cost(p,a,z,kind='completion'):
 if kind=='embedding':
  return float(Decimal(str(a))*Decimal(os.getenv('EMBEDDING_INPUT_USD','0.02'))*Decimal(str(FX))/MICRO)
 return float((Decimal(str(a))*Decimal(str(PROVIDERS[p][3]))+Decimal(str(z))*Decimal(str(PROVIDERS[p][4])))*Decimal(str(FX))/MICRO)

def estimate(p,b,kind='completion'):
 if kind=='embedding':
  a=len(b.encode('utf-8'))+128; z=0
 else:
  # UTF-8 bytes plus framing allowance; not an exact provider token bound.
  a=len(json.dumps({k:v for k,v in b.items() if k in ('messages','tools','response_format','tool_choice')},ensure_ascii=False).encode('utf-8'))+128
  z=min(int(b.get('max_tokens') or 512),int(os.getenv('MAX_OUTPUT_TOKENS','1024')))
 return a+z,micros(token_cost(p,a,z,kind))

def pending_budget(tid):
 row=db("SELECT COALESCE(SUM(micros),0) AS m,COALESCE(SUM(tokens),0) AS n FROM reservations WHERE team=? AND state='pending'",(tid,),True)[0]
 uncertain=db("SELECT COALESCE(SUM(charged_tokens),0) AS n,COALESCE(SUM(charged_micros),0) AS m FROM reservations WHERE team=? AND state='estimated'",(tid,),True)[0]
 return {'reserved_inr':row['m']/MICRO,'reserved_tokens':row['n'],'uncertain_tokens':uncertain['n'],'estimated_charges_inr':uncertain['m']/MICRO,'budget_overruns':db('SELECT COUNT(*) AS n FROM reservations WHERE team=? AND (charged_micros>micros OR charged_tokens>tokens)',(tid,),True)[0]['n']}

def hold(t,p,b,kind='completion'):
 n,m=estimate(p,b,kind); rid=uuid.uuid4().hex
 with sqlite3.connect(DB,timeout=10) as c:
  c.execute('BEGIN IMMEDIATE')
  row=c.execute('SELECT budget,token_budget,spent_micros,tokens FROM teams WHERE id=?',(t['id'],)).fetchone()
  if row is None:raise HTTPException(401,'Team missing')
  budget,token_budget,spent,tokens=row
  pm,pn=c.execute("SELECT COALESCE(SUM(micros),0),COALESCE(SUM(tokens),0) FROM reservations WHERE team=? AND state='pending'",(t['id'],)).fetchone()
  # Floor budget to avoid granting a fractional micro-rupee beyond the limit.
  cap=int(Decimal(str(budget))*MICRO)
  uncertain=c.execute("SELECT COALESCE(SUM(charged_tokens),0) FROM reservations WHERE team=? AND state='estimated'",(t['id'],)).fetchone()[0]
  if spent+pm+m>cap or tokens+uncertain+pn+n>token_budget:raise HTTPException(429,'Insufficient unreserved team budget')
  # Global ceiling includes all teams, embedding, retries and shadow calls.
  day=time.time()//86400*86400
  total=c.execute("SELECT COALESCE(SUM(CASE WHEN state='pending' THEN micros ELSE charged_micros END),0) FROM reservations WHERE ts>=? OR state='pending'",(day,)).fetchone()[0]
  if total+m>micros(os.getenv('DAILY_SPEND_INR','25')):raise HTTPException(429,'Service daily spend reservation limit reached')
  lifetime=c.execute("SELECT COALESCE(SUM(CASE WHEN state='pending' THEN micros ELSE charged_micros END),0) FROM reservations").fetchone()[0]
  if lifetime+m>micros(os.getenv('LIFETIME_SPEND_INR','500')):raise HTTPException(429,'Service lifetime spend reservation limit reached')
  c.execute('INSERT INTO reservations(id,team,provider,kind,ts,micros,tokens,state) VALUES(?,?,?,?,?,?,?,?)',(rid,t['id'],p,kind,time.time(),m,n,'pending'))
 return rid

def settle_hold(rid,usage=None,release=False):
 with sqlite3.connect(DB,timeout=10) as c:
  c.execute('BEGIN IMMEDIATE')
  row=c.execute('SELECT team,provider,kind,micros,tokens,state FROM reservations WHERE id=?',(rid,)).fetchone()
  if not row or row[-1]!='pending':return
  tid,p,kind,m,n,_=row
  if release: cost=tokens=0;state='released'
  elif usage and (kind=='embedding' and 'total_tokens' in usage or 'prompt_tokens' in usage and 'completion_tokens' in usage):
   a=int(usage.get('prompt_tokens',usage.get('total_tokens',0)));z=int(usage.get('completion_tokens',0));tokens=int(usage.get('total_tokens',a+z));cost=micros(token_cost(p,a,z,kind));state='settled'
  else:cost=m;tokens=n;state='estimated'
  c.execute('UPDATE reservations SET state=?,charged_micros=?,charged_tokens=? WHERE id=?',(state,cost,tokens,rid))
  c.execute('UPDATE teams SET spent_micros=spent_micros+?,spent=(spent_micros+?)/1000000.0,tokens=tokens+? WHERE id=?',(cost,cost,tokens if state=='settled' else 0,tid))
  return {'cost_inr':cost/MICRO,'tokens':tokens,'state':state}

def definitive_rejection(exc):
 return isinstance(exc,HTTPException) or isinstance(exc,httpx.HTTPStatusError) and 400<=exc.response.status_code<500

async def charged_completion(t,p,b):
 rid=hold(t,p,b)
 try:
  result=await upstream(p,b)
 except BaseException as exc:
  settle_hold(rid,release=definitive_rejection(exc));raise
 settle_hold(rid,result.get('usage'))
 return result

async def charged_events(t,p,b):
 rid=hold(t,p,b);usage=None;source=provider_events(p,b)
 try:
  async for event in source:
   if event.get('usage'):usage=event['usage']
   yield event
 except BaseException as exc:
  settle_hold(rid,usage,release=definitive_rejection(exc));raise
 finally:
  try:await source.aclose()
  finally:settle_hold(rid,usage)

async def budget_embedding(t,text):
 if not os.getenv('OPENAI_API_KEY'):return None
 try:rid=hold(t,'openai',text,'embedding')
 except HTTPException:return None
 try:
  reserve_daily('provider_calls',int(os.getenv('DAILY_PROVIDER_CALLS','300')))
  async with httpx.AsyncClient(timeout=8) as c:
   r=await c.post(PROVIDERS['openai'][0]+'/embeddings',headers={'Authorization':'Bearer '+os.environ['OPENAI_API_KEY']},json={'model':'text-embedding-3-small','input':text});r.raise_for_status();data=r.json()
  settle_hold(rid,data.get('usage'));return data['data'][0]['embedding']
 except BaseException as exc:
  settle_hold(rid,release=definitive_rejection(exc))
  if isinstance(exc,asyncio.CancelledError):raise
  return None

@app.get('/api/experiments/{tid}')
def get_experiment(tid:str,r:Request):
 admin(r);return experiment(tid)

def experiment(tid):
 rows=db('SELECT * FROM experiments WHERE team=?',(tid,),True)
 return rows[0] if rows else {'team':tid,'ab_percent':0,'ab_provider':'gemini','shadow_percent':0,'shadow_provider':'gemini'}

@app.put('/api/experiments/{tid}')
async def set_experiment(tid:str,r:Request):
 admin(r)
 if not db('SELECT id FROM teams WHERE id=?',(tid,),True):raise HTTPException(404,'Team not found')
 b=await r.json();e=experiment(tid);e.update({k:b[k] for k in ('ab_percent','ab_provider','shadow_percent','shadow_provider') if k in b})
 if any(type(e[k]) is not int or not 0<=e[k]<=100 for k in ('ab_percent','shadow_percent')) or any(e[k] not in PROVIDERS for k in ('ab_provider','shadow_provider')):raise HTTPException(400,'Invalid experiment')
 db('INSERT INTO experiments VALUES(?,?,?,?,?) ON CONFLICT(team) DO UPDATE SET ab_percent=excluded.ab_percent,ab_provider=excluded.ab_provider,shadow_percent=excluded.shadow_percent,shadow_provider=excluded.shadow_provider',(tid,e['ab_percent'],e['ab_provider'],e['shadow_percent'],e['shadow_provider']))
 return e

def assign_experiment(t,b):
 e=experiment(t['id']);t=dict(t)
 if e['ab_percent'] and b.get('model','auto') not in PROVIDERS and b.get('model','auto') not in [v[2] for v in PROVIDERS.values()]:
  candidate=e['ab_provider'];control=next(p for p in order(t,'auto') if p!=candidate)
  t['ab_assigned']=candidate if secrets.randbelow(100)<e['ab_percent'] else control
 if e['shadow_percent']:
  t['experiment_enabled']=True
  if secrets.randbelow(100)<e['shadow_percent']:t['shadow_provider']=e['shadow_provider']
 return t

def response_usage(p,result):
 u=result.get('usage') or {};a=u.get('prompt_tokens',0);z=u.get('completion_tokens',0)
 return int(u.get('total_tokens',a+z)),token_cost(p,a,z)

def enqueue_shadow(t,b,p,result,start):
 candidate=t.get('shadow_provider')
 if not candidate or candidate==p:return
 # Only ordinary text completions, no tools or schema repairs. Input already scrubbed.
 try:shadow_queue.put_nowait((t, b.copy(),p,candidate,result,(time.monotonic()-start)*1000))
 except asyncio.QueueFull:pass

async def shadow_worker():
 while True:
  t,b,p,candidate,primary,primary_ms=await shadow_queue.get();start=time.monotonic();status='ok';other=None;match=None
  try:
   if health[candidate][1]>time.monotonic():raise RuntimeError('Circuit open')
   reserve_daily('shadow_calls',int(os.getenv('DAILY_SHADOW_CALLS','20')))
   other=await charged_completion(t,candidate,b)
   match=int(primary['choices'][0]['message'].get('content')==other['choices'][0]['message'].get('content'))
  except asyncio.CancelledError:
   status='cancelled';raise
  except Exception as exc:status='skipped_budget_or_limit' if isinstance(exc,HTTPException) else 'failed'
  finally:
   try:
    pn,pc=response_usage(p,primary);cn,cc=response_usage(candidate,other or {})
    db('INSERT INTO shadow_results VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',(uuid.uuid4().hex,t['id'],time.time(),p,candidate,status,primary_ms,(time.monotonic()-start)*1000,pn,cn,pc,cc,match))
   finally:shadow_queue.task_done()

@app.get('/api/experiments/{tid}/report')
def experiment_report(tid:str,r:Request):
 admin(r)
 return {'config':experiment(tid),'ab':db('SELECT assigned,actual,COUNT(*) AS requests,SUM(error) AS errors,AVG(latency) AS avg_ms,SUM(tokens) AS tokens,SUM(cost) AS cost_inr FROM ab_results WHERE team=? GROUP BY assigned,actual',(tid,),True),'shadow':db('SELECT * FROM shadow_results WHERE team=? ORDER BY ts DESC LIMIT 100',(tid,),True),'reservations':db('SELECT state,COUNT(*) AS calls,SUM(charged_micros)/1000000.0 AS charged_inr FROM reservations WHERE team=? GROUP BY state',(tid,),True)}

@app.get('/api/budget/reservations')
def reservation_report(r:Request):
 admin(r);return db('SELECT * FROM reservations ORDER BY ts DESC LIMIT 100',fetch=True)

# Stateless read-only MCP tools, legacy Streamable HTTP 2025-11-25.
MCP_TOOLS=[{'name':'top_spending_team','description':'Team with most recorded spend on a UTC date (yesterday by default).','inputSchema':{'type':'object','properties':{'date':{'type':'string','format':'date'}},'additionalProperties':False}},{'name':'platform_metrics','description':'Aggregate request and provider metrics.','inputSchema':{'type':'object','properties':{},'additionalProperties':False}}]
@app.get('/mcp')
def mcp_get(r:Request):
 admin(r);return Response(status_code=405,headers={'Allow':'POST'})
@app.post('/mcp')
async def mcp_rpc(r:Request):
 admin(r)
 if r.headers.get('origin') and r.headers['origin'] not in os.getenv('MCP_ALLOWED_ORIGINS','').split(',')+[str(r.base_url).rstrip('/')]:raise HTTPException(403,'Origin not allowed')
 try:b=await r.json()
 except ValueError:return {'jsonrpc':'2.0','id':None,'error':{'code':-32700,'message':'Parse error'}}
 if not isinstance(b,dict):raise HTTPException(400,'Single JSON-RPC object required')
 i=b.get('id');method=b.get('method');params=b.get('params') or {}
 def error(code,message):return {'jsonrpc':'2.0','id':i,'error':{'code':code,'message':message}}
 if b.get('jsonrpc')!='2.0' or not isinstance(method,str):return error(-32600,'Invalid request')
 if not isinstance(params,dict):return error(-32602,'Invalid parameters')
 if 'id' not in b:return Response(status_code=202)
 if method=='initialize':result={'protocolVersion':params.get('protocolVersion') if params.get('protocolVersion') in ('2025-03-26','2025-06-18','2025-11-25') else '2025-11-25','capabilities':{'tools':{}},'serverInfo':{'name':'tomato-analytics','version':'1.0'}}
 elif method=='ping':result={}
 elif method=='tools/list':result={'tools':MCP_TOOLS}
 elif method=='tools/call':
  name=params.get('name');args=params.get('arguments') or {}
  try:
   tool=next((x for x in MCP_TOOLS if x['name']==name),None)
   if not tool:return error(-32602,'Unknown tool')
   validate(args,tool['inputSchema'])
   if name=='platform_metrics':value=public_overview()
   elif name=='top_spending_team':
    date=args.get('date',(datetime.now(timezone.utc)-timedelta(days=1)).date().isoformat());begin=datetime.strptime(date,'%Y-%m-%d').replace(tzinfo=timezone.utc).timestamp()
    rows=db('SELECT t.name,SUM(r.charged_micros)/1000000.0 AS spend_inr FROM reservations r JOIN teams t ON t.id=r.team WHERE r.ts>=? AND r.ts<? GROUP BY t.id ORDER BY spend_inr DESC LIMIT 1',(begin,begin+86400),True)
    value={'date':date,'team':rows[0] if rows else None}
   else:return error(-32602,'Unknown tool')
   result={'content':[{'type':'text','text':json.dumps(value)}]}
  except (ValueError,TypeError,ValidationError):return error(-32602,'Invalid arguments')
 else:return error(-32601,'Method not found')
 return {'jsonrpc':'2.0','id':i,'result':result}
