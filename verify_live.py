"""Small, bounded smoke test for your own Tomato deployment. Real calls may cost money."""
import argparse
import getpass
import json
import time
import uuid
import httpx

parser=argparse.ArgumentParser()
parser.add_argument('url', help='URL of your own deployment')
parser.add_argument('--admin',action='store_true',help='Also test prompt promotion and evaluations using your admin key')
args=parser.parse_args()
base=args.url.rstrip('/')
checks=[]

def check(name,ok,detail=''):
    checks.append(bool(ok));print(('PASS' if ok else 'FAIL'),name,detail,flush=True)

with httpx.Client(base_url=base,timeout=90) as c:
    def newteam(**settings):
        r=c.post('/api/eval/team',json=dict({'rpm':60,'budget_inr':10},**settings));r.raise_for_status()
        return {'Authorization':'Bearer '+r.json()['api_key']}
    def chat(h,text,**opts):
        return c.post('/v1/chat/completions',headers=h,json=dict({'model':'auto','messages':[{'role':'user','content':text}],'max_tokens':128},**opts))
    def obj(r):
        try:return r.json()
        except ValueError:return {}
    check('health',c.get('/health').status_code==200)
    h=newteam(blocked_topics=['gambling']); tag=uuid.uuid4().hex[:8]
    for provider in ['openai','gemini']:
        r=chat(h,'Say hello in five words. Test '+tag,model=provider);check('direct '+provider,r.status_code==200 and obj(r).get('tomato_provider')==provider,r.status_code)
        other='gemini' if provider=='openai' else 'openai'
        headers=dict(h,**{'X-Tomato-Chaos':'fail-provider='+provider})
        with c.stream('POST','/v1/chat/completions',headers=headers,json={'model':provider,'messages':[{'role':'user','content':'Count from one to five.'}],'max_tokens':128,'stream':True}) as sr:
            count=0;done=False;usage=False;started=time.monotonic();first=None
            for line in sr.iter_lines():
                if not line.startswith('data: '):continue
                if line=='data: [DONE]':done=True;continue
                try:
                    event=json.loads(line[6:]);usage=usage or bool(event.get('usage'))
                    for choice in event.get('choices',[]):
                        if choice.get('delta',{}).get('content'):
                            count+=1
                            if first is None:first=time.monotonic()-started
                except ValueError:pass
            check('stream fallback to '+other,sr.status_code==200 and sr.headers.get('X-Tomato-Provider')==other and done and usage and count>=1,'chunks=%s usage=%s first_after_headers_s=%s'%(count,usage,first))
    check('blocked topic',chat(h,'Explain gambling').status_code==400)
    small=newteam(token_budget=1);check('budget admission',chat(small,'Say hello').status_code==429)
    limited=newteam(rpm=1);check('rate first',chat(limited,'Say hello').status_code==200);check('rate second',chat(limited,'Say hello').status_code==429)
    text='What is the capital of India? '+tag
    r=chat(h,text);r2=chat(h,text);check('exact cache',r.status_code==200 and obj(r2).get('tomato_cache_hit') is True)
    another=newteam();r3=chat(another,text);check('team cache isolation',r3.status_code==200 and obj(r3).get('tomato_cache_hit') is False)
    r=chat(h,'Repeat this synthetic phone number: ९८७६५४३२१०.');content=str(obj(r).get('choices',[]));check('Hindi PII smoke',r.status_code==200 and '९८७६५४३२१०' not in content and '9876543210' not in content,'output only; unit tests cover input redaction')
    schema={'type':'object','properties':{'eligible':{'type':'boolean'}},'required':['eligible'],'additionalProperties':False}
    r=chat(h,'Return a JSON object with eligible true.',response_format={'type':'json_schema','json_schema':{'name':'refund','schema':schema}})
    try:valid=isinstance(json.loads(r.json()['choices'][0]['message']['content'])['eligible'],bool)
    except (ValueError,KeyError,IndexError,TypeError):valid=False
    check('JSON schema smoke',r.status_code==200 and valid)
    r=c.post('/api/agent',headers=h,json={'message':'Check order ORD-1001 for refund eligibility.'});check('refund tool executed',r.status_code==200 and bool(obj(r).get('tool_steps')))
    time.sleep(.5);r=c.get('/v1/traces',headers=h);check('team traces',r.status_code==200 and bool(obj(r)))
    if args.admin:
        a={'Authorization':'Bearer '+getpass.getpass('Admin key (hidden): ')};name='verification-'+tag
        for template in ['Answer with one word: {question}','Answer with only the exact answer, no punctuation: {question}']:
            c.post('/api/prompts/'+name,headers=a,json={'template':template}).raise_for_status()
        r=c.post('/api/prompts/'+name+'/2/promote',headers=a);check('prompt promotion',r.status_code==200)
        r=c.post('/api/datasets/'+name,headers=a,json=[{'variables':{'question':'Capital of India?'},'expected':'New Delhi'}]);r.raise_for_status()
        r=c.post('/api/evals',headers=a,json={'api_key':h['Authorization'][7:],'prompt':name,'dataset':name});r.raise_for_status();job=r.json()['job_id']
        for _ in range(30):
            result=c.get('/api/evals/'+job,headers=a).json()
            if result.get('status')!='running':break
            time.sleep(2)
        check('two versions x two providers',result.get('status')=='complete' and len(result.get('results',[]))==4);print(json.dumps(result,indent=2))
    r=c.get('/api/public/overview');print('Public overview:',json.dumps({k:v for k,v in obj(r).items() if k not in ('activity','providers')},indent=2))
print('Passed %d/%d checks'%(sum(checks),len(checks)))
raise SystemExit(0 if all(checks) else 1)
