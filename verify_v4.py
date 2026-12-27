"""Bounded verification of V4 on your own deployment. Uses real billable providers.
MCP queries are read-only; creates one test team and makes at most a few completions.
"""
import argparse, getpass, json, time, uuid
import httpx

def main():
    p=argparse.ArgumentParser();p.add_argument('url');args=p.parse_args()
    admin={'Authorization':'Bearer '+getpass.getpass('Admin key (hidden): ')}
    passed=[]
    def check(name,ok):
        passed.append(bool(ok));print(('PASS ' if ok else 'FAIL ')+name,flush=True)
    with httpx.Client(base_url=args.url.rstrip('/'),timeout=90) as c:
        tag=uuid.uuid4().hex[:8]
        r=c.post('/api/teams',headers=admin,json={'name':'V4 verification '+tag,'budget_inr':5,'rpm':60});r.raise_for_status();t=r.json();tid=t['team_id'];h={'Authorization':'Bearer '+t['api_key']};path='/api/experiments/'+tid
        def config(**opts):c.put(path,headers=admin,json=opts).raise_for_status()
        def chat(model,msg):return c.post('/v1/chat/completions',headers=h,json={'model':model,'max_tokens':64,'messages':[{'role':'user','content':msg+' '+tag}]})
        try:
            config(ab_percent=100,ab_provider='gemini',shadow_percent=0)
            r=chat('auto','Say hello');check('A/B candidate selected',r.status_code==200 and r.json().get('tomato_provider')=='gemini')
            config(ab_percent=100,ab_provider='openai')
            r=chat('auto','Say hello again');check('A/B assignment switched to OpenAI',r.status_code==200 and r.json().get('tomato_provider')=='openai')
            config(ab_percent=0,shadow_percent=100,shadow_provider='gemini')
            r=chat('openai','What is 2 plus 2? Reply with the numeral only.');check('Primary response unaffected by shadow',r.status_code==200 and r.json().get('tomato_provider')=='openai')
            report={}
            for _ in range(20):
                r=c.get(path+'/report',headers=admin);r.raise_for_status();report=r.json()
                if report.get('shadow'):break
                time.sleep(1)
            check('A/B online metrics',len(report.get('ab',[]))>=2)
            check('Shadow candidate comparison',any(x['status']=='ok' and x['candidate']=='gemini' for x in report.get('shadow',[])))
            u=c.get('/v1/usage',headers=h).json();check('Reservation settlement',u.get('reserved_tokens')==0 and u.get('tokens',0)>0);print('Team accounting:',json.dumps(u,indent=2))
            def rpc(method,params):
                r=c.post('/mcp',headers=dict(admin,Accept='application/json, text/event-stream'),json={'jsonrpc':'2.0','id':1,'method':method,'params':params});r.raise_for_status();return r.json()
            check('MCP initialization',rpc('initialize',{'protocolVersion':'2025-11-25','capabilities':{},'clientInfo':{'name':'verify-v4','version':'1'}}).get('result',{}).get('protocolVersion')=='2025-11-25')
            check('MCP tools discovery',len(rpc('tools/list',{}).get('result',{}).get('tools',[]))==2)
            check('MCP tool invocation',bool(rpc('tools/call',{'name':'top_spending_team','arguments':{}}).get('result',{}).get('content')))
            check('MCP requires authorization',c.post('/mcp',json={'jsonrpc':'2.0','id':1,'method':'tools/list'}).status_code==401)
        finally:config(ab_percent=0,shadow_percent=0)
    print('Passed %d/%d checks'%(sum(passed),len(passed)))
    return 0 if all(passed) else 1
if __name__=='__main__':raise SystemExit(main())
