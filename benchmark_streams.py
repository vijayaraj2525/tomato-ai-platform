"""Offline benchmark: 50 simultaneous ASGI streams, simulated HTTP SSE upstream, no API spend.
Measures ASGI entry -> first body chunk minus provider interval, and completion
minus provider interval. All requests share one team and traverse real auth,
rate limits, routing, budget reservation/settlement and trace queue.
No remote URL option: does not load test other services or spend credits.
"""
import asyncio, json, os, platform, statistics, tempfile, time, math
from pathlib import Path
import httpx
import app as m

async def run():
    with tempfile.TemporaryDirectory() as d:
        m.DB=str(Path(d)/'bench.db'); m.HOOKS=True
        os.environ['DAILY_SPEND_INR']='1000'; os.environ['LIFETIME_SPEND_INR']='1000'; os.environ['SEMANTIC_CACHE']='false'
        os.environ['DAILY_EVAL_TEAMS']='100'; count=50
        times={}; peak=0; active=0; ready=asyncio.Event()
        real_client=httpx.AsyncClient
        os.environ['OPENAI_API_KEY']='benchmark-fake-key';os.environ['GEMINI_API_KEY']='benchmark-fake-key'
        os.environ['DAILY_PROVIDER_CALLS']='1000'
        def event(value):return ('data: '+json.dumps(value)+'\n\n').encode()
        class FakeStream(httpx.AsyncByteStream):
            def __init__(self,ident):self.ident=ident
            async def __aiter__(self):
                nonlocal peak,active
                info=times[self.ident];active+=1;peak=max(peak,active)
                if active==count:ready.set()
                try:
                    await asyncio.wait_for(ready.wait(),timeout=10)
                    await asyncio.sleep(.1)
                    info['provider_first']=time.perf_counter()
                    yield event({'choices':[{'index':0,'delta':{'content':'hello'}}]})
                    second_start=time.perf_counter()
                    await asyncio.sleep(.05)
                    info['second_wait']=time.perf_counter()-second_start
                    yield event({'choices':[{'index':0,'delta':{'content':' world'},'finish_reason':'stop'}]})
                    yield event({'choices':[],'usage':{'prompt_tokens':10,'completion_tokens':2,'total_tokens':12}})
                    yield b'data: [DONE]\n\n'
                finally:
                    info['provider_end']=time.perf_counter();active-=1
        async def fake_http(request):
            body=json.loads(request.content);ident=body['messages'][0]['content'];times[ident]['provider_start']=time.perf_counter()
            return httpx.Response(200,headers={'Content-Type':'text/event-stream'},stream=FakeStream(ident))
        # Preserve the real gateway provider adapter and its rate/quota bookkeeping.
        # Replace only its HTTP transport. The ASGI client uses the saved real class.
        m.httpx.AsyncClient=lambda **kw:real_client(transport=httpx.MockTransport(fake_http),**kw)
        async def observed(scope,receive,send):
            ident=dict(scope.get('headers',[])).get(b'x-benchmark-id',b'').decode()
            if not ident:return await m.app(scope,receive,send)
            info=times[ident];info['entry']=time.perf_counter()
            async def capture(message):
                if message['type']=='http.response.body':
                    if message.get('body') and 'first' not in info:info['first']=time.perf_counter()
                    if not message.get('more_body',False):info['end']=time.perf_counter()
                await send(message)
            return await m.app(scope,receive,capture)
        async with m.lifespan(m.app):
            async with real_client(transport=httpx.ASGITransport(app=observed),base_url='http://benchmark.local',timeout=20) as c:
                key=(await c.post('/api/eval/team',json={'rpm':100,'budget_inr':1000,'token_budget':1000000})).json()['api_key']
                async def request(i):
                    ident='benchmark-'+str(i);times[ident]={}
                    r=await c.post('/v1/chat/completions',headers={'Authorization':'Bearer '+key,'X-Benchmark-Id':ident},json={'model':'auto','stream':True,'max_tokens':32,'messages':[{'role':'user','content':ident}]})
                    return r.status_code==200 and 'data: [DONE]' in r.text
                start=time.perf_counter();results=await asyncio.gather(*(request(i) for i in range(count))); elapsed=time.perf_counter()-start
                await m.queue.join()
        def ms(key1,key2,x):return (x[key1]-x[key2])*1000
        def p95(xs):return round(sorted(xs)[math.ceil(.95*len(xs))-1],3)
        first=[ms('first','entry',x)-ms('provider_first','provider_start',x) for x in times.values() if 'first' in x and 'provider_first' in x]
        total=[ms('end','entry',x)-ms('provider_first','provider_start',x)-1000*x.get('second_wait',0) for x in times.values() if 'end' in x and 'provider_end' in x]
        summary={'mode':'local ASGI, actual HTTPX/SSE adapter with simulated HTTP transport, no provider/network billing','python':platform.python_version(),'platform':platform.platform(),'concurrent_requests':count,'peak_overlapping_upstream_streams':peak,'successful':sum(results),'elapsed_s':round(elapsed,3),'throughput_streams_s':round(sum(results)/elapsed,2),'gateway_first_chunk_overhead_p50_ms':round(statistics.median(first),3),'gateway_first_chunk_overhead_p95_ms':p95(first),'gateway_completion_overhead_p95_ms':p95(total),'provider_attempts':m.db("SELECT COALESCE(SUM(count),0) AS n FROM daily_limits WHERE bucket='provider_calls'",fetch=True)[0]['n'],'first_chunk_target_met':p95(first)<50,'completion_target_met':p95(total)<50}
        return summary
if __name__=='__main__':
    print(json.dumps(asyncio.run(run()),indent=2))
