import asyncio
import json
import httpx
import pytest
from investigator.evidence import Connector
from investigator.llm import OpenAILLM, SYSTEM
from investigator.models import SearchPlan
from test_graph import ANOMALY, ROW

def test_bounded_search():
    captured=[]
    def handler(request):
        captured.append(request)
        return httpx.Response(200,json={'evidence':[ROW], 'possibly_truncated':False})
    async def run():
        c=Connector('', httpx.AsyncClient(base_url='http://connector',transport=httpx.MockTransport(handler)))
        plan=SearchPlan(lookback_seconds=30,forward_seconds=10,host='db-1',service=None)
        await c.search(ANOMALY,plan,[ROW],0)
        assert captured[-1].url.params['host']=='db-1'
        await c.search(ANOMALY,plan,[ROW],1)
        assert 'host' not in captured[-1].url.params
        plan.host='invented-host'
        await c.search(ANOMALY,plan,[ROW],0)
        assert 'host' not in captured[-1].url.params
        wide = dict(ANOMALY, feature_summary=dict(ANOMALY['feature_summary'], event_time_end='2020-01-03T00:00:00Z'))
        await c.search(wide,plan,[ROW],0)
        assert captured[-1].url.params['end']=='2020-01-01T23:59:30Z'
        await c.close()
    asyncio.run(run())

def test_missing_key(monkeypatch):
    monkeypatch.delenv('OPENAI_API_KEY',raising=False)
    with pytest.raises(ValueError,match='OPENAI_API_KEY'): OpenAILLM()

def test_openai_request_and_budget(monkeypatch):
    monkeypatch.setenv('OPENAI_API_KEY','test-only-not-real')
    captured=[]
    def handler(request):
        body=json.loads(request.content); captured.append(body)
        result={'lookback_seconds':60,'forward_seconds':0,'host':None,'service':None}
        return httpx.Response(200,json={'id':'resp_test','object':'response','created_at':0,'model':'test',
            'status':'completed','output':[{'type':'message','id':'msg_test','role':'assistant','status':'completed',
            'content':[{'type':'output_text','text':json.dumps(result),'annotations':[]}]}],
            'usage':{'input_tokens':100,'output_tokens':20,'total_tokens':120}})
    async def run():
        from openai import AsyncOpenAI
        llm=OpenAILLM(); await llm.close()
        llm.client=AsyncOpenAI(api_key='test-only-not-real',http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
        result=await llm.ask('Plan',{},SearchPlan)
        assert result.lookback_seconds==60
        assert captured[0]['store'] is False
        assert captured[0]['max_output_tokens']==2000
        assert captured[0]['text']['format']['type']=='json_schema'
        assert 'untrusted' in captured[0]['input'][0]['content']
        assert llm.usage['input_tokens']==100
        llm.calls=6
        with pytest.raises(RuntimeError,match='budget'): await llm.ask('Plan',{},SearchPlan)
        llm.calls=0; llm.budget=1
        with pytest.raises(RuntimeError,match='budget'): await llm.ask('Plan',{},SearchPlan)
        await llm.close()
    asyncio.run(run())

def test_connector_rejects_response_outside_requested_ids():
    def handler(request): return httpx.Response(200,json={'evidence':[ROW]})
    async def run():
        c=Connector('',httpx.AsyncClient(base_url='http://connector',transport=httpx.MockTransport(handler)))
        with pytest.raises(ValueError,match='unexpected_evidence_id'): await c.ids(['other'])
        await c.close()
    asyncio.run(run())

def test_langsmith_disabled():
    import os
    assert os.environ['LANGSMITH_TRACING']=='false'
    assert os.environ['LANGCHAIN_TRACING_V2']=='false'


def test_gemini_uses_selected_provider_and_structured_output(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    monkeypatch.setenv('GEMINI_API_KEY', 'test-only')
    monkeypatch.setenv('GEMINI_MODEL', 'gemini-test')

    async def run():
        llm = OpenAILLM('gemini')
        assert llm.client.base_url.host == 'generativelanguage.googleapis.com'
        parsed = SearchPlan(lookback_seconds=10, forward_seconds=0, host=None, service=None)
        fake = AsyncMock(return_value=SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(parsed=parsed))],
            usage=SimpleNamespace(prompt_tokens=12, completion_tokens=5),
        ))
        monkeypatch.setattr(llm.client.chat.completions, 'parse', fake)
        try:
            assert await llm.ask('Plan', {}, SearchPlan) == parsed
            assert fake.await_args.kwargs['model'] == 'gemini-test'
            assert fake.await_args.kwargs['response_format'] is SearchPlan
            assert llm.usage == {'input_tokens': 12, 'output_tokens': 5}
        finally:
            await llm.close()

    asyncio.run(run())
