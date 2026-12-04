import asyncio
import copy
import hashlib
import pytest
from investigator.graph import Investigation
from investigator.models import SearchPlan, Analysis, Verification
from investigator.evidence import collect

TIME = '2020-01-01T00:00:00Z'
ANOMALY = {'schema_version':'1.0.0','anomaly_id':'alert-1','source_id':'demo','window_start':TIME,
           'window_end':'2020-01-01T00:00:10Z','score':0.8,'model_version':'test-model',
           'feature_summary':{'event_count':1,'error_count':1,'error_ratio':1,'unique_message_count':1,
                              'event_time_start':TIME,'event_time_end':TIME},'log_ids':['log-1']}
LOG = {'schema_version':'1.0.0','event_id':'log-1','source_id':'demo','event_time':TIME,'ingested_at':TIME,
       'host':'db-1','service':'database','severity':'ERROR','message':'database unavailable'}
ROW = {'source_id':'demo','index':'logs-v1','event_id':'log-1','timestamp':TIME,'excerpt':LOG['message'],'log':LOG}

class MemoryStore:
    def __init__(self): self.events, self.reports = [], []
    def event(self, iid, agent, status, summary):
        self.events.append({'execution_event_id':f'event-{len(self.events)}','sequence':len(self.events),
                            'agent':agent,'status':status,'occurred_at':TIME,'summary':summary})
    def steps(self, iid): return copy.deepcopy(self.events)
    def finish(self, report, metadata): self.reports.append(report)

class FakeConnector:
    async def ids(self, ids): return [copy.deepcopy(ROW)]
    async def search(self, *args): return [copy.deepcopy(ROW)], False

class ScriptedLLM:
    """Test-only scripted responses, never a runtime fallback."""
    model = 'test-only'
    usage = {'input_tokens':0,'output_tokens':0}
    def __init__(self, mode='supported'): self.mode, self.calls = mode, 0
    async def ask(self, task, payload, output_type):
        self.calls += 1
        if self.mode == 'error': raise TimeoutError('test')
        if output_type is SearchPlan:
            return SearchPlan(lookback_seconds=60,forward_seconds=10,host=None,service=None)
        if output_type is Analysis:
            e = payload['evidence'][0]
            return Analysis.model_validate({'hypotheses':[{'hypothesis_id':'h1','claim':'Database outage may explain failures',
                'citations':[{'evidence_id':'invented' if self.mode=='invented' else e['evidence_id'],
                              'excerpt':'altered' if self.mode=='altered' else e['excerpt']}],
                'confidence':0.6,'uncertainty':'Underlying database failure is unknown'}]})
        return Verification.model_validate({'checks':[{'hypothesis_id':'h1',
            'semantic_support':'uncertain' if self.mode=='uncertain' else 'supported', 'summary':'Test assessment'}]})

@pytest.mark.parametrize('mode,status,calls', [('supported','completed',3),('invented','inconclusive',6),
                                              ('altered','inconclusive',6),('uncertain','inconclusive',6),('error','failed',1)])
def test_graph(mode,status,calls):
    store, llm = MemoryStore(), ScriptedLLM(mode)
    report = asyncio.run(Investigation(store,'investigation-test',llm,FakeConnector()).run(ANOMALY))
    assert report['status'] == status
    assert llm.calls == calls
    assert len(store.reports) == 1
    if status != 'completed': assert report['hypotheses'] == []
    if mode in ('invented','altered'):
        assert report['verification']['checks'][0]['citation_valid'] is False
    assert any(e['agent']=='supervisor' for e in report['agent_steps'])
    if mode=='error': assert any(e['status']=='failed' for e in report['agent_steps'])

def test_provenance_dedup_and_secrets():
    evidence, excluded = collect([ROW,ROW], 'demo')
    assert len(evidence)==1 and excluded==0
    bad=copy.deepcopy(ROW); bad['excerpt']='invented'
    with pytest.raises(ValueError): collect([bad], 'demo')
    with pytest.raises(ValueError): collect([ROW], 'other-source')
    secret=copy.deepcopy(ROW); secret['excerpt']=secret['log']['message']='password=do-not-send'
    assert collect([secret], 'demo') == ([],1)

def test_conflicting_records():
    bad=copy.deepcopy(ROW); bad['log']['message']=bad['excerpt']='different'
    with pytest.raises(ValueError): collect([ROW,bad], 'demo')

def test_verifier_missing_assessment_fails_closed():
    class MissingVerifier(ScriptedLLM):
        async def ask(self, task, payload, output_type):
            if output_type is Verification:
                self.calls += 1
                return Verification(checks=[])
            return await super().ask(task,payload,output_type)
    store=MemoryStore()
    report=asyncio.run(Investigation(store,'investigation-test',MissingVerifier(),FakeConnector()).run(ANOMALY))
    assert report['status']=='failed' and report['hypotheses']==[]
    assert report['agent_steps'][-1]['agent']=='verification'
    assert report['agent_steps'][-1]['status']=='failed'

def test_no_hypotheses_retries_once_then_inconclusive():
    class EmptyAnalysis(ScriptedLLM):
        async def ask(self, task, payload, output_type):
            if output_type is Analysis:
                self.calls += 1
                return Analysis(hypotheses=[])
            return await super().ask(task,payload,output_type)
    store,llm=MemoryStore(),EmptyAnalysis()
    report=asyncio.run(Investigation(store,'investigation-test',llm,FakeConnector()).run(ANOMALY))
    assert report['status']=='inconclusive' and llm.calls==4

def test_evidence_budget_prioritizes_errors_and_keeps_excerpts_exact():
    rows=[]
    for i in range(150):
        row=copy.deepcopy(ROW)
        row['event_id']=row['log']['event_id']=f'log-{i:03}'
        row['log']['severity']='INFO'
        row['excerpt']=row['log']['message']='routine '+('x'*500)
        rows.append(row)
    rows.append(ROW)
    result,excluded=collect(rows,'demo')
    assert excluded>0 and result[0]['event_id']=='log-1'
    assert result[0]['excerpt']==ROW['excerpt']

def test_graph_timeout_persists_failure(monkeypatch):
    from investigator import graph
    original_timeout=asyncio.timeout
    monkeypatch.setattr(graph.asyncio,'timeout',lambda seconds: original_timeout(0.01))
    class SlowLLM(ScriptedLLM):
        async def ask(self,*args):
            await asyncio.sleep(1)
    store=MemoryStore()
    report=asyncio.run(Investigation(store,'investigation-test',SlowLLM(),FakeConnector()).run(ANOMALY))
    assert report['status']=='failed'
    assert report['agent_steps'][-1]['status']=='failed'
