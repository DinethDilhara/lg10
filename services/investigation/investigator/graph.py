import asyncio
import time
from langgraph.graph import StateGraph, START, END
from .contracts import validate
from .evidence import collect, SECRET
from .models import State, SearchPlan, Analysis, Verification

class Investigation:
    def __init__(self, store, investigation_id, llm, connector):
        self.store, self.id, self.llm, self.connector = store, investigation_id, llm, connector
        self.latest = None
        self.started = time.monotonic()
        graph = StateGraph(State)
        for name in ('supervisor', 'retrieval', 'analysis', 'verification'):
            graph.add_node(name, self.node(name))
        graph.add_edge(START, 'supervisor')
        graph.add_conditional_edges('supervisor', lambda s: s['route'], {'retrieval': 'retrieval', 'done': END})
        graph.add_edge('retrieval', 'analysis')
        graph.add_edge('analysis', 'verification')
        graph.add_edge('verification', 'supervisor')
        self.graph = graph.compile()

    def node(self, name):
        async def execute(state):
            self.latest = state
            self.store.event(self.id, name, 'started', f'{name} started')
            try:
                update = await getattr(self, name)(state)
            except BaseException as error:
                self.store.event(self.id, name, 'failed', f'{name} failed ({type(error).__name__}); details omitted to protect credentials')
                raise
            self.store.event(self.id, name, 'completed', update.pop('_summary', f'{name} completed'))
            state.update(update)
            state['execution_events'] = self.store.steps(self.id)
            self.latest = state
            return state
        return execute

    async def supervisor(self, s):
        if s['verification']['status'] == 'supported':
            return {'route': 'done', '_summary': 'All claims passed citation and semantic checks; causality remains uncertain'}
        if s['verification']['status'] == 'pending':
            return {'route': 'retrieval', '_summary': 'Retrieve anomaly IDs and bounded original-event-time context; maximum one retry'}
        if s['retry_count'] == 0:
            return {'route': 'retrieval', 'retry_count': 1, '_summary': 'Unsupported findings: widen evidence retrieval once'}
        return {'route': 'done', '_summary': 'Retry exhausted; return inconclusive findings'}

    async def retrieval(self, s):
        ids = s['anomaly']['log_ids']
        # Spread references over the full window when it exceeds connector limits.
        selected = ids if len(ids) <= 100 else [ids[i*(len(ids)-1)//99] for i in range(100)]
        seed = await self.connector.ids(selected)
        initial, excluded = collect(seed, s['anomaly']['source_id'])
        safe_ids = {r['event_id'] for r in initial}
        safe_seed = [r for r in seed if r['event_id'] in safe_ids]
        plan = await self.llm.ask(
            'Choose one bounded contextual search. Look back up to 300 seconds and forward up to 60. '
            'Filters must be null or one of the allowed values. Prefer broad context to find upstream causes.',
            {'evidence': initial, 'retry': s['retry_count'],
             'allowed_hosts': sorted({r['log']['host'] for r in safe_seed}),
             'allowed_services': sorted({r['log']['service'] for r in safe_seed})}, SearchPlan)
        rows, truncated = await self.connector.search(s['anomaly'], plan, safe_seed, s['retry_count'])
        # Context first on retry allows evidence omitted by the first context budget to enter.
        combined = rows + seed if s['retry_count'] else seed + rows
        evidence, excluded = collect(combined, s['anomaly']['source_id'])
        return {'evidence': evidence, 'plan': plan.model_dump(),
                '_summary': f'Retrieved {len(evidence)} usable records; excluded {excluded}; search truncated={truncated}; missing seed IDs={len(selected)-len(seed)}'}

    async def analysis(self, s):
        result = await self.llm.ask(
            'Produce up to three plausible root-cause hypotheses, distinguishing downstream symptoms. '
            'Each citation must use a supplied evidence_id and copy its entire excerpt EXACTLY. '
            'Use unique hypothesis IDs, explicit uncertainty and calibrated confidence. '
            'Return no hypotheses when evidence is insufficient.',
            {'evidence': s['evidence'], 'previous_checks': s['verification']['checks']}, Analysis)
        hypotheses = [h.model_dump() for h in result.hypotheses]
        if len({h['hypothesis_id'] for h in hypotheses}) != len(hypotheses):
            raise ValueError('duplicate_hypothesis_ids')
        if SECRET.search(str(hypotheses)):
            raise ValueError('sensitive_model_output')
        return {'hypotheses': hypotheses, '_summary': f'Proposed {len(hypotheses)} hypotheses for independent verification'}

    async def verification(self, s):
        lookup = {e['evidence_id']: e for e in s['evidence']}
        valid = {}
        for h in s['hypotheses']:
            citations = h['citations']
            valid[h['hypothesis_id']] = bool(citations) and len({c['evidence_id'] for c in citations}) == len(citations) and all(
                c['evidence_id'] in lookup and c['excerpt'] == lookup[c['evidence_id']]['excerpt'] for c in citations)
        if not s['hypotheses']:
            return {'verification': {'status': 'inconclusive', 'checks': []}}
        result = await self.llm.ask(
            'Independently assess EACH hypothesis against ONLY its cited retrieved evidence. '
            'Do not endorse a claim merely because the citations exist. Check event order, causal '
            'overstatement, alternative causes and uncertainty. supported means a qualified hypothesis '
            'is supported, not that causality is proven. Return exactly one assessment per hypothesis ID.',
            {'hypotheses': s['hypotheses'], 'evidence': s['evidence'], 'citation_valid': valid}, Verification)
        assessments = {c.hypothesis_id: c for c in result.checks}
        if len(assessments) != len(result.checks) or set(assessments) != set(valid):
            raise ValueError('verification_coverage_mismatch')
        if SECRET.search(result.model_dump_json()):
            raise ValueError('sensitive_model_output')
        checks = [dict(assessments[key].model_dump(), citation_valid=value) for key, value in valid.items()]
        supported = all(c['citation_valid'] and c['semantic_support'] == 'supported' for c in checks)
        return {'verification': {'status': 'supported' if supported else 'unsupported', 'checks': checks},
                '_summary': f'Checked {len(checks)} claims; all supported={supported}'}

    async def run(self, anomaly):
        validate('anomaly', anomaly)
        state = State(anomaly=anomaly, evidence=[], hypotheses=[], verification={'status':'pending', 'checks':[]},
                      retry_count=0, execution_events=[], plan={}, route='retrieval', final_report={})
        self.latest = state
        failed = False
        try:
            async with asyncio.timeout(120):
                state = await self.graph.ainvoke(state, config={'recursion_limit': 16, 'callbacks': []})
        except Exception:
            failed, state = True, self.latest
        checks = state['verification']['checks']
        approved = {c['hypothesis_id'] for c in checks if c['citation_valid'] and c['semantic_support'] == 'supported'}
        hypotheses = [{k: v for k, v in h.items() if k != 'citations'} | {'evidence_ids': [c['evidence_id'] for c in h['citations']]}
                      for h in state['hypotheses'] if h['hypothesis_id'] in approved and not failed]
        report = {'schema_version':'1.0.0', 'investigation_id':self.id, 'anomaly_id':anomaly['anomaly_id'],
                  'status':'failed' if failed else ('completed' if state['verification']['status']=='supported' else 'inconclusive'),
                  'hypotheses':hypotheses, 'evidence':state['evidence'],
                  'verification': {'status':'failed', 'checks':checks} if failed else state['verification'],
                  'agent_steps':self.store.steps(self.id), 'duration_ms':int((time.monotonic()-self.started)*1000)}
        if report['status'] == 'inconclusive':
            report['verification']['status'] = 'inconclusive'
        validate('investigation', report)
        self.store.finish(report, {'model': self.llm.model, 'calls': self.llm.calls, 'usage': self.llm.usage})
        state['final_report'] = report
        return report
