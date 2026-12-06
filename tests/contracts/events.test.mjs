import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import Ajv2020 from 'ajv/dist/2020.js';
import addFormats from 'ajv-formats';

const read = (path) => JSON.parse(readFileSync(new URL(path, import.meta.url)));
const ajv = new Ajv2020({ allErrors: true, strict: true });
addFormats(ajv);
const samples = {};
const validators = {};
for (const name of ['log', 'anomaly', 'investigation']) {
  const schema = read(`../../packages/contracts/v1/${name}.schema.json`);
  samples[name] = read(`../../packages/contracts/examples/${name}.json`);
  validators[name] = ajv.compile(schema);
  test(`${name}: example validates`, () => {
    assert.ok(validators[name](samples[name]), JSON.stringify(validators[name].errors));
  });
  test(`${name}: every required field is enforced`, () => {
    for (const field of schema.required) {
      const sample = structuredClone(samples[name]);
      delete sample[field];
      assert.equal(validators[name](sample), false, field);
    }
  });
  test(`${name}: rejects unknown fields and versions`, () => {
    assert.equal(validators[name]({ ...samples[name], label: 'anomaly' }), false);
    assert.equal(validators[name]({ ...samples[name], schema_version: '2.0.0' }), false);
  });
}
test('timestamps require real UTC dates', () => {
  for (const event_time of ['yesterday', '2026-02-30T00:00:00Z', '2026-11-25T01:00:00+01:00']) {
    assert.equal(validators.log({ ...samples.log, event_time }), false);
  }
});
test('anomaly requires source log references and bounded ratios', () => {
  assert.equal(validators.anomaly({ ...samples.anomaly, log_ids: [] }), false);
  assert.equal(validators.anomaly({ ...samples.anomaly, log_ids: ['a', 'a'] }), false);
  const sample = structuredClone(samples.anomaly);
  sample.feature_summary.error_ratio = 1.1;
  assert.equal(validators.anomaly(sample), false);
});
test('evidence requires provenance and exact excerpt fields', () => {
  for (const field of ['source_id', 'index', 'event_id', 'timestamp', 'excerpt']) {
    const sample = structuredClone(samples.investigation);
    delete sample.evidence[0][field];
    assert.equal(validators.investigation(sample), false, field);
  }
});
test('empty/inconclusive report cannot claim completion', () => {
  assert.equal(validators.investigation({ ...samples.investigation, status: 'completed' }), false);
});
test('completed report requires structured hypotheses and verification', () => {
  const sample = structuredClone(samples.investigation);
  sample.status = 'completed';
  sample.hypotheses = [{ hypothesis_id: 'h1', claim: 'Listener was unavailable.',
    evidence_ids: ['evidence-001'], confidence: 0.5,
    uncertainty: 'One record cannot establish the underlying cause.' }];
  sample.verification = { status: 'supported', checks: [{ hypothesis_id: 'h1',
    citation_valid: true, semantic_support: 'supported', summary: 'Schema fixture only.' }] };
  assert.ok(validators.investigation(sample), JSON.stringify(validators.investigation.errors));
});
test('OpenSearch mapping covers all log fields and rejects dynamic fields', () => {
  const mapping = read('../../infrastructure/opensearch/logs-template.json').template.mappings;
  const schema = read('../../packages/contracts/v1/log.schema.json');
  assert.deepEqual(Object.keys(mapping.properties).sort(), Object.keys(schema.properties).sort());
  assert.equal(mapping.dynamic, 'strict');
  assert.equal(mapping.properties.event_id.type, 'keyword');
  assert.equal(mapping.properties.ingested_at.type, 'date');
});
