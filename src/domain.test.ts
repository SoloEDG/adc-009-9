import {test} from 'node:test'
import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import {parseReport} from './domain'
const read=()=>JSON.parse(readFileSync('public/native-results.json','utf8'))
test('real native export has exact-once boundaries and comparable workload',()=>{const r=parseReport(read());assert.ok(r.stress.some(s=>s.tasks===0));assert.ok(r.stress.some(s=>s.tasks===1&&s.thieves===8));assert.ok(r.stress.every(s=>s.exactOnce));assert.equal(r.benchmarks.length,10);assert.equal(r.aba.staleCasAccepted,true);assert.equal(r.aba.versionedCasAccepted,false);assert.equal(r.scheduler.detail.length,2);assert.equal(r.scheduler.benchmarks.length,3);assert.ok(r.scheduler.detail.every(s=>s.exactOnce));assert.ok(r.scheduler.benchmarks.every(b=>b.samples.every(s=>s.exactOnce)))})
test('reject invented reclamation support',()=>{const r=read();r.aba.hazardPointers=true;assert.throws(()=>parseReport(r))})
test('reject lost task hidden behind success label',()=>{const r=read();r.stress[0].missing=1;assert.throws(()=>parseReport(r))})
test('reject scheduler output or accounting mismatch',()=>{const r=read();r.scheduler.detail[0].mismatches=1;assert.throws(()=>parseReport(r));const s=read();s.scheduler.detail[0].completedByWorker[0]++;assert.throws(()=>parseReport(s))})
