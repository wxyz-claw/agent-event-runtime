import test from 'node:test';
import assert from 'node:assert/strict';
import {checkCases} from '../scripts/events-reporter.mjs';

test('a missing regression cannot be replaced by a new sibling or an identically named test elsewhere',()=>{
 const required={'one.test.mjs':['first','second']};
 const results=new Map([['one.test.mjs',new Set(['first','third'])],['other.test.mjs',new Set(['second'])]]);
 assert.throws(()=>checkCases(required,results),/Missing successful/);
 assert.throws(()=>checkCases({},results),/Empty Events/);
 assert.throws(()=>checkCases({'one.test.mjs':['first','first']},results),/Invalid case/);
 results.get('one.test.mjs').add('second');
 checkCases(required,results);
});

test('the reviewed inventory covers every Events test file',async()=>{
 const {readFileSync,readdirSync}=await import('node:fs');
 const root=new URL('../',import.meta.url);
 const expected=JSON.parse(readFileSync(new URL('regressions/events/cases.json',root)));
 const files=['regressions/events/','src/events-mcp/test/'].flatMap(dir=>
  readdirSync(new URL(dir,root)).filter(file=>file.endsWith('.test.mjs')).map(file=>dir+file));
 assert.deepEqual(Object.keys(expected).sort(),files.sort());
});
