import {readFileSync} from 'node:fs';
import {relative,sep} from 'node:path';
import {fileURLToPath} from 'node:url';

const root=fileURLToPath(new URL('../',import.meta.url));

export function checkCases(expected,passed){
  if(!Object.keys(expected).length)throw Error('Empty Events regression inventory');
  for(const [file,names] of Object.entries(expected)){
    if(!Array.isArray(names)||!names.length||new Set(names).size!==names.length)throw Error('Invalid case list for '+file);
    const actual=passed.get(file)??new Set();
    for(const name of names){
      if(!actual.has(name))throw Error('Missing successful Events regression in '+file+' — '+name);
    }
  }
}

// Consume structured node:test results. Log text, an empty suite and successful
// cases in a different file cannot satisfy a required test.
export default async function* eventsReporter(stream){
  const expected=JSON.parse(readFileSync(new URL('../regressions/events/cases.json',import.meta.url)));
  const passed=new Map();
  for await(const {type,data} of stream){
    if(type!=='test:pass'||!data.file)continue;
    const file=relative(root,data.file).split(sep).join('/');
    if(!Object.hasOwn(expected,file))continue;
    if(data.skip!==undefined||data.todo!==undefined)throw Error('Skipped Events regression in '+file);
    if(!passed.has(file))passed.set(file,new Set());
    const names=passed.get(file);
    if(names.has(data.name))throw Error('Duplicate Events regression name in '+file);
    names.add(data.name);
  }
  for(const [file,names] of passed){
    const reviewed=new Set(expected[file]);
    for(const name of names)if(!reviewed.has(name))throw Error('Unlisted Events regression in '+file+' — '+name);
  }
  checkCases(expected,passed);
  yield 'Verified '+Object.values(expected).flat().length+' named Events cases across '+Object.keys(expected).length+' files.\n';
}
