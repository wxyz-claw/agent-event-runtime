import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {createHash} from 'node:crypto';
import {lstatSync,mkdirSync,mkdtempSync,readFileSync,readdirSync,rmSync,writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {fileURLToPath} from 'node:url';

const root=fileURLToPath(new URL('../src/events-mcp/',import.meta.url));
const read=(dir,name)=>readFileSync(join(dir,name));
const manifest=JSON.parse(read(root,'package.json'));
const files=[...manifest.files,'LICENSE','README.md','package.json'].sort();
assert.equal(manifest.name,'events-mcp-core');
assert.equal(manifest.private,true);
assert.deepEqual(Object.keys(manifest.dependencies??{}),[]);
assert.equal(new Set(files).size,files.length);
const forbidden=/\bwhsec_[A-Za-z0-9+/]{24,}|https?:\/\/[^\s/]+@/i;
for(const key of ['devDependencies','optionalDependencies','peerDependencies','bundledDependencies','bundleDependencies']){
  assert.deepEqual(Object.keys(manifest[key]??{}),[]);
}
function inventory(dir,prefix=''){
  assert.ok(lstatSync(dir).isDirectory());
  return readdirSync(dir).flatMap(name=>{
    const path=join(dir,name),info=lstatSync(path);
    if(info.isDirectory())return inventory(path,prefix+name+'/');
    assert.ok(info.isFile() && info.size<=1024*1024,'unsupported core entry');
    return [prefix+name];
  }).sort();
}
assert.deepEqual(inventory(root),files);
const hash=createHash('sha256');
const decoder=new TextDecoder('utf8',{fatal:true});
for(const file of files){
  assert.match(file,/^(?:package\.json|README\.md|LICENSE|(?:test\/)?[a-z][a-z.-]*\.mjs)$/);
  const bytes=read(root,file),text=decoder.decode(bytes);
  assert.ok(!forbidden.test(file+'\n'+text) && !text.includes('\0'),'private data or host reference in core');
  hash.update(file+'\0'+bytes.length+'\0').update(bytes);
  if(!file.endsWith('.mjs'))continue;
  assert.doesNotMatch(text,/\b(?:import|require)\s*\(/,'dynamic loading is outside the portable host');
  for(const [,specifier] of text.matchAll(/\b(?:from|import)\s*['"]([^'"]+)['"]/g)){
    if(specifier.startsWith('node:'))continue;
    const prefix=file.startsWith('test/')?'../':'./';
    assert.ok(specifier.startsWith(prefix)&&files.includes(specifier.slice(prefix.length)),'import outside core');
  }
}
const digest=hash.digest('hex');
if(process.argv.includes('--lint')){
  console.log(JSON.stringify({files:files.length,sha256:digest}));
  process.exit(0);
}
const scratch=mkdtempSync(join(tmpdir(),'isolated-events-package-'));
try{
  const app=join(scratch,'consumer');mkdirSync(app);
  writeFileSync(join(app,'package.json'),'{"name":"synthetic-consumer","private":true,"type":"module"}');
  const env={PATH:process.env.PATH,HOME:scratch,npm_config_cache:join(scratch,'cache'),npm_config_offline:'true',
    npm_config_audit:'false',npm_config_fund:'false',npm_config_ignore_scripts:'true'};
  const run=(cwd,cmd,args)=>execFileSync(cmd,args,{cwd,env,encoding:'utf8',timeout:60000});
  const [archive]=JSON.parse(run(root,'npm',['pack','--json','--pack-destination',scratch]));
  assert.deepEqual(archive.files.map(f=>f.path).sort(),files);
  run(app,'npm',['install','--no-save','--no-package-lock',join(scratch,archive.filename)]);
  const installed=join(app,'node_modules',manifest.name);
  assert.deepEqual(inventory(installed),files);
  for(const file of files)assert.ok(read(installed,file).equals(read(root,file)),'installed file mismatch');
  run(app,process.execPath,['--input-type=module','-e',"import {EventEngine,dispatcher,observationSource} from 'events-mcp-core';"]);
  const output=run(installed,process.execPath,['--test','--test-reporter=tap',...files.filter(f=>f.endsWith('.test.mjs'))]);
  const demo=JSON.parse(run(installed,process.execPath,['demo.mjs']));
  assert.deepEqual(demo,{baseline:0,restarted:true,deliveries:1,acknowledged:1,classification:'suppressed'});
  const passed=Number(output.match(/^# pass (\d+)$/m)?.[1]);
  assert.ok(passed>=32);
  for(const status of ['skipped','todo','cancelled'])assert.ok(output.includes('# '+status+' 0\n'));
  console.log(JSON.stringify({files:files.length,sha256:digest,install:'offline',passed,demo}));
}finally{rmSync(scratch,{recursive:true,force:true});}
