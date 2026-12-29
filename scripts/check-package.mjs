import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { checkStatic } from './check-static.mjs';

const root = fileURLToPath(new URL('../',import.meta.url));
const manifest = JSON.parse(await readFile(join(root,'package.json'),'utf8'));
const dir = await mkdtemp(join(tmpdir(),'subscription-pack-'));
try {
  const app = join(dir,'consumer');
  await mkdir(app);
  await writeFile(join(app,'package.json'),'{"name":"fixture-consumer","private":true,"type":"module"}');
  await writeFile(join(dir,'user.npmrc'),'');
  await writeFile(join(dir,'global.npmrc'),'');
  const env = {PATH:process.env.PATH,HOME:dir,npm_config_offline:'true',npm_config_ignore_scripts:'true',
    npm_config_audit:'false',npm_config_fund:'false',npm_config_cache:join(dir,'cache'),
    npm_config_userconfig:join(dir,'user.npmrc'),npm_config_globalconfig:join(dir,'global.npmrc')};
  const run = (command,args,cwd) => execFileSync(command,args,{cwd,env,encoding:'utf8',timeout:60000});
  const [tar] = JSON.parse(run('npm',['pack','--json','--pack-destination',dir],root));
  const actual = tar.files.map(f => f.path).sort();
  const expected = [...manifest.files,'LICENSE','README.md','package.json'].sort();
  assert.ok(actual.length === expected.length && actual.every((path,i) => path === expected[i]),
    'packed inventory differs from manifest');
  assert.equal(manifest.license,'MIT');
  assert.equal(manifest.private,true);
  assert.equal(Object.keys(manifest.dependencies ?? {}).length,0);
  assert.equal(tar.bundled.length,0);
  run('npm',['install','--no-save','--no-package-lock',join(dir,tar.filename)],app);
  const installed = join(app,'node_modules','agent-event-runtime');
  checkStatic(installed,'package');
  // Compare bytes before executing any installed code, including the checker itself.
  for (const file of actual) {
    const bytes = await readFile(join(installed,file));
    assert.ok(bytes.equals(await readFile(join(root,file))), 'installed bytes differ from source');
  }
  const recovery = JSON.parse(run(process.execPath,[join(installed,'examples','recovery.mjs')],app));
  assert.deepEqual(recovery, {
    baseline:0,events:1,consumerExit:75,deliveryAttempts:2,receipt:'duplicate',
    acknowledged:1,handlerAttempts:2,effects:1,pending:0,
  });
  run(process.execPath,['--input-type=module','-e',`
    import assert from 'node:assert/strict';
    import {SubscriptionStore,SubscriptionRuntime,Inbox} from 'agent-event-runtime';
    import {normalizeConfig,normalizePatch,configSummary} from 'agent-event-runtime/configuration';
    import {validatePredicate} from 'agent-event-runtime/sdk';
    import {EventEngine,EventStore,dispatcher,observationSource,validatePredicate as validateEventsPredicate} from 'agent-event-runtime/events-mcp';
    assert.equal(validatePredicate,validateEventsPredicate);
    for(const fn of [EventEngine,EventStore,dispatcher,observationSource]) assert.equal(typeof fn,'function');
    import {syntheticSource,createWebhookSource} from 'agent-event-runtime/sources';
    import {createWebhookSource as rootWebhookSource} from 'agent-event-runtime';
    assert.equal(typeof createWebhookSource,'function');
    assert.equal(rootWebhookSource,createWebhookSource);
    import {serveStdio} from 'agent-event-runtime/mcp';
    import {deliverOnce} from 'agent-event-runtime/delivery';
    for (const fn of [SubscriptionStore,SubscriptionRuntime,Inbox,syntheticSource,serveStdio,deliverOnce]) assert.equal(typeof fn,'function');
    assert.equal(configSummary(normalizeConfig({version:1,mode:'changes',source_id:'fixture',consumer_id:'worker'})).version,1);
    assert.deepEqual(normalizePatch({version:1,delivery:{enabled:false}}).delivery,{enabled:false});
    assert.deepEqual(validatePredicate({path:'',equals:true}),{path:'',equals:true});
  `],app);
  const executable = join(app,'node_modules','.bin','agent-subscription');
  const init = JSON.parse(run(executable,['init',join(dir,'state')],app));
  assert.equal(init.state,'initialized');
  const service = join(app,'node_modules','.bin','agent-subscription-service');
  const usage = spawnSync(service,[],{cwd:app,env,encoding:'utf8',timeout:10000});
  assert.match(usage.stderr,/Usage: agent-subscription-service/);
  const idle = spawnSync(executable,['health',join(dir,'state')],{cwd:app,env,encoding:'utf8',timeout:10000});
  assert.equal(idle.status,1);
  assert.equal(JSON.parse(idle.stdout).healthy,false);
  const input = [
    {jsonrpc:'2.0',id:1,method:'initialize',params:{protocolVersion:'2025-11-25',capabilities:{},clientInfo:{name:'fixture',version:'1'}}},
    {jsonrpc:'2.0',method:'notifications/initialized'},
    {jsonrpc:'2.0',id:2,method:'tools/list',params:{}},
  ].map(message => JSON.stringify(message)).join('\n') + '\n';
  const replies = execFileSync(process.execPath,[join(installed,'bin','subscription.mjs'),'serve',join(dir,'state')],
    {cwd:app,env,input,encoding:'utf8',timeout:15000}).trim().split('\n').map(line => JSON.parse(line));
  const initialized = replies.find(message => message.id === 1).result;
  assert.equal(initialized.protocolVersion,'2025-11-25');
  assert.deepEqual(initialized.serverInfo,{name:'agent-event-runtime',version:manifest.version});
  const tools = replies.find(message => message.id === 2).result.tools.map(tool => tool.name);
  for (const name of ['subscribe_ready','subscribe_changes','subscribe_events','check_now']) assert.ok(tools.includes(name));
  const events = JSON.parse(run(process.execPath,['src/events-mcp/demo.mjs'],installed));
  assert.deepEqual(events,{baseline:0,restarted:true,deliveries:1,acknowledged:1,classification:'suppressed'});
  const demo = JSON.parse(run(process.execPath,['examples/demo.mjs'],installed));
  assert.equal(typeof demo.subscription_id,'string');
  assert.deepEqual([demo.sequence,demo.accepted,demo.processed],[1,1,1]);
  console.log(JSON.stringify({package:manifest.name,files:actual.length,integrity:tar.integrity,
    install:'offline',recovery,accepted:demo.accepted,processed:demo.processed}));
} finally {
  await rm(dir,{recursive:true,force:true});
}
