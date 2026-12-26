import {EventStore} from '../../src/events-mcp/store.mjs';
import {EventEngine} from '../../src/events-mcp/engine.mjs';
import {SourceRetryControl} from '../../src/events-mcp/source-retry.mjs';
import {syntheticSource} from './helpers.mjs';
const [root,time]=process.argv.slice(2),now=()=>Number(time),store=new EventStore(root);
const source=syntheticSource({startedAt:store.state.session.startedAt,now});
source.snapshot=async()=>{process.send('snapshot_entered');return new Promise(()=>{});};
const engine=new EventEngine({store,owner:'fixture-owner',sources:[source],now,maxTtlMs:7200000,sessionMs:7200000});
await new SourceRetryControl(engine).process();
