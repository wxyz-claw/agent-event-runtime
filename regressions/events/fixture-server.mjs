// Only this child fixture injects the loopback transport and clock.
import {request} from 'node:http';
import {EventStore} from '../../src/events-mcp/store.mjs';
import {EventEngine} from '../../src/events-mcp/engine.mjs';
import {syntheticSource} from './helpers.mjs';
import {dispatcher,serveStdio} from '../../src/events-mcp/protocol.mjs';
const [directory,portArg,timeArg]=process.argv.slice(2),port=Number(portArg);let clock=Number(timeArg),rows=[];
if(!Number.isSafeInteger(port) || port<1 || port>65535 || !Number.isSafeInteger(clock))throw new Error('invalid_fixture_parameters');
const store=new EventStore(directory),source=syntheticSource({startedAt:store.state.session?.startedAt??clock,now:()=>clock,observe:scope=>scope==='alpha'?rows:[]});
const post=(_url,headers,body)=>new Promise((resolve,reject)=>{
  const req=request({hostname:'127.0.0.1',port,path:'/',method:'POST',headers},res=>{let body='';res.on('data',chunk=>{body+=chunk;});res.on('end',()=>resolve({ok:res.statusCode>=200 && res.statusCode<300,status:res.statusCode,body}));});req.on('error',reject);req.setTimeout(3000,()=>req.destroy(new Error('fixture timeout')));req.end(body);
});
const engine=new EventEngine({store,sources:[source],owner:'fixture-owner',post,now:()=>clock});
const regular=dispatcher(engine);let detach;
detach=serveStdio({dispatch:async(method,params,context)=>{
  if(method==='fixture/set'){rows=params.records;return{resultType:'complete'};}
  if(method==='fixture/clock'){clock=params.time;return{resultType:'complete'};}
  if(method==='fixture/tick'){await engine.tick();return{resultType:'complete'};}
  if(method==='fixture/close'){setImmediate(()=>{detach();store.close();process.stdin.destroy();});return{resultType:'complete'};}
  return regular(method,params,context);
}});
