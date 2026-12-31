import {EventError} from './webhook.mjs';
import {currentCatalog} from './engine.mjs';
import {StringDecoder} from 'node:string_decoder';

export const STATUS_TOOL=Object.freeze({name:'events_status',description:'Read source counts and categorized delivery/coverage health. No keys, callback URLs, record IDs, bodies or version hashes.',inputSchema:{type:'object',properties:{},additionalProperties:false},annotations:{readOnlyHint:true,destructiveHint:false,openWorldHint:false}});

export function defaultEngineBackend(engine=null){
 return{id:'default',enabled:()=>engine?engine.status().enabled:false,
  list:()=>engine?engine.list():{events:[]},accepts:()=>true,
  subscribe:(params,context)=>{if(!engine)throw new EventError(-32014,'events_disabled');return engine.subscribe(params,context);},
  unsubscribe:params=>{if(!engine)throw new EventError(-32014,'events_disabled');return engine.unsubscribe(params);},tools:[],
  unavailable:error=>error instanceof EventError&&error.code===-32015&&error.data?.reason==='source_unavailable',gap:'default_backend_unavailable'};
}

export async function listBackendEvents(backends){
 const inputs=backends.filter(backend=>backend.list);
 const settled=await Promise.allSettled(inputs.map(backend=>Promise.resolve().then(backend.list)));
 const results=settled.map(result=>{
  if(result.status==='rejected')return result;
  try{return{status:'fulfilled',value:currentCatalog(result.value)};}
  catch(reason){return{status:'rejected',reason,priorGaps:result.value?._meta?.source_catalog_gaps};}
 });
 for(let index=0;index<results.length;index++)if(results[index].status==='rejected'&&!inputs[index].unavailable(results[index].reason))throw results[index].reason;
 if(results.every(result=>result.status==='rejected'))throw results[0].reason;
 const gaps=[...backends.filter(backend=>!backend.list).map(backend=>backend.gap),...results.flatMap((result,index)=>result.status==='rejected'?[...(result.priorGaps??[]),inputs[index].gap]:result.value?._meta?.source_catalog_gaps??[])];
 return{events:results.flatMap(result=>result.status==='fulfilled'?result.value.events:[]),...(gaps.length?{_meta:{source_catalog_gaps:gaps}}:{})};
}

export function dispatcher(engine=null,{statusTool=STATUS_TOOL,sourceTools=[],readDeliveries,deliveryDefinition,dispositions,dispositionTools=[],callDispositionTool,readAttempts,backends=[defaultEngineBackend(engine)]}={}){
 const backendTools=backends.flatMap(backend=>backend.tools??[]);
 const definitions=[statusTool,...sourceTools.map(tool=>tool.definition),...(readDeliveries&&deliveryDefinition?[deliveryDefinition]:[]),...(dispositions?dispositionTools:[]),...backendTools.map(tool=>tool.definition)];
 if(new Set(definitions.map(tool=>tool.name)).size!==definitions.length)throw new Error('duplicate_integration_tool');
 const execute=async(method,params,context)=>{
  if(method==='server/discover'){
   const enabled=[...backends.slice(1),backends[0]].some(backend=>backend.enabled());
   return{supportedVersions:['2026-07-28'],ttlMs:0,cacheScope:'private',_meta:{'io.modelcontextprotocol/serverInfo':{name:'mcp-event-service',version:'0.1.0'}},capabilities:{tools:{},...(enabled?{events:{}}:{})}};
  }
  if(method==='ping')return{};
  if(method==='tools/list')return{tools:definitions,ttlMs:0,cacheScope:'private'};
  if(method==='tools/call'){
   const args=params.arguments??{};
   if(dispositions&&dispositionTools.some(tool=>tool.name===params.name))return{content:[{type:'text',text:JSON.stringify(callDispositionTool(dispositions,params.name,args))}]};
   const backendTool=backendTools.find(tool=>tool.definition.name===params.name);
   if(backendTool)return{content:[{type:'text',text:JSON.stringify(await backendTool.call(args,context))}]};
   const sourceTool=sourceTools.find(tool=>tool.definition.name===params.name);
   if(sourceTool)return{content:[{type:'text',text:JSON.stringify(await sourceTool.call(args,context))}]};
   if(params.name==='events_read_deliveries'&&readDeliveries)return{content:[{type:'text',text:JSON.stringify(await readDeliveries(args,context))}]};
   if(params.name!=='events_status'||typeof args!=='object'||Array.isArray(args)||Object.keys(args).length)throw new EventError(-32602,'invalid_tool_arguments');
   let delivered_reads;try{delivered_reads=readAttempts?.status();}catch{}
   return{content:[{type:'text',text:JSON.stringify(engine?{...engine.status(),...(delivered_reads?{delivered_reads}:{})}:{enabled:false,sources:[]})}]};
  }
  if(method==='events/list'){
   if(params.cursor!=null)throw new EventError(-32602,'invalid_cursor');
   if(backends.length===1)return backends[0].list();
   return listBackendEvents(backends);
  }
  if(['events/subscribe','events/unsubscribe'].includes(method)){
   const backend=[...backends.slice(1),backends[0]].find(candidate=>candidate.accepts(params.name));
   return method==='events/subscribe'?backend.subscribe(params,context):backend.unsubscribe(params);
  }
  throw new EventError(-32601,'method_not_found');
 };
 return async(method,params={},context={})=>{
  const meta=params._meta,version=meta?.['io.modelcontextprotocol/protocolVersion'],capabilities=meta?.['io.modelcontextprotocol/clientCapabilities'];
  if(!meta||typeof version!=='string'||version.length>128||!capabilities||typeof capabilities!=='object'||Array.isArray(capabilities))throw new EventError(-32602,'required_request_metadata_missing');
  if(version!=='2026-07-28'){
   const error=new EventError(-32022,'unsupported_protocol_version');error.data={supported:['2026-07-28'],requested:version};throw error;
  }
  return{resultType:'complete',...await execute(method,params,context)};
 };
}

export function serveStdio({dispatch=dispatcher(),input=process.stdin,output=process.stdout}={}){
 let buffer='',failed=false;const pending=new Map(),decoder=new StringDecoder('utf8');
 const write=value=>output.write(JSON.stringify(value)+'\n');
 const handle=async line=>{
  let message;
  try{message=JSON.parse(line);}catch{write({jsonrpc:'2.0',id:null,error:{code:-32700,message:'parse_error'}});return;}
  const validId=typeof message?.id==='number'&&Number.isSafeInteger(message.id)||typeof message?.id==='string'&&message.id.length<=128;
  const notification=message?.id===undefined;
  if(!message||Array.isArray(message)||message.jsonrpc!=='2.0'||typeof message.method!=='string'||(!validId&&!notification)||(message.params!==undefined&&(!message.params||typeof message.params!=='object'||Array.isArray(message.params)))){
   write({jsonrpc:'2.0',id:null,error:{code:-32600,message:'invalid_request'}});return;
  }
  if(notification){if(message.method==='notifications/cancelled')pending.get(message.params?.requestId)?.abort();return;}
  if(pending.size>=50||pending.has(message.id)){write({jsonrpc:'2.0',id:message.id,error:{code:-32600,message:'request_limit_or_duplicate_id'}});return;}
  const controller=new AbortController();pending.set(message.id,controller);
  try{const result=await dispatch(message.method,message.params??{},{signal:controller.signal});if(!controller.signal.aborted)write({jsonrpc:'2.0',id:message.id,result});}
  catch(error){const safe=error instanceof EventError;if(!controller.signal.aborted)write({jsonrpc:'2.0',id:message.id,error:{code:safe?error.code:-32603,message:safe?error.message:'operation_failed',...(safe?{data:error.data}:{})}});}
  finally{pending.delete(message.id);}
 };
 const receive=chunk=>{
  if(failed)return;
  buffer+=decoder.write(chunk);
  if(Buffer.byteLength(buffer)>262144){failed=true;buffer='';write({jsonrpc:'2.0',id:null,error:{code:-32600,message:'request_too_large'}});input.destroy();return;}
  let index;while((index=buffer.indexOf('\n'))>=0){const line=buffer.slice(0,index);buffer=buffer.slice(index+1);if(line.trim())void handle(line);}
 };
 input.on('data',receive);
 return()=>{input.off('data',receive);buffer='';for(const c of pending.values())c.abort();pending.clear();};
}
