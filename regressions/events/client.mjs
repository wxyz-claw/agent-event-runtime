import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {fileURLToPath} from 'node:url';
export const META={'io.modelcontextprotocol/protocolVersion':'2026-07-28','io.modelcontextprotocol/clientCapabilities':{}};
export function fixtureClient({directory,port,time}){
  const child=spawn(process.execPath,[fileURLToPath(new URL('./fixture-server.mjs',import.meta.url)),directory,String(port),String(time)],{env:{PATH:process.env.PATH},stdio:['pipe','pipe','pipe']});
  let sequence=0,buffer='',stderr='';const pending=new Map();
  child.stderr.on('data',chunk=>{stderr+=chunk.toString();});
  child.stdout.on('data',chunk=>{
    buffer+=chunk;
    let index;while((index=buffer.indexOf('\n'))>=0){const message=JSON.parse(buffer.slice(0,index));buffer=buffer.slice(index+1);const p=pending.get(message.id);if(!p)continue;pending.delete(message.id);clearTimeout(p.timer);if(message.error)p.reject(new Error(message.error.message));else p.resolve(message.result);}
  });
  const closed=once(child,'close');
  child.stdin.on('error',()=>{});
  child.on('close',()=>{for(const p of pending.values()){clearTimeout(p.timer);p.reject(new Error('fixture process closed'));}pending.clear();});
  const request=(method,params={})=>new Promise((resolve,reject)=>{
    const id=++sequence,timer=setTimeout(()=>{pending.delete(id);reject(new Error('fixture request timeout'));},5000);pending.set(id,{resolve,reject,timer});child.stdin.write(JSON.stringify({jsonrpc:'2.0',id,method,params:{...params,_meta:META}})+'\n');
  });
  return{request,get stderr(){return stderr;},async close(){
    if(child.exitCode!==null||child.signalCode!==null)throw Error('premature child exit');
    const timeout=setTimeout(()=>child.kill('SIGKILL'),8000);
    try{
      await request('fixture/close');
      const [code]=await closed;
      if(code!==0||stderr)throw Error('unclean fixture exit');
    }finally{
      clearTimeout(timeout);
      if(child.exitCode===null&&child.signalCode===null){child.kill('SIGKILL');await closed;}
    }
  }};
}
