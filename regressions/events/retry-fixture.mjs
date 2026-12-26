import {setup,record} from './helpers.mjs';
import {EventError} from '../../src/events-mcp/webhook.mjs';
import {SourceRetryControl,failureFingerprint,submitRetry} from '../../src/events-mcp/source-retry.mjs';

const op=n=>'retry_'+n.toString(16).padStart(32,'0');
const request=(h,n=1,extra={})=>({operation_id:op(n),source:'synthetic',scope:'alpha',failure_fingerprint:failureFingerprint(h.store.state,'synthetic','alpha'),expires_at:h.now()+300000,...extra});
async function fixture(t){
 const h=setup(t);h.rows([record('fabricated-old','v1')]);await h.engine.subscribe(h.params());await h.engine.tick();
 const snapshot=h.source.snapshot;h.source.snapshot=async()=>{throw new EventError(-32015,'account_disconnected');};h.advance(60000);await h.engine.tick();h.source.snapshot=snapshot;
 const before=structuredClone(h.store.state.subscriptions[0]);let scans=0,auth=0;
 h.source.snapshot=async(...args)=>{scans++;return snapshot(...args);};h.source.authorize=async()=>{auth++;};
 return{h,before,scans:()=>scans,auth:()=>auth};
}
async function perform(h,r,control=new SourceRetryControl(h.engine)){submitRetry(h.directory,r,h.now());return{receipt:await control.process(),control};}

export {op,request,fixture,perform};
