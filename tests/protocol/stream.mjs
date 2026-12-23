// SSE completion can happen before the end of the underlying HTTP message.
import assert from "node:assert/strict";
import { chatFrame, chunk, gateway, message, policy, upstream } from "./fixture.mjs";

let mode="normal", connections=0;
const origin=await upstream((_,res)=>{
  res.writeHead(200,{"content-type":"text/event-stream"});
  const done="data: [DONE]\n\n";
  const tail="unexpected payload";
  if(mode==="combined")return res.end(chatFrame("ok")+done+tail);
  chunk(res,"ok");
  // Node may coalesce synchronous writes. Flush the terminal frame before
  // sending an invalid tail in a separate HTTP chunk.
  if(mode==="extra")return res.write(done,()=>res.end(tail));
  res.write(done);
  if(mode==="stall")return;
  res.end();
});
origin.server.on("connection",()=>connections++);
const cfg=policy(origin.url);
cfg.runtime.threads=1;
const gw=await gateway(cfg);
async function request(){
  return gw.raw("/v1/chat/completions",{
    method:"POST",headers:{"content-type":"application/json"},
    body:JSON.stringify({...message,stream:true}),signal:AbortSignal.timeout(2000),
  });
}
async function stream(){
  const response=await request();
  assert.equal(response.status,200,mode);
  assert(response.text.includes('"content":"ok"'));
  assert(response.text.trim().endsWith("data: [DONE]"));
}
try{
  for(let i=0;i<64;i++)await stream();
  console.log("complete SSE streams, upstream connections",64,connections);
  // Leave room for ordinary packet segmentation and peer-initiated closes.
  assert(connections<16,"HTTP/1 chunk terminators should permit connection reuse");
  for(const fault of ["stall","extra"]){
    mode=fault;
    await stream();
    const before=connections;
    mode="normal";
    await stream();
    assert.equal(connections,before+1,"discard peers with an unread or invalid tail");
  }
  mode="combined";
  const rejected=await request();
  assert.equal(rejected.status,502,"invalid bytes in the terminal chunk must fail before output");
  assert(!rejected.text.includes("unexpected payload"));
  const before=connections;
  mode="normal";
  await stream();
  assert.equal(connections,before+1,"discard the rejected connection");
  assert.equal(origin.requests.length,70);
  console.log("stalled and trailing-data connections discarded");
} finally {
  origin.close();
  await gw.close();
}
