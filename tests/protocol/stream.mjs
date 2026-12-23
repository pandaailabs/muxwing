// SSE completion can happen before the end of the underlying HTTP message.
import assert from "node:assert/strict";
import { chunk, gateway, message, policy, upstream } from "./fixture.mjs";

let mode="normal", connections=0;
const origin=await upstream((_,res)=>{
  res.writeHead(200,{"content-type":"text/event-stream"});
  chunk(res,"ok");
  res.write("data: [DONE]\n\n");
  if(mode==="stall")return;
  if(mode==="extra")res.write("unexpected payload");
  res.end();
});
origin.server.on("connection",()=>connections++);
const cfg=policy(origin.url);
cfg.runtime.threads=1;
const gw=await gateway(cfg);
async function stream(){
  const response=await gw.raw("/v1/chat/completions",{
    method:"POST",headers:{"content-type":"application/json"},
    body:JSON.stringify({...message,stream:true}),signal:AbortSignal.timeout(2000),
  });
  assert.equal(response.status,200);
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
  assert.equal(origin.requests.length,68);
  console.log("stalled and trailing-data connections discarded");
} finally {
  origin.close();
  await gw.close();
}
