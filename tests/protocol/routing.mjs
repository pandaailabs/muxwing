// Keep all retries inside the gateway. Count complete incoming requests at each origin.
import assert from "node:assert/strict";
import { setTimeout as wait } from "node:timers/promises";
import { chunk, completion, gateway, json, message, policy, secret, upstream } from "./fixture.mjs";

let mode="ok",stage="startup",release;
const primary=await upstream(async({body},res)=>{
  switch(mode){
    case "ambiguous":return res.destroy();
    case "break":
      res.writeHead(200,{"content-type":"text/event-stream"});
      chunk(res,"first");
      await wait(60);
      return res.destroy();
    case "busy":return json(res,{error:{type:"rate_limit_error",message:secret}},429);
    case "invalid":return json(res,{error:{type:"invalid_request_error",code:"reference_limit",message:secret}},400);
    case "auth":return json(res,{error:{code:"invalid_api_key",message:secret}},401);
    case "slow":await wait(600);break;
    case "hold":
    case "hold-busy":{
      const fail=mode==="hold-busy";
      await new Promise(resolve=>{release=resolve});
      if(fail)return json(res,{error:{message:"busy"}},429);
      break;
    }
  }
  json(res,completion(body,"a"));
});
const backup=await upstream(({body},res)=>json(res,completion(body,"b")));
function base(){
  const cfg=policy(primary.url);
  cfg.providers.q={kind:"open_ai",base_url:backup.url+"/v1"};
  cfg.accounts.b={...cfg.accounts.a,provider:"q"};
  cfg.deployments.two={...cfg.deployments.one,priority:10,account:"b",model:"backup"};
  cfg.models.assistant={deployments:["one","two"],strategy:"priority",
    retry:{max_attempts:2,total_timeout_ms:4000,backoff_ms:0}};
  return cfg;
}
const count=()=>[primary.requests.length,backup.requests.length];
const arrivals=before=>count().map((v,i)=>v-before[i]);
const gw=await gateway(base());
const state=async()=>JSON.parse((await gw.raw("/internal/control",{},"operator-fixture")).text);
let revision=0;
async function apply(cfg,atomic=true){
  cfg.revision="v"+ ++revision;
  gw.write(cfg,atomic);
  return gw.until(async()=>(await state()).revision===cfg.revision);
}
const chat=(options={})=>gw.client.chat.completions.create({...message,...options});
async function check(expected,received,options={}){
  const before=count(),calls=gw.calls;
  if(typeof expected==="number"){
    await assert.rejects(chat(options),e=>e.status===expected);
  }else{
    const result=await chat(options);
    assert.equal(result.choices[0].message.content,expected);
  }
  assert.equal(gw.calls-calls,1);
  assert.deepEqual(arrivals(before),received);
}
try{
  stage="permissions";
  assert.equal((await gw.raw("/internal/metrics")).status,403);
  assert.equal((await gw.raw("/internal/metrics",{},"operator-fixture")).status,200);
  assert.deepEqual((await gw.client.models.list()).data.map(m=>m.id),["assistant"]);
  for(let i=0;i<100;i++)await check(404,[0,0],{model:"inspection"});
  console.log("permission denials",100,count());

  stage="priority";
  await check("a",[1,0]);
  mode="busy";
  await check("b",[1,1]);
  mode="invalid";
  await check(502,[1,0]);
  stage="ambiguous";
  mode="ambiguous";
  const before=count();
  for(let i=0;i<100;i++)await check(502,[1,0]);
  console.log("ambiguous submissions",100,arrivals(before));

  stage="interrupted SSE";
  mode="break";
  const streams=count(),sent=gw.calls;
  let text="";
  await assert.rejects(async()=>{
    for await(const event of await chat({stream:true}))text+=event.choices[0].delta.content;
  });
  assert.equal(text,"first");
  assert.equal(gw.calls-sent,1);
  assert.deepEqual(arrivals(streams),[1,0]);
  console.log("committed stream interrupted without backup",arrivals(streams));

  // Every POST so far was issued by the SDK. Observe the gateway independently.
  const events=()=>gw.logs.trim().split("\n").filter(s=>s.endsWith("}")).map(s=>JSON.parse(s));
  const posts=()=>events().filter(e=>e.message==="http_request" && e.method==="POST");
  const attempts=()=>events().filter(e=>e.message==="attempt");
  await gw.until(()=>posts().length>=gw.calls-1);
  assert.equal(posts().length,gw.calls-1); // models.list is the only SDK GET
  assert.equal(attempts().length,count()[0]+count()[1]);
  const observed=attempts();
  const records=posts().map(p=>observed.filter(a=>a.request_id===p.request_id));
  assert(records.slice(0,100).every(a=>a.length===0));
  assert.deepEqual(records[101].map(a=>[a.attempt,a.account,a.upstream_status]),[[1,"a",429],[2,"b",200]]);
  assert.equal(records[101][1].reason,"upstream_rejected");
  assert.equal(records[102][0].upstream_status,400);
  assert(records.slice(102).every(a=>a.length===1 && a[0].account==="a"));
  console.log("SDK POST, gateway POST, attempts, upstream receipts",gw.calls-1,posts().length,attempts().length,count());

  stage="capabilities";
  mode="ok";
  let cfg=base();
  cfg.deployments.two.capabilities=["chat","tools"];
  await apply(cfg);
  await check("b",[0,1],{tools:[{type:"function",function:{name:"example"}}]});

  stage="labels";
  cfg=base();
  cfg.deployments.one.labels={family:"a"};
  cfg.deployments.two.labels={family:"b"};
  cfg.routing={labels:{kind:{values:["strict"]}}};
  cfg.models.assistant.routing={unmatched:"reject",rules:[{id:"strict",when:{kind:{eq:"strict"}},select:{family:{eq:"a"}}}]};
  await apply(cfg);
  mode="busy";
  const restricted={muxwing:{routing:{labels:{kind:"strict"}}}};
  const boundary=count();
  for(let i=0;i<100;i++){
    await assert.rejects(chat(restricted),e=>e.status>=400);
  }
  assert.deepEqual(arrivals(boundary),[100,0]);
  console.log("restricted routes",100,arrivals(boundary));

  stage="directed errors";
  cfg=base();
  cfg.deployments.one.labels={lane:"main"};
  cfg.deployments.two.labels={lane:"backup"};
  cfg.models.assistant.on_error=[{id:"compat",when:{source:{lane:{eq:"main"}},status:400,code:"reference_limit"},
    action:{type:"fallback",select:{lane:{eq:"backup"}},on_exhausted:"return_error",allow_request_errors:true}}];
  await apply(cfg);
  mode="invalid";
  await check("b",[1,1]);

  stage="tier budgets";
  cfg=base();
  cfg.deployments.copy={...cfg.deployments.one,model:"copy"};
  cfg.models.assistant.deployments=["one","copy","two"];
  cfg.models.assistant.strategy="priority_weighted";
  cfg.models.assistant.retry.priority_max_attempts={0:1,10:1};
  await apply(cfg);
  mode="busy";
  await check("b",[1,1]);
  cfg.models.assistant.retry.priority_max_attempts={0:2,10:1};
  cfg.models.assistant.retry.max_attempts=3;
  await apply(cfg);
  mode="auth";
  await check("b",[1,1]);

  stage="weighted deduplication";
  mode="ok";
  cfg.accounts.a.weight=7;
  cfg.accounts.b.weight=3;
  cfg.deployments.two.priority=0;
  cfg.models.assistant.retry.priority_max_attempts={0:3};
  await apply(cfg);
  const start=count();
  for(let i=0;i<1000;i++)await chat();
  const [a,b]=arrivals(start);
  assert.equal(a+b,1000);
  assert(a>=670&&a<=730);
  console.log("weighted",a,b);

  stage="shared capacity";
  cfg=base();
  cfg.capacity_pools={gpu:{max_concurrency:1}};
  cfg.deployments.one.capacity_pool="gpu";
  cfg.deployments.copy={...cfg.deployments.one,model:"another"};
  cfg.models.other={deployments:["copy","two"],strategy:"priority"};
  cfg.callers[0].models.push("other");
  await apply(cfg);
  mode="hold";
  release=undefined;
  const held=chat().then(r=>r.choices[0].message.content);
  await gw.until(()=>release);
  mode="ok";
  await check("b",[0,1],{model:"other"});
  release();
  assert.equal(await held,"a");
  await check("a",[1,0],{model:"other"});

  stage="deadline";
  cfg=base();
  cfg.models.assistant.retry.total_timeout_ms=180;
  await apply(cfg);
  mode="slow";
  const time=performance.now();
  await check(504,[1,0]);
  const elapsed=performance.now()-time;
  assert(elapsed>=130&&elapsed<550);
  console.log("180ms total deadline",Math.round(elapsed));

  stage="breaker";
  cfg=base();
  cfg.accounts.a.circuit_breaker={enabled:true,failure_threshold:1,open_timeout_ms:400};
  await apply(cfg);
  mode="busy";
  await check("b",[1,1]);
  mode="ok";
  await check("b",[0,1]);
  await wait(500);
  await check("a",[1,0]);

  stage="in-flight budgets";
  await apply(base());
  mode="hold-busy";
  release=undefined;
  const budgetStart=count();
  const inflight=chat().then(r=>r.choices[0].message.content);
  await gw.until(()=>release);
  cfg=base();
  cfg.models.assistant.retry.max_attempts=1;
  cfg.models.assistant.retry.total_timeout_ms=150;
  await apply(cfg);
  release();
  assert.equal(await inflight,"b");
  assert.deepEqual(arrivals(budgetStart),[1,1]);
  stage="urgent disable";
  await apply(base());
  const disabledStart=count();
  release=undefined;
  const disabled=assert.rejects(chat(),e=>e.status>=400);
  await gw.until(()=>release);
  cfg=base();
  cfg.accounts.b.enabled=false;
  await apply(cfg);
  release();
  await disabled;
  assert.deepEqual(arrivals(disabledStart),[1,0]);

  stage="hot reload";
  mode="ok";
  const durations=[];
  const initial=await state();
  for(let i=0;i<20;i++){
    const active=i%2===1;
    const next=base();
    next.accounts.a.enabled=active;
    const atomic=i%4<2;
    durations.push(Math.round(await apply(next,atomic)));
    await check(active?"a":"b",active?[1,0]:[0,1]);
    const invalid=structuredClone(next);
    invalid.revision="broken-"+i;
    invalid.accounts.a.enabled=!active;
    invalid.models.assistant.retry.max_attempts=0;
    gw.write(i%2?invalid:"revision: "+secret+"\nmodels: [\n",!atomic);
    await gw.until(async()=>(await state()).rejected_updates===initial.rejected_updates+i+1);
    assert.equal((await state()).revision,next.revision);
    await check(active?"a":"b",active?[1,0]:[0,1]);
  }
  assert.equal((await state()).applied_updates-initial.applied_updates,20);
  assert(Math.max(...durations)<=2000);
  console.log("valid reload ms",JSON.stringify(durations),"invalid retained",20);
  console.log("SDK requests",gw.calls,"upstream totals",count());
} catch(error){
  console.error("failed",stage,error.name,error.status,error.code,error.stack?.split("\n").find(l=>l.includes("routing.mjs")),count());
  process.exitCode=1;
} finally {
  release?.();
  await gw.close();
  primary.close();
  backup.close();
}
