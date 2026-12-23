import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, writeFileSync, renameSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as wait } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import OpenAI from "openai";
import { stringify } from "yaml";

const binary = process.env.MUXWING_BIN
  ? resolve(process.env.MUXWING_BIN)
  : fileURLToPath(new URL("../../target/release/muxwing", import.meta.url));
export const message = { model: "assistant", messages: [{role:"user",content:"hello"}] };
export const secret = "synthetic-upstream-canary";
export const key = "synthetic-client-canary";
export const ref = value => ({source:"inline",value});
export const json = (res, data, status=200) => {
  res.writeHead(status, {"content-type":"application/json"});
  res.end(JSON.stringify(data));
};
export function completion(body,content="ok",extra={}) {
  return {id:"chatcmpl-local",object:"chat.completion",created:1,model:body.model,
    choices:[{index:0,message:{role:"assistant",content,...extra},finish_reason:extra.tool_calls?"tool_calls":"stop"}],
    usage:{prompt_tokens:2,completion_tokens:1,total_tokens:3}};
}
export function chatFrame(content) {
  return "data: "+JSON.stringify({id:"chatcmpl-local",object:"chat.completion.chunk",
    model:"native",created:1,choices:[{index:0,delta:{content},finish_reason:null}]})+"\n\n";
}
export function chunk(res,content) {
  res.write(chatFrame(content));
}
async function listen(server) {
  server.listen(0,"127.0.0.1");
  await once(server,"listening");
  return "http://127.0.0.1:"+server.address().port;
}
export async function upstream(handler) {
  const requests=[];
  const server=createServer(async(req,res)=>{
    const chunks=[];
    for await(const part of req) chunks.push(part);
    const raw=Buffer.concat(chunks);
    const body=raw.length && req.headers["content-type"]?.includes("application/json")
      ?JSON.parse(raw):{};
    const request={path:req.url,method:req.method,body,raw};
    requests.push(request);
    await handler(request,res);
  });
  const url=await listen(server);
  return {server,requests,url,close(){server.closeAllConnections();server.close()}};
}
export function policy(url) {
  return {
    revision:"v0", runtime:{listen:"127.0.0.1:8080"},
    callers:[{id:"client",token:ref(key),models:["assistant"]},
      {id:"auditor",token:ref("operator-fixture"),models:["inspection"]}],
    providers:{p:{kind:"open_ai",base_url:url+"/v1"}},
    accounts:{a:{provider:"p",credential:ref(secret),circuit_breaker:{enabled:false}}},
    deployments:{one:{account:"a",model:"native",capabilities:["chat"]}},
    models:{assistant:{deployments:["one"]},inspection:{deployments:["one"]}}
  };
}
export async function gateway(config) {
  const dir=mkdtempSync(join(tmpdir(),"muxwing-test-"));
  const path=join(dir,"gateway.yaml");
  const socket=createServer();
  const url=await listen(socket);
  await new Promise(resolve=>socket.close(resolve));
  let child,logs="",calls=0;
  const write=(next,atomic=true)=>{
    const data=typeof next==="string"?next:stringify(next);
    writeFileSync(atomic?path+".tmp":path,data,{mode:0o600});
    if(atomic)renameSync(path+".tmp",path);
  };
  const raw=async (route,options={},token=key)=>{
    const response=await fetch(url+route,{signal:AbortSignal.timeout(5000),...options,
      headers:{authorization:"Bearer "+token,...options.headers}});
    return {status:response.status,text:await response.text()};
  };
  const until=async(test,ms=2000)=>{
    const start=performance.now();
    do {
      if(child.exitCode!==null || child.signalCode) throw Error("gateway exited");
      if(await test())return performance.now()-start;
      await wait(15);
    }while(performance.now()-start<ms);
    throw Error("gateway condition timed out");
  };
  const start=async()=>{
    child=spawn(binary,["--config",path,"--listen",url.slice(7),"--operator","auditor","--state-dir",dir],
      {cwd:dir,env:{PATH:process.env.PATH,HOME:dir}});
    for(const stream of [child.stdout,child.stderr])stream.on("data",data=>{logs+=data});
    await until(async()=>{
      try{return (await raw("/health/ready")).status===200}catch{return false}
    },10000);
  };
  const stop=async()=>{
    if(child.exitCode===null && !child.signalCode) {
      const exit=once(child,"exit");
      child.kill("SIGTERM");
      const timer=setTimeout(()=>child.kill("SIGKILL"),4000);
      await exit;
      clearTimeout(timer);
    }
  };
  const client=new OpenAI({baseURL:url+"/v1",apiKey:key,maxRetries:0,timeout:5000,
    fetch:(...args)=>{calls++;return fetch(...args)}});
  write(config);
  try{await start()}catch(e){await stop();rmSync(dir,{recursive:true});throw e}
  return {client,url,raw,until,write,get calls(){return calls},get logs(){return logs},
    async restart(){await stop();await start()},
    async close(){
      await stop();
      rmSync(dir,{recursive:true});
      for(const value of [key,secret])assert(!logs.includes(value),"credential in logs");
    }};
}
