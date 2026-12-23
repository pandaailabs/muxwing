import { parity } from "./parity.mjs";
import assert from "node:assert/strict";
import { setTimeout as wait } from "node:timers/promises";
import { WebSocket, WebSocketServer } from "ws";
import { toFile } from "openai";
import { chunk, completion, gateway, key, message, policy, upstream, json } from "./fixture.mjs";

const png="iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
const mp4=Buffer.from("000000186674797069736f6d0000020069736f6d69736f32","hex");
const wav=Buffer.from("524946462800000057415645666d74201000000001000100803e0000007d000002001000646174610400000000000000","hex");
let fail=false,disconnectVideo=false,stage="models",upgrades=0;
const origin=await upstream(({path,method,body,raw},res)=>{
  if(disconnectVideo && method==="POST" && path==="/v1/videos")return res.destroy();
  if(fail)return json(res,{error:{type:"invalid_request_error",message:"synthetic failure"}},400);
  switch(path){
    case "/v1/chat/completions":
      if(body.stream){
        res.writeHead(200,{"content-type":"text/event-stream"});
        for(const text of ["o","k"])chunk(res,text);
        return res.end("data: [DONE]\n\n");
      }
      if(body.tools){
        assert.equal(body.tools[0].function.name,"lookup");
        return json(res,completion(body,null,{tool_calls:[{id:"call_1",type:"function",function:{name:"lookup",arguments:"{}"}}]}));
      }
      if(body.response_format){
        assert.equal(body.response_format.json_schema.schema.type,"object");
        return json(res,completion(body,'{"ok":true}'));
      }
      return json(res,completion(body));
    case "/v1/responses":
      return json(res,{object:"response",id:"resp_local",model:body.model,created_at:1,status:"completed",
        output:[{type:"message",id:"msg_1",role:"assistant",status:"completed",
          content:[{type:"output_text",text:"ok",annotations:[]}]}],usage:{input_tokens:2,output_tokens:1,total_tokens:3}});
    case "/v1/embeddings":
      return json(res,{object:"list",model:body.model,data:[{object:"embedding",embedding:[1,2],index:0}],
        usage:{prompt_tokens:1,total_tokens:1}});
    case "/v1/images/edits":
      assert(raw.includes(Buffer.from(png,"base64")));
      return json(res,{created:1,data:[{b64_json:png}]});
    case "/v1/images/generations":return json(res,{created:1,data:[{b64_json:png}]});
    case "/v1/audio/speech":res.writeHead(200,{"content-type":"audio/mpeg"});return res.end("ID3audio");
    case "/v1/audio/transcriptions":
      assert(raw.includes(wav));
      return json(res,{text:"hello"});
    case "/v1/videos":
      assert.equal(method,"POST");
      return json(res,{id:"task_1",status:"queued"});
    case "/v1/videos/task_1":
      return json(res,{id:"task_1",status:"completed",urls:["https://media.example.invalid/unused.mp4"]});
    case "/v1/videos/task_1/content?index=0":
      res.writeHead(200,{"content-type":"video/mp4"});return res.end(mp4);
    default: return json(res,{error:{message:"unrecognized fixture path"}},404);
  }
});
const wsServer=new WebSocketServer({server:origin.server});
wsServer.on("connection",socket=>{
  upgrades++;
  const send=event=>socket.send(JSON.stringify(event));
  const session={id:"session_local",object:"realtime.transcription_session",type:"transcription"};
  send({type:"session.created",event_id:"created",session});
  socket.on("message",data=>{
    const event=JSON.parse(data);
    if(event.type==="session.update"){
      send({type:"session.updated",event_id:"updated",session:{...event.session,...session}});
      if(fail)setTimeout(()=>socket.terminate(),50);
    }
    if(!fail && event.type==="input_audio_buffer.commit"){
      send({type:"input_audio_buffer.committed",event_id:"commit",item_id:"item_1",previous_item_id:null});
      send({type:"conversation.item.input_audio_transcription.completed",event_id:"done",item_id:"item_1",
        content_index:0,transcript:"hello",usage:{type:"tokens",input_tokens:1,output_tokens:1,total_tokens:2}});
    }
  });
});

function realtime(url){
  return new Promise((resolve,reject)=>{
    const ws=new WebSocket(url.replace("http","ws")+"/v1/realtime?intent=transcription",
      {headers:{Authorization:"Bearer "+key}});
    const timer=setTimeout(()=>{ws.terminate();reject(Error("WS deadline"))},5000);
    let ready=false;
    const send=event=>ws.send(JSON.stringify(event));
    ws.on("message",data=>{
      const event=JSON.parse(data);
      switch(event.type){
        case "session.created":return send({type:"session.update",event_id:"init",
          session:{type:"transcription",audio:{input:{transcription:{model:"assistant",language:"en"},turn_detection:null}}}});
        case "session.updated":
          ready=true;
          send({type:"input_audio_buffer.append",audio:"AAAAAA=="});
          return send({type:"input_audio_buffer.commit"});
        case "conversation.item.input_audio_transcription.completed":
          if(!fail && event.transcript==="hello")resolve();
          else reject(Error("unexpected WS completion"));
          return ws.close();
        case "error":
          if(fail && ready)resolve();
          else reject(Error("unexpected WS error"));
          return ws.close();
      }
    });
    ws.on("close",code=>{clearTimeout(timer);if(fail&&ready&&code!==1000)resolve();else reject(Error("premature WS close"))});
    ws.on("error",reject);
  });
}

const cfg=policy(origin.url);
cfg.callers[0].models.push("film");
cfg.callers.push({id:"other",token:{source:"inline",value:"other-fixture"},models:["film"]});
cfg.deployments.one.capabilities.push("responses","tools","structured_output","embeddings","images","image_edits","speech","transcription","realtime");
cfg.providers.or={kind:"open_router",base_url:origin.url+"/v1"};
cfg.accounts.film={...cfg.accounts.a,provider:"or"};
cfg.deployments.film={account:"film",model:"x-ai/grok-imagine-video-1.5",capabilities:["videos"]};
cfg.models.film={deployments:["film"]};
cfg.videos={poll_interval_ms:100};
let gw;
try{
  gw=await gateway(cfg);
  const {client}=gw;
  stage="SDK parity";
  await parity(gw);
  let passes=0;
  async function pair(name,run,validate,negative){
    stage=name;
    fail=false;
    const sample=await run();
    await validate(sample);
    passes++;
    fail=true;
    if(negative)await negative();
    else {
      const before=origin.requests.length;
      await assert.rejects(run,e=>e.status>=400 && e.status<600);
      assert.equal(origin.requests.length-before,1);
    }
    passes++;
    console.log(name,"ok",passes);
  }
  await pair("models",async()=>client.models.list(),r=>assert.deepEqual(r.data.map(m=>m.id).sort(),["assistant","film"]),
    async()=>assert.equal((await gw.raw("/v1/models",{},"wrong")).status,401));
  await pair("detail",()=>client.models.retrieve("assistant"),r=>assert.equal(r.id,"assistant"),
    async()=>assert.equal((await gw.raw("/v1/models/inspection")).status,404));
  const chat=opts=>client.chat.completions.create({...message,...opts});
  await pair("chat",()=>chat({}),r=>assert.equal(r.choices[0].message.content,"ok"));
  await pair("sse",async()=>{
    let text="";
    for await(const c of await chat({stream:true}))text+=c.choices[0].delta.content;
    return text;
  },text=>assert.equal(text,"ok"));
  await pair("tools",()=>chat({tools:[{type:"function",function:{name:"lookup",parameters:{type:"object",properties:{}}}}]}),
    r=>assert.equal(r.choices[0].message.tool_calls[0].function.name,"lookup"));
  await pair("schema",()=>chat({response_format:{type:"json_schema",json_schema:{name:"result",strict:true,
      schema:{type:"object",properties:{ok:{type:"boolean"}},required:["ok"],additionalProperties:false}}}}),
    r=>assert.deepEqual(JSON.parse(r.choices[0].message.content),{ok:true}));
  await pair("responses",()=>client.responses.create({model:"assistant",input:"hello",store:false}),r=>assert.equal(r.output_text,"ok"));
  await pair("embeddings",()=>client.embeddings.create({model:"assistant",input:"hello",encoding_format:"float"}),r=>assert.deepEqual(r.data[0].embedding,[1,2]));
  await pair("image",()=>client.images.generate({model:"assistant",prompt:"blue"}),r=>assert.equal(r.data[0].b64_json,png));
  await pair("edit",async()=>client.images.edit({model:"assistant",prompt:"blue",image:await toFile(Buffer.from(png,"base64"),"a.png",{type:"image/png"})}),r=>assert.equal(r.data[0].b64_json,png));
  await pair("speech",()=>client.audio.speech.create({model:"assistant",input:"hi",voice:"alloy",response_format:"mp3"}),async r=>assert.equal(await r.text(),"ID3audio"));
  await pair("transcription",async()=>client.audio.transcriptions.create({model:"assistant",file:await toFile(wav,"a.wav",{type:"audio/wav"})}),r=>assert.equal(r.text,"hello"));
  await pair("video",()=>client.videos.create({model:"film",prompt:"blue",seconds:"4",size:"1280x720"}),async r=>{
    assert.equal(r.status,"queued");
    assert.notEqual(r.id,"task_1");
    assert.equal((await gw.raw("/v1/videos/"+r.id,{},"other-fixture")).status,404);
    await gw.restart();
    await wait(180);
    assert.equal((await client.videos.retrieve(r.id)).status,"completed");
    const content=await client.videos.downloadContent(r.id);
    assert.deepEqual(Buffer.from(await content.arrayBuffer()),mp4);
    assert.equal((await gw.raw("/v1/videos/"+r.id+"/content",{},"other-fixture")).status,404);
    assert.equal(origin.requests.filter(q=>q.method==="POST"&&q.path==="/v1/videos").length,1);
  });
  await pair("realtime",()=>realtime(gw.url),()=>assert.equal(upgrades,1),async()=>{
    await realtime(gw.url);
    assert.equal(upgrades,2);
  });
  assert.equal(passes,28);
  stage="video origin disconnect";
  fail=false;
  disconnectVideo=true;
  const submissions=()=>origin.requests.filter(q=>q.method==="POST"&&q.path==="/v1/videos").length;
  const before=submissions();
  await assert.rejects(client.videos.create({model:"film",prompt:"blue",seconds:"4",size:"1280x720"}),
    e=>e.status>=400 && e.status<600);
  await wait(200);
  assert.equal(submissions()-before,1);
  console.log("video disconnect, one submission");
} catch(error) {
  console.error("failed",stage,error.status,error.code,error.name,origin.requests.at(-1)?.path,error.stack?.split("\n").filter(l=>l.includes("matrix.mjs")).at(0));
  process.exitCode=1;
} finally {
  wsServer.close();
  origin.close();
  await gw?.close();
}
