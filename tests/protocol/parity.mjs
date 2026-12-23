// Compare the same semantic result over two independent client implementations.
import assert from "node:assert/strict";
import { message } from "./fixture.mjs";

export async function parity(gw) {
  const {client}=gw;
  async function request(path,body) {
    const options=body ? {method:"POST",headers:{"content-type":"application/json"},body:JSON.stringify(body)} : {};
    const response=await gw.raw("/v1/"+path,options);
    assert.equal(response.status,200);
    return body?.stream ? response.text : JSON.parse(response.text);
  }
  const models=result=>result.data.map(m=>m.id).sort();
  assert.deepEqual(models(await request("models")),models(await client.models.list()));
  assert.equal((await request("models/assistant")).id,(await client.models.retrieve("assistant")).id);

  const chat=opts=>client.chat.completions.create({...message,...opts});
  const raw=opts=>request("chat/completions",{...message,...opts});
  const tools=[{type:"function",function:{name:"lookup",parameters:{type:"object",properties:{}}}}];
  const schema={type:"object",properties:{ok:{type:"boolean"}},required:["ok"],additionalProperties:false};
  const response_format={type:"json_schema",json_schema:{name:"result",strict:true,schema}};
  for(const options of [{},{tools},{response_format}]) {
    const a=await raw(options), b=await chat(options);
    assert.deepEqual(a.choices,b.choices);
    assert.deepEqual(a.usage,b.usage);
    assert.equal(a.model,b.model);
  }

  const stream=await raw({stream:true});
  const data=stream.split(/\r?\n/).filter(s=>s.startsWith("data:")).map(s=>s.slice(5).trim());
  assert.equal(data.pop(),"[DONE]");
  const pieces=[];
  for await(const chunk of await chat({stream:true}))pieces.push(chunk.choices[0].delta.content);
  assert.deepEqual(data.map(s=>JSON.parse(s).choices[0].delta.content),pieces);
  assert.deepEqual(pieces,["o","k"]);

  const input={model:"assistant",input:"hello"};
  const response={...input,store:false};
  assert.deepEqual((await request("responses",response)).output,(await client.responses.create(response)).output);
  const embedding={...input,encoding_format:"float"};
  assert.deepEqual((await request("embeddings",embedding)).data,(await client.embeddings.create(embedding)).data);
  console.log("SDK and raw HTTP agree on 8 cases");
}
