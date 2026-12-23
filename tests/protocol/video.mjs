import assert from "node:assert/strict";
import {setTimeout as wait} from "node:timers/promises";
import {gateway, json, policy, upstream} from "./fixture.mjs";

const mp4 = Buffer.from("000000186674797069736f6d0000020069736f6d69736f32", "hex");
const origin = await upstream(({method, path}, res) => {
  if (method === "POST" && path === "/v1/videos")
    return json(res, {id: "task_a", status: "queued"});
  if (path === "/v1/videos/task_a")
    return json(res, {id: "task_a", status: "completed"});
  if (path === "/v1/videos/task_a/content") {
    res.writeHead(200, {"content-type": "video/mp4", "content-length": mp4.length});
    return res.end(mp4);
  }
  return json(res, {error: {code: "unexpected_path"}}, 404);
});

const cfg = policy(origin.url);
cfg.deployments.one = {account: "a", model: "movie-1", capabilities: ["videos"]};
cfg.deployments.motion = {account: "a", model: "wan-animate-2", capabilities: ["videos"]};
cfg.models.motion = {deployments: ["motion"]};
cfg.callers[0].models.push("motion");
cfg.callers.push({id: "observer", token: {source: "inline", value: "observer-fixture"}, models: ["assistant"]});
cfg.videos = {poll_interval_ms: 100};
const input = {model: "assistant", prompt: "blue triangle", seconds: "4", size: "1280x720"};
let gw;
try {
  gw = await gateway(cfg);
  const api = gw.client.videos;
  for (const overrides of [{model: "motion"}, {muxwing: {video: {seed: 11}}}]) {
    const res = await gw.raw("/v1/videos", {
      method: "POST", headers: {"Content-Type":"application/json"}, body: JSON.stringify({...input, ...overrides}),
    });
    assert.equal(res.status, 400);
  }
  assert.equal(origin.requests.length, 0);
  const created = await api.create(input);
  assert.equal(created.status, "queued");
  assert.notEqual(created.id, "task_a");
  const payload = origin.requests[0].raw.toString();
  for (const [field, value] of Object.entries({...input, model: "movie-1"}))
    assert(payload.includes('name="' + field + '"\r\n\r\n' + value + '\r\n'));
  assert.equal((await gw.raw("/v1/videos/" + created.id + "/content", {}, "observer-fixture")).status, 404);
  await gw.restart();
  await wait(150);
  assert.equal((await api.retrieve(created.id)).status, "completed");
  const bytes = await (await api.downloadContent(created.id)).arrayBuffer();
  assert.deepEqual(Buffer.from(bytes), mp4);
  assert.deepEqual(origin.requests.map(r => [r.method, r.path]), [
    ["POST", "/v1/videos"], ["GET", "/v1/videos/task_a"], ["GET", "/v1/videos/task_a/content"],
  ]);
  console.log("OpenAI video job, restart, authorization and content download ok");
} finally {
  if (gw) await gw.close();
  origin.close();
}
