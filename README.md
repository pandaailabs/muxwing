# Muxwing

[中文](README.zh-CN.md) · [v0.1 compatibility](docs/compatibility-v0.1.md) · [Packages and rollback](docs/DISTRIBUTION.md)

Muxwing is a self-hosted Rust gateway for OpenAI clients. Keep one model name in your application. Route it across accounts by capability, labels, capacity, priority and weight. A request has one deadline across attempts. Once streaming output reaches the client the gateway will never splice in another model's response.

Run Muxwing as one process with a YAML file. See the [compatibility matrix](docs/compatibility-v0.1.md) for tested capabilities and limitations.

## Run the offline demo

Start in an unpacked candidate directory. Linux needs a system CA bundle. For a source checkout, install Rust 1.94, C/C++ build tools, CMake and pkg-config, then run `cargo build --locked --release` and use `./target/release/muxwing` below.

1. Start two loopback upstreams with `python3 examples/demo.py`. Python is only needed for the fixtures. All demo tokens are public test values.
2. In another terminal, validate and start the gateway.

   ```sh
   cp examples/demo.yaml muxwing.yaml
   ./muxwing --check
   ./muxwing
   ```

3. Send a request from a third terminal.

   ```sh
   export MUXWING_API_KEY=demo-client
   curl -fsS http://127.0.0.1:8080/v1/chat/completions \
     --oauth2-bearer "$MUXWING_API_KEY" -H 'Content-Type: application/json' \
     -d '{"model":"assistant","messages":[{"role":"user","content":"hello"}]}'
   ```

   Expect `hello from backup`. The primary returned 429. Find two `attempt` events with the same `request_id` in the gateway output. Add `"stream":true` to the JSON for a deliberately broken stream. Expect a first chunk, a transfer error, and no backup request.
4. In `muxwing.yaml`, change `enabled: true` to `enabled: false` and set `revision: demo-2`. After `/health` shows the new revision, only the backup receives requests. Try `max_attempts: 0`. The gateway reports a rejected update and keeps the working policy. Restore the valid file.
5. For an upstream you control, start from [upstream.yaml](examples/upstream.yaml). Set the HTTPS URL and upstream model, inject distinct private `MUXWING_API_KEY` and `MUXWING_UPSTREAM_KEY` values, then run `./muxwing --check -c examples/upstream.yaml`. Restart with that file. Your application can keep the same base URL and `assistant` alias across later provider changes. Never expose the demo credentials.

With the OpenAI Node SDK, disable client retries so an error cannot silently start a new gateway request.

```js
import OpenAI from "openai";
const client = new OpenAI({
  baseURL: "http://127.0.0.1:8080/v1",
  apiKey: process.env.MUXWING_API_KEY,
  maxRetries: 0,
});
const response = await client.chat.completions.create({
  model: "assistant", messages: [{role: "user", content: "hello"}],
});
console.log(response.choices[0].message.content);
```

## Operate the gateway

- [Routing example](config/routing.example.yaml) shows a shared pool and a required workload label. Send `{"muxwing":{"routing":{"labels":{"workload":"general"}}}}` alongside the normal request fields for `chat-model`.
- The watcher reads up to 8 MiB every 150 ms. Replace the file atomically. Update the revision when rotating a referenced file. Environment, runtime, logging and shared-state changes require restart. Use `{source: file, name: /run/secrets/provider}` for a mounted credential.
- Check `/health/live` and `/health/ready`. To expose diagnostics pass `--operator <caller-id>` for a dedicated authenticated caller. Protect `/internal/control`, `/internal/metrics` and `/internal/usage` at the network boundary. Keep public health revisions free of secrets.
- Default builds use process-local capacity and circuits. SQLite stores video jobs under `--state-dir` (default `.muxwing`). Restrict access and encrypt the volume. See [storage and deployment notes](docs/DISTRIBUTION.md). Optional Cargo features are `redis` and `google`.

## License

Muxwing is licensed under [Apache-2.0](LICENSE). Third-party components retain their own licenses. Packages include `THIRD-PARTY.txt`.
