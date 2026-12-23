# Muxwing

[中文](README.zh-CN.md) · [v0.1 compatibility](docs/compatibility-v0.1.md) · [Packages and rollback](docs/DISTRIBUTION.md)

Muxwing is a self-hosted Rust gateway for OpenAI clients. Run one process with a YAML file. Keep a stable model name in your app and reload routing policies without restarting. All attempts share one deadline. Failover stops when streaming output begins.

## Providers

Set `providers.<name>.kind` in [your YAML](examples/upstream.yaml). The default build includes seven adapter kinds. Each upstream model determines which operations it accepts.

| Provider | YAML `kind` | Gateway support |
| --- | --- | --- |
| OpenAI and compatible APIs | `open_ai` | Chat, Responses, embeddings, images, video, speech, file and realtime transcription |
| OpenRouter | `open_router` | Chat, Responses, images, video |
| xAI | `xai` | Chat, Responses, embeddings |
| BytePlus | `byteplus` | Chat, Responses, embeddings, Seedream images, Seedance video |
| Alibaba Cloud DashScope | `dashscope` | Chat, Responses, embeddings |
| DashScope applications | `dashscope_application` | Application chat |
| DashScope images | `dashscope_images` | Image generation |
| Google Cloud (optional) | `google` | Vertex AI chat, stateless Responses, images, speech, file and realtime transcription |

For Google Cloud, build with `cargo build --locked --release --features google`. See [adapter limits](docs/compatibility-v0.1.md#provider-scope).

## Performance

Muxwing v0.1.0-rc.2 and Bifrost HTTP v2.9.2 used the same synthetic upstream on one M1 Max Mac. These results measure gateway overhead. Model inference and external network latency are excluded.

| Chat / concurrency | Muxwing req/s | Bifrost req/s | Throughput ratio | Muxwing p95 | Bifrost p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| JSON / 1 | 7,842 | 3,156 | 2.48× | 0.175 ms | 0.424 ms |
| JSON / 32 | 28,383 | 6,710 | 4.23× | 1.613 ms | 9.579 ms |
| SSE / 1 | 5,157 | 2,198 | 2.35× | 0.191 ms | 0.501 ms |
| SSE / 32 | 14,485 | 3,979 | 3.64× | 2.978 ms | 14.197 ms |

Three-run medians. JSON p95 measures the full response. SSE p95 measures time to first content. Each path completed 60,000 scored requests with zero errors. [Method and direct baseline](docs/compatibility-v0.1.md#benchmark-method)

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
