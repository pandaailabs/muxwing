# Protocol coverage for v0.1

These are isolated contract tests. The HTTP client calls a running Pingora gateway with local upstream fixtures. The suite checks one positive case and one failure per row. It does not establish full parity with any provider's API.

| Operation | Request | Positive observation | Rejection or failure |
| --- | --- | --- | --- |
| Model list | GET /v1/models | Allowed aliases only | Wrong client key returns 401 |
| Model detail | GET /v1/models/{model} | Alias lookup | Hidden model returns 404 |
| Chat | POST /v1/chat/completions | Assistant message | Invalid request terminates |
| Streaming chat | Same with stream enabled | Two ordered SSE fragments and a final event | Rejection before output. A second test interrupts output after one fragment |
| Tools | Chat with tools | Function call and arguments | Rejected by upstream |
| Structured output | Chat with response_format | JSON schema forwarded, output parsed | Rejected by upstream |
| Responses | POST /v1/responses | Stateless text creation with store disabled | Rejected by upstream |
| Embeddings | POST /v1/embeddings | Float vector | Rejected by upstream |
| Image generation | POST /v1/images/generations | Base64 PNG | Rejected by upstream |
| Image edit | POST /v1/images/edits | Multipart PNG input | Rejected by upstream |
| Speech | POST /v1/audio/speech | Audio bytes forwarded | Rejected by upstream |
| Transcription | POST /v1/audio/transcriptions | Multipart WAV to text | Rejected by upstream |
| Video | POST /v1/videos | OpenAI-compatible and OpenRouter job creation, owner lookup and download after restart | Rejection, cross-caller access denied and no duplicate after disconnect |
| Realtime | WS /v1/realtime?intent=transcription | Configure session, commit audio and receive transcript | Established upstream session disconnects |

The first eight rows compare raw HTTP with the OpenAI Node SDK 6.49.0. Image, speech and video checks use the SDK and synthetic byte fixtures. Realtime uses a WebSocket client. The tests check protocol handling, not generated media quality. Video reads use GET /v1/videos/{id} and GET /v1/videos/{id}/content.

## Provider scope

The [provider table](../README.md#providers) lists operations available through the gateway's [registered adapters](https://github.com/pandaailabs/muxwing/blob/v0.1.0-rc.2/crates/muxwing-providers/src/registry.rs). An adapter can forward a request even when the selected upstream model or account does not offer that endpoint. Check the upstream and set each deployment's `capabilities` accordingly.

- Use `open_ai` for a compatible base URL with bearer authentication. A vendor's native API may require a separate adapter. RC2 has no standalone ElevenLabs or Volcano Vision adapter.
- Image support includes generation and editing except for `dashscope_images`, which only generates images. For that adapter, set `capabilities: [images]` on the deployment and list trusted download origins in `accounts.<name>.options.image_origins`. Seedream and Google image editing do not support pixel masks.
- Realtime support covers transcription sessions. Google Cloud requires the `google` build feature, a service account JSON credential and `accounts.<name>.options.project`. The default location is `global`.
- The `/v1/decisions` extension has adapters for `open_ai` and `open_router`.

## OpenAI-compatible video jobs

Use an `open_ai` provider and a deployment with the `videos` capability. For text-to-video, Muxwing sends the configured upstream model, prompt, seconds and size as multipart fields. References and vendor-specific video options are rejected on this path. The `wan-animate-2` adapter keeps its separate portrait and driving-video requirements.

Muxwing binds each job to its caller and original upstream. For a completed job with no result URL, Muxwing downloads from the pinned upstream's `/videos/{id}/content` endpoint. The OpenRouter adapter uses its own content query. A completed job with a validated HTTPS result URL retains the existing redirect behavior.

## Routing and failure behavior

- A caller sees only its allowed model groups. A group points to deployments. Each deployment selects an account, provider and upstream model. Capabilities and label rules restrict the eligible set before priorities and weights apply.
- Two deployments using the same account do not double the account's weight. A shared capacity pool can limit more than one logical model. A full pool, invalid credential or open circuit never grants access to a hidden route.
- Configured error routes may choose a different eligible account after a rejection. A generic upstream invalid request can surface as HTTP 502. A client retry is an independent gateway request. Disable SDK retries if replay is unacceptable.
- The gateway stops switching after it commits output. An interrupted stream may start with HTTP 200. Consume the entire response and handle a missing terminator as failure. A timeout alone does not tell you whether an upstream accepted the work.
- Feature flags and adapter selection matter. Google native conversion has synthetic Rust coverage with the google feature. Optional Redis coordination has isolated integration tests. External discovery, database billing, managed media storage, local VAD model assets and ElevenLabs are outside this candidate.

## Benchmark method

The [README results](../README.md#performance) compare the macOS arm64 RC2 download with Bifrost HTTP v2.9.2 and a direct connection to the same loopback fixture. Both gateways ran on a 10-core Apple M1 Max with macOS 15.1.1. Muxwing used two proxy threads and one control thread. Bifrost ran with `GOMAXPROCS=2`. Both used bearer authentication, one attempt, a 30-second timeout and no response cache.

The client sent a single `hello` message to `POST /v1/chat/completions` over persistent HTTP connections. The fixture returned fixed JSON or eight ordered SSE content fragments followed by `[DONE]`. The client checked the complete body on every request. The JSON timer stopped after decoding the response. The SSE latency timer stopped on the first nonempty content delta, while throughput counted completed streams.

For each protocol and concurrency level, the client rotated the order of the three paths over three rounds. Each path received 200 warmups and 5,000 scored requests per round. The tables show median throughput and median per-round p95. Ratios use throughput values before rounding to whole requests per second. All 180,000 scored requests succeeded. These short runs omit TLS, model compute and WAN latency.

| Direct path / concurrency | Requests/s | p95 |
| --- | ---: | ---: |
| JSON / 1 | 16,059 | 0.089 ms |
| JSON / 32 | 98,479 | 0.824 ms |
| SSE / 1 | 11,076 | 0.096 ms |
| SSE / 32 | 39,411 | 1.702 ms |

## Reproduce from source

Install Rust 1.94, Node 22 or later and the build tools listed in the README. All example addresses are local or reserved placeholders. The suites create temporary state.

```sh
cargo test --locked --workspace
cargo build --locked --release
cd tests/protocol
npm ci --ignore-scripts
npm test
```

Use `MUXWING_BIN` to run against a different executable. For optional coordination tests set `MUXWING_TEST_REDIS_URL` only to a disposable loopback server, then run `cargo test --workspace --locked --all-features -- --include-ignored` from the project root.
