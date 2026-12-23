# Muxwing

[English](README.md) · [v0.1 兼容矩阵](docs/compatibility-v0.1.md) · [安装与回退](docs/DISTRIBUTION.md)

Muxwing 是面向 OpenAI 客户端的自托管 Rust 网关。一个进程、一份 YAML 即可运行。应用使用固定模型名，路由策略支持热更新。同一请求的所有尝试共用一个截止时间，流式输出开始后不再切换上游。

## 支持的供应商

在 [YAML 配置](examples/upstream.yaml) 中设置 `providers.<名称>.kind`。默认包内置 7 种适配器，具体可用能力取决于上游模型。

| 供应商 | YAML `kind` | 网关支持的能力 |
| --- | --- | --- |
| OpenAI 及兼容接口 | `open_ai` | 对话、Responses、向量、图片、视频、语音合成、文件和实时转录 |
| OpenRouter | `open_router` | 对话、Responses、图片、视频 |
| xAI | `xai` | 对话、Responses、向量 |
| BytePlus | `byteplus` | 对话、Responses、向量、Seedream 图片、Seedance 视频 |
| 阿里云百炼 DashScope | `dashscope` | 对话、Responses、向量 |
| 百炼应用 | `dashscope_application` | 应用对话 |
| 百炼图片 | `dashscope_images` | 图片生成 |
| Google Cloud（可选） | `google` | Vertex AI 对话、无状态 Responses、图片、语音合成、文件和实时转录 |

接入 Google Cloud 需从源码运行 `cargo build --locked --release --features google`。详见[适配器限制](docs/compatibility-v0.1.md#provider-scope)。

## 性能

Muxwing v0.1.0-rc.2 与 Bifrost HTTP v2.9.2 在同一台 M1 Max Mac 上使用同一个模拟上游。结果衡量网关开销，不含模型推理和外网延迟。

| 对话接口 / 并发 | Muxwing 请求/秒 | Bifrost 请求/秒 | 吞吐比 | Muxwing P95 | Bifrost P95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| JSON / 1 | 7,842 | 3,156 | 2.48× | 0.175 ms | 0.424 ms |
| JSON / 32 | 28,383 | 6,710 | 4.23× | 1.613 ms | 9.579 ms |
| SSE / 1 | 5,157 | 2,198 | 2.35× | 0.191 ms | 0.501 ms |
| SSE / 32 | 14,485 | 3,979 | 3.64× | 2.978 ms | 14.197 ms |

表中为三轮中位数。JSON 的 P95 统计完整响应耗时，SSE 统计收到首段有效内容的耗时。直连和两个网关各完成 6 万次计分请求，错误均为 0。[测试方法与直连基线](docs/compatibility-v0.1.md#benchmark-method)

## 离线试用

进入解压后的目录。Linux 需要安装系统 CA 证书。从源码构建需要 Rust 1.94、C/C++ 工具链、CMake 和 pkg-config。运行 `cargo build --locked --release`，下列命令中的 `./muxwing` 换成 `./target/release/muxwing`。

1. 启动 `python3 examples/demo.py`。两个合成上游只监听本机回环地址。只有演示服务需要 Python。示例凭据均为公开测试值。
2. 另开终端，检查配置并启动网关。

   ```sh
   cp examples/demo.yaml muxwing.yaml
   ./muxwing --check
   ./muxwing
   ```

3. 在第三个终端发送请求。

   ```sh
   export MUXWING_API_KEY=demo-client
   curl -fsS http://127.0.0.1:8080/v1/chat/completions \
     --oauth2-bearer "$MUXWING_API_KEY" -H 'Content-Type: application/json' \
     -d '{"model":"assistant","messages":[{"role":"user","content":"hello"}]}'
   ```

   主上游返回 429，客户端收到 `hello from backup`。按同一个 `request_id` 可查到两条 `attempt` 日志。在 JSON 里加入 `"stream":true` 复现首段后断流。客户端会收到首段并报告传输错误，备用收包数不变。
4. 将 `muxwing.yaml` 的 `enabled: true` 改为 `enabled: false`，版本改为 `revision: demo-2`。等 `/health` 显示新版本，再请求只会走备用。试着写入 `max_attempts: 0`，网关会报告校验失败并继续使用有效版本。随后恢复有效文件。
5. 接入自有服务可复制 [upstream.yaml](examples/upstream.yaml)。替换 HTTPS 地址与真实模型名，分别注入私有的 `MUXWING_API_KEY` 和 `MUXWING_UPSTREAM_KEY`，执行 `./muxwing --check -c examples/upstream.yaml`，再用该文件重启。此后切换上游可以保持客户端地址、密钥和 `assistant` 不变。请勿将演示配置暴露到公网。

使用 [Node SDK 示例](README.md#run-the-offline-demo) 时设置 `maxRetries: 0`，避免客户端自动发起新请求。

## 运行与排查

- [路由配置](config/routing.example.yaml) 演示共享容量和标签限制。调用 `chat-model` 时，在请求中增加 `{"muxwing":{"routing":{"labels":{"workload":"general"}}}}`。
- 网关每 150 毫秒检查配置，最大 8 MiB。建议原子替换。文件凭据使用 `{source: file, name: /run/secrets/provider}`，轮换后同时更新 YAML 版本。环境变量、运行时、日志和共享状态设置变动需要重启。
- 探针为 `/health/live` 和 `/health/ready`。用 `--operator <调用者ID>` 指定独立的操作者，凭该调用者令牌访问 `/internal/control`、`/internal/metrics` 和 `/internal/usage`。同时限制管理路径的网络访问。公开探针返回的版本名不得包含秘密。
- 默认容量与熔断状态在进程内。视频任务保存在 `--state-dir` 指定的 SQLite 目录，默认 `.muxwing`。请限制访问权限并加密存储卷。可选 Cargo 功能为 `redis` 和 `google`。

## 许可证

Muxwing 采用 [Apache-2.0](LICENSE)。第三方组件保留各自的许可证，详情见安装包中的 `THIRD-PARTY.txt`。
