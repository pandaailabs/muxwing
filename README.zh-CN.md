# Muxwing

[English](README.md) · [v0.1 兼容矩阵](docs/compatibility-v0.1.md) · [安装与回退](docs/DISTRIBUTION.md)

Muxwing 是面向 OpenAI 客户端的自托管 Rust 网关。应用固定使用一个逻辑模型名，网关按能力、标签、容量、优先级和账号权重选择上游。一次请求中的所有尝试共用截止时间。向客户端发出内容后，网关不会拼接其他模型的响应。

默认只需一个进程和一份 YAML。已验证的能力和限制见[兼容矩阵](docs/compatibility-v0.1.md)。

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
