# Beehive

Beehive 是用 Rust 实现的会话运行时。CLI 和 QQ 消息进入同一套存储和调度流程。执行进程按需加载会话，支持 Pi 和 OpenAI 兼容的 Chat Completions 接口。

```text
CLI ─────────────────────────┐
QQ ↔ beehive-qq ↔ /rpc ──────┤
                            ▼
                 sessions · events · wakeups
                   SQLite 或 Cloudflare D1
                            ↕
                  beehive serve / worker
                     ├── Pi / OpenAI
                     ├── 检查点与文件 → 本地目录 / R2
                     └── 后台记忆会话 → Mem0（可选）
```

## 快速开始

在 Linux 上使用 Rust 1.88+。默认引擎需要可执行且已登录的 Pi，已验证 Pi 1.5.2。也可以[配置 OpenAI 兼容引擎](docs/runtime.md#初始化和执行引擎)。

```bash
cargo build --release --locked
export PATH="$PWD/target/release:$PATH"
beehive init
beehive serve
```

在另一个终端进入仓库目录，提交第一条消息。

```bash
export PATH="$PWD/target/release:$PATH"
task_id=$(beehive send main '你好')
beehive task "$task_id"
beehive history main
```

默认的 `beehive serve` 在 `127.0.0.1:8790/rpc` 提供本机通道接口并同时执行任务。额外的执行节点可用 `beehive worker` 连接共享存储。命令行直接访问存储，提交后需要有运行中的执行进程才能得到回复。

## 二进制和容器

[GitHub Actions](.github/workflows/build.yml) 在 Linux amd64 和 arm64 上分别构建 `beehive` 和 `beehive-qq`。每个平台提供一个 `.tar.gz` 和对应的 `.sha256`，可用 `sha256sum -c beehive-linux-amd64.tar.gz.sha256` 校验。直接运行二进制需要兼容 Ubuntu 24.04 的 glibc 环境，并自行配置执行引擎。

| 触发方式 | 构建和发布 |
| --- | --- |
| PR 或手动运行 | 执行检查，上传二进制到 Actions Artifacts，构建镜像并测试 Pi 和本机 RPC |
| 推送到 `main` | 检查通过后发布 GHCR 多架构镜像，标签为 `latest` 和 `sha-<完整提交哈希>` |
| 推送版本标签（如 `v0.3.0`） | 发布同名镜像和提交哈希标签，将两套二进制包及校验文件附到 GitHub Release，保留现有 `latest` |

镜像内置 Pi 1.5.2，以非 root 用户运行。首次启动时初始化数据卷并在 Pi 中使用 `/login` 登录，退出 Pi 后启动服务。

```bash
image=ghcr.io/a48zhang/beehive:latest
docker run --rm -v beehive-data:/home/node/.local/share "$image" beehive init
docker run --rm -it -v beehive-pi:/home/node/.pi "$image" pi
docker run -d --name beehive -v beehive-data:/home/node/.local/share \
  -v beehive-pi:/home/node/.pi -v beehive-work:/workspace "$image"
docker exec beehive beehive send main '你好'
docker exec beehive beehive history main
```

RPC 只监听容器本机。另起 QQ 容器时使用 `--network container:beehive` 并挂载同一个数据卷，按 [QQ 指南](docs/qq-native.md) 初始化和配置。需要本地构建镜像时，在仓库根目录执行 `cargo build --release --locked`，再运行 `docker build -f Dockerfile -t beehive:local target/release`。

## 运行机制

- 会话可从已有历史的指定版本分叉。不同会话能并行执行，同一会话同时只持有一个有效执行租约。
- Agent 通过 `beehive_session` 工具创建子会话、传递消息并等待结果。等待期间释放执行槽。
- 执行器退出后，租约到期可重新领取。上下文包含已记录的工具事件。外部操作可能已经生效，恢复时应先核实结果。
- Pi 检查点和长期记忆分别保存。启用 Mem0 后，根会话的成功问答通过后台会话异步写回。

## 使用指南

- [运行时、引擎、记忆、会话命令和 systemd](docs/runtime.md)
- [QQ 机器人、白名单、附件和投递恢复](docs/qq-native.md)
- [Cloudflare D1 与 R2 存储](docs/cloud.md)

## 开发与测试

`crates/beehive-core` 定义会话、事件和存储契约。`beehive-worker` 负责租约和调度，`beehive-engine` 负责执行。存储实现位于 `beehive-sqlite` 和 `beehive-cloud`，Cloudflare Worker 位于 `cloudflare/`。`beehive-app` 提供 CLI 和 RPC，`beehive-channel` 与 `beehive-qq` 负责通道协议和 QQ 接入。

测试需要 Python 3、Node.js 24、Rustfmt 和 Clippy。运行 `./scripts/check.sh` 执行格式检查、静态检查和测试。测试使用本地模型、QQ 和云存储模拟服务。
