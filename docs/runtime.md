# Beehive 会话运行时

`beehive` 将会话历史、任务、定时唤醒和执行租约存储在 SQLite 中，本地附件和 Pi 检查点按内容存入 `blobs/`。`beehive serve` 提供通道 RPC 接口并执行到期任务，`beehive worker` 只执行共享存储中的到期任务。两种模式都可使用 [Cloudflare D1/R2](cloud.md)。

## 初始化和执行引擎

```bash
cargo build -p beehive-app -p beehive-qq --release --locked
export PATH="$PWD/target/release:$PATH"
beehive init --port 8790
beehive serve
```

默认数据目录为 `~/.local/share/beehive/`。可用 `--home` 或 `BEEHIVE_HOME` 指定其他目录。使用本地存储时，初始化会生成 `config.json`、`token`、`beehive.sqlite3` 和 `blobs/`。通道 RPC 的 Bearer Token 保存在 `token`，权限为 `0600`。HTTP 仅监听 `127.0.0.1`。

Pi 是默认引擎。服务从 `PATH` 查找 `pi`，也可通过 `BEEHIVE_PI_EXECUTABLE` 指定可执行文件。`BEEHIVE_PI_CWD` 指定 Pi 工作目录，默认为启动服务时的目录。Pi 使用当前用户已有的认证，必要时可设置 `BEEHIVE_PI_PROVIDER` 和 `BEEHIVE_PI_MODEL`。

初始化时使用 `--engine openai` 可选用 OpenAI 兼容引擎。endpoint 使用完整的 chat completions URL。需要认证时，将 API key 写入私有文件并设置 `BEEHIVE_OPENAI_KEY_FILE` 指向该文件。

```bash
beehive --home "$HOME/.local/share/beehive-openai" init --engine openai --port 8791
export BEEHIVE_OPENAI_ENDPOINT=https://api.openai.com/v1/chat/completions
export BEEHIVE_OPENAI_MODEL=gpt-4o-mini
export BEEHIVE_OPENAI_KEY_FILE="$HOME/.config/beehive/openai-key"
beehive --home "$HOME/.local/share/beehive-openai" serve
```

`new --engine` 可指定单个会话的引擎。若默认引擎为 Pi，可额外配置上述 OpenAI 变量来启用 `openai`。若默认引擎为 OpenAI，可额外设置 `BEEHIVE_PI_EXECUTABLE` 来启用 `pi`。

## 自动记忆

设置 `BEEHIVE_MEM0_URL`、`BEEHIVE_MEM0_KEY_FILE` 和 `BEEHIVE_MEM0_USER` 即可接入 Mem0。URL 使用本地回环 HTTP 地址。Pi 通过 `POST /search` 检索该用户的记忆。接入后默认启用写回，适用于 Pi 和 OpenAI 引擎。各会话共用 `BEEHIVE_MEM0_USER` 指定的记忆空间，Pi 检索时可以召回其他会话写入的记忆。

写回范围限于根会话中通过 CLI、QQ 等入口提交且有文本请求和文本回复的任务，包括等待后继续并完成的任务。手动创建的分支也属于子会话。单独的定时唤醒和 `/new`、`/model`、`/compact` 跳过写回。任务完成后，worker 通过同一存储的队列将用户请求和最终回复的原始文本提交到 `POST /memories`。连接故障、HTTP 408、429 和 5xx 通过现有调度重试，任务结果独立提交。Pi 检查点由会话存储单独保存。

Mem0 服务需接受带 `X-API-Key` 的 `POST /memories`，请求包含 `messages`、`user_id` 和 `metadata`。同一次写回的重试沿用任务 ID 作为 `Idempotency-Key`。如果服务在接受请求后连接中断，跨重试去重取决于服务是否处理该请求头。如果只需要检索，可设置 `BEEHIVE_MEM0_WRITEBACK=off` 关闭写回，Pi 仍可使用已有的 `/search`。使用共享存储的 worker 应配置同一个 Mem0 地址和用户。

`beehive history @beehive/memory` 可查询写回队列的执行记录。关停写回前已经入队的任务会继续等待配置了原 Mem0 地址和用户的 worker。

## 会话命令

```bash
beehive new research
task_id=$(beehive send research '总结今天的研究进展' --key research-001)
beehive task "$task_id"
beehive sessions --limit 20
beehive history research --after 0 --limit 50
beehive new research-branch --parent research --fork-at 1
beehive wake research --reason '检查任务进展'
beehive wake research --at '2026-12-14T09:00:00+08:00' --reason '整理晨间摘要'
```

`send` 返回任务 ID，`task` 查询其状态。`--key` 可用于安全重试同一次提交。`new --parent` 的分支继承父会话在指定序号及之前的事件，省略 `--fork-at` 时使用父会话当前序号。`sessions --after` 使用上一页末尾的会话 ID，`history --after` 使用上一页末尾的事件序号。`wake --at` 以 RFC 3339 时间创建单次触发；省略时间会立即进入可领取队列。

Pi 和 OpenAI 兼容引擎都提供 `beehive_session` 工具。运行中的会话可以创建子会话、发送消息、读取事件、安排唤醒、等待触发和回复任务。会话动作在当前轮次提交时生效。

## Pi 控制命令

Pi 引擎识别以下命令。执行器直接调用 Pi RPC，并将更新后的原生检查点保存在会话存储中。

| 命令 | 效果 |
| --- | --- |
| `/new` | 重置当前 Pi 上下文，保留 Beehive 事件历史 |
| `/model` | 查看当前及可用模型 |
| `/model provider/modelId` | 选择模型 |
| `/compact [摘要要求]` | 压缩 Pi 上下文 |

Pi 以当前系统用户权限运行，可使用读写文件、编辑和 shell 工具。仅向可信人员开放通道，检查工作目录和系统权限。

## 服务管理

单机运行时可安装 systemd 用户服务。先执行 `beehive init`，再使用稳定路径下的二进制安装服务。

```bash
beehive install-service
systemctl --user edit beehive
```

在覆盖配置中显式设置引擎路径和工作目录。根据本机实际路径修改以下示例。若使用云存储或 Mem0，也要在服务环境中配置相应变量。

```ini
[Service]
Environment=BEEHIVE_PI_EXECUTABLE=/home/user/.local/bin/pi
Environment=BEEHIVE_PI_CWD=/home/user/work
```

```bash
systemctl --user enable --now beehive
journalctl --user -u beehive -f
```

服务收到 SIGINT 或 SIGTERM 后停止，未完成任务可在租约过期后由其他执行器领取。连接同一存储的执行器应提供相同的引擎和所需工作环境。

## 通道 RPC

本机接口为 `POST http://127.0.0.1:8790/rpc`，使用 JSON-RPC 2.0 与 Bearer Token。请求示例可在已启动 `beehive serve` 的机器上运行。

```bash
token=$(cat "${BEEHIVE_HOME:-$HOME/.local/share/beehive}/token")
curl -s http://127.0.0.1:8790/rpc \
  -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":"request-1","method":"message.submit","params":{"session_id":"example","message":"你好","idempotency_key":"event-1"}}'
unset token
```

| 方法 | 参数 | 结果 |
| --- | --- | --- |
| `message.submit` | `message`、可选 `session_id`（默认 `main`）、可选 `idempotency_key` | `task_id` |
| `message.get` | `task_id` | 与 `beehive task` 一致的任务对象 |
| `message.cancel` | `task_id` | 仅可取消排队中的任务 |
| `runtime.status` | 空对象 | 默认引擎名称 `engine` 和可用方法 `methods` |

任务的 `state` 为 `queued`、`running` 或 `waiting` 时继续等待。终态为 `completed`、`failed` 或 `cancelled`。消息正文位于 `message.text`，有回复时读取 `result.text`。时间戳使用 Unix 毫秒。相同幂等键和相同输入会返回原任务 ID，重复使用键提交不同输入会返回冲突错误。

QQ 接入步骤见 [QQ 通道指南](qq-native.md)。
