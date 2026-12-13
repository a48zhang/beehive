# Cloudflare 存储

Cloudflare Worker 通过 `POST /store` 提供远程存储操作，并通过 `GET/PUT /blobs/<sha256>` 读写文件。D1 保存会话、事件和唤醒租约，R2 保存按 SHA-256 寻址的附件和检查点。运行 Pi 或 OpenAI 兼容引擎的 `beehive worker` 进程可以部署在自己的机器上，多个进程可使用同一套 D1/R2 存储。

## 部署存储服务

从仓库根目录进入 `cloudflare/`，使用已登录且有权创建 D1、R2 和 Workers 资源的 Wrangler。

```bash
cd cloudflare
npx wrangler login
npx wrangler d1 create beehive
npx wrangler r2 bucket create beehive-blobs
```

将 `wrangler.toml` 里的 `database_id` 替换为 D1 命令输出的 ID。若更改了数据库或存储桶名称，同时更新配置里的名称。应用 SQL 迁移并部署 Worker。

```bash
npx wrangler d1 migrations apply beehive --remote
npx wrangler deploy
```

生成专用的访问令牌，并保存于 Worker Secret。下面使用 Bash 和 OpenSSL。

```bash
umask 077
token_dir="${XDG_CONFIG_HOME:-$HOME/.config}/beehive"
mkdir -p "$token_dir"
token_file="$token_dir/cloud.token"
openssl rand -hex 32 > "$token_file"
npx wrangler secret put BEEHIVE_CLOUD_TOKEN < "$token_file"
```

该令牌可读写整个部署的存储。将令牌文件存放在私有目录中，将 Worker URL 和文件路径交给可信执行进程。请使用部署命令输出的 HTTPS URL。

## 连接运行时

```bash
export BEEHIVE_CLOUD_URL="https://beehive-store.<你的子域名>.workers.dev"
export BEEHIVE_CLOUD_TOKEN_FILE="${XDG_CONFIG_HOME:-$HOME/.config}/beehive/cloud.token"

beehive init --engine pi
beehive serve
```

`serve` 在本机提供 通道 RPC 并运行执行进程。只需要运行执行进程的机器可以使用 `beehive worker`。引擎所需的 Pi 配置、模型凭据和运行权限配置在执行进程所在的机器上。Cloudflare 存储令牌和供 `beehive-qq` 使用的本机 RPC 令牌分别配置。

在另一终端使用相同的存储配置提交消息并查询历史。为消息指定稳定的 `--key`，即可在重试同一会话和消息时取回原任务 ID。

```bash
task_id=$(beehive send demo "你好" --key demo-first-message)
beehive history demo
beehive task "$task_id"
```

附件与检查点的单个 blob 上限为 16 MiB。存储 RPC 请求上限为 1 MiB。

## 本地验证

在仓库根目录运行以下命令。测试使用 Node.js 24 的 SQLite 和内存 R2 绑定，覆盖鉴权、租约、幂等提交、会话协作和 blob 校验。

```bash
node --test cloudflare/test/store.test.mjs
```

使用同一套本地绑定验证 Rust 客户端通过 HTTP 访问存储。

```bash
cargo test -p beehive-cloud --test http_roundtrip
```
