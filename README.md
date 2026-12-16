# warp-pool (Docker)

zen-node `warp-pool` 单文件部署的 Docker 镜像：`opencode2api` 匿名网关 + 外部 `wgcf`/`wireproxy` 预注册 WARP 池。GitHub Actions 自动构建并推送到 GHCR。

- 镜像：`ghcr.io/2061969365/warp-pool-docker:latest`
- 架构：`linux/amd64`
- 基线：`node:22-bookworm-slim`
- 内置：`wireproxy`、`wgcf`（zen-node-assets `v2026.12.02`）、`opencode2api v1.5.2-o2a.1`，均按固定 sha256 校验

## 快速开始

```bash
docker run -d --name warp-pool \
  -p 8080:8080 \
  -e NODE_TOKEN='换成你自己的长随机口令' \
  -e WARP_POOL_SIZE=4 \
  -v warp-pool-data:/data \
  ghcr.io/2061969365/warp-pool-docker:latest
```

首次启动会注册 WARP 账户、拉起 `wireproxy` 池并写入 `/data/.zen`，需要出网。

### docker compose

```bash
cat > .env <<'EOF'
NODE_TOKEN=换成你自己的长随机口令
EOF
docker compose up -d
```

## 端口

| 端口 | 用途 |
| --- | --- |
| `8080` / `$PORT` | 对外网关：`/healthz`、`/health`、`/v1/*`（OpenAI 兼容）、管理接口 |
| `18081` / `$ZEN_PORT` | 内部 opencode2api 网关，仅 `127.0.0.1` |
| `18080+` / `$EGRESS_PORT` | 内部 WARP 代理池，仅 `127.0.0.1` |

只需映射 `8080`（或自定义 `PORT`）。

## 主要环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PORT` | `8080` | 对外监听端口 |
| `NODE_TOKEN` | 内置默认口令 | 管理接口 Bearer 口令，务必覆盖 |
| `LOG_DIR` | `/data/.zen` | 数据、日志、WARP 池状态目录 |
| `WARP_POOL_SIZE` | `4` | WARP 池大小（1–8） |
| `OPENCODE2API_ANON_UPSTREAM` | `https://opencode.ai/zen` | 匿名上游 |
| `PUBLIC_URL` | 自动学习 | 对外访问地址 |
| `EGRESS_MODE` | `auto` | `auto` 走 WARP，`direct` 直连 |
| `ROTATE_429_THRESHOLD` | `1` | 连续 429 达到阈值后轮换（0 关闭） |
| `ROTATE_INTERVAL_SEC` | `0` | 定期轮换出口 IP（秒，0 关闭） |

其余参数见 `index.js` 顶部配置区。

## 接口

- `GET /healthz`：存活探针
- `GET /health`：网关健康、出口 IP、WARP 池状态、探测结果
- `/v1/*`：OpenAI 兼容数据面（SSE 透传）
- `GET /_zen/node/v1/status|manifest|logs`：管理接口，需 `Authorization: Bearer $NODE_TOKEN`
- `POST /_zen/node/v1/start|stop|restart|rotate|reload|apply|update|rollback`

```bash
curl -s http://127.0.0.1:8080/healthz
curl -s -H "Authorization: Bearer $NODE_TOKEN" http://127.0.0.1:8080/_zen/node/v1/status
```

## 构建

```bash
docker build -t warp-pool .
```

推送 `main` 或 `v*` tag 时，工作流 `.github/workflows/docker.yml` 会自动构建推送：

- `ghcr.io/2061969365/warp-pool-docker:latest`
- `ghcr.io/2061969365/warp-pool-docker:2026.12.14.6`
- `ghcr.io/2061969365/warp-pool-docker:sha-xxxxxxx`

构建后还会启动容器探测 `/healthz` 做 smoke test。

> 内置二进制均为 `linux/amd64`，镜像仅发布 `amd64`。

## 注意

- 容器以非 root 用户 `node` 运行；使用宿主机目录挂载时先 `chown -R 1000:1000 ./data`。
- 默认管理口令公开在源码中，请务必通过 `NODE_TOKEN` 覆盖。
