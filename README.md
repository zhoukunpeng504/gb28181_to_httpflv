# GB28181 to HTTP-FLV

将 GB28181 设备的 **RTP over TCP / PS** 流转换为可通过 HTTP 拉取的 PS 和 FLV 流。

```text
播放器 ── HTTP-FLV ──▶ httpflv :8008 ── HTTP-PS ──▶ forwarder-go :8019
                          │                           │
                    PyAV 解复用 / 封装           调用外部信令 API 点播
                    Redis 协调订阅者             接收 RTP 并拼接 PS
                                                      ▲
                                              GB28181 设备 / 媒体网关
```

> 本仓库是媒体流转换组件，不包含 SIP 注册、设备目录或信令服务器。需要先有可用的 GB28181 信令服务及设备。当前收流实现支持 **RTP over TCP（2 字节长度前缀）**；UDP 模式取流未实现。

## 组成

| 路径 | 作用 |
| --- | --- |
| [`services/forwarder-go`](services/forwarder-go) | 调用信令接口、接收 RTP、输出 HTTP-PS；同一设备通道可复用一路上游流 |
| [`services/httpflv`](services/httpflv) | 从 HTTP-PS 拉流，通过 PyAV 转为 HTTP-FLV；使用 Redis 协调收流进程和客户端队列 |
| [`compose.yaml`](compose.yaml) | Linux 主机网络部署示例，包含 Redis |
| [GitHub Actions](.github/workflows/ci.yml) | Go 竞态测试、Python 语法检查及两个镜像的构建检查 |

Go 服务按设备和通道分配 RTP / RTCP TCP 端口，按 RTP marker 位和 PS 起始码组帧。客户端退出或超时后停止点播并释放端口。FLV 服务用 PyAV 读取 PS；H.265 视频会尝试转为 H.264，实际效果取决于设备编码、PyAV 中 FFmpeg 的编码能力及播放器支持情况。

## 前置条件

- 可提供 RTP over TCP / PS 的 GB28181 设备或媒体网关。
- 一个实现下文点播接口的信令服务；建议同时实现停止点播接口。
- Docker Compose 部署：Linux 主机、Docker Engine 和 Compose 插件。示例使用 `network_mode: host`，让设备直接回推到动态 RTP 端口。
- 本机开发：Go 1.22+、Python 3.11、Redis；`httpflv` 的工作进程需要支持 `fork` 的类 Unix 系统。

## 快速开始：Docker Compose

1. 准备信令服务和设备，在仓库根目录复制配置：

   ```bash
   cp .env.example .env
   ```

2. 修改 `.env`：

   ```dotenv
   RECV_RTP_IP=192.168.1.10
   INVITE_API=http://127.0.0.1:5061/api/invite_camera
   CANCEL_INVITE_API=http://127.0.0.1:5061/api/cancel_invite_camera
   ```

   `RECV_RTP_IP` 必须是设备能访问的本机 IP。点播 API 地址必须从运行容器的主机可访问。没有取消接口时可将 `CANCEL_INVITE_API` 留空，但需由信令服务自行清理会话。

3. 启动并查看日志：

   ```bash
   docker compose up --build -d
   docker compose logs -f forwarder httpflv
   ```

4. 查看状态并播放，把地址中的设备 ID 和通道 ID 换成实际值：

   ```bash
   curl http://127.0.0.1:8019/status
   ffplay 'http://127.0.0.1:8008/play.flv?cam_url=gb28181%3A%2F%2F34020000001320000001%2F34020000001320000002'
   ```

   可用其他支持 HTTP-FLV 的播放器打开相同地址。浏览器的原生 `<video>` 标签通常不能直接播放 FLV，需要具备 FLV 解复用能力的播放器。

5. 使用 `docker compose down` 停止服务。

示例占用主机 **8008/TCP、8019/TCP、6379/TCP**，
并从 `25000–55000/TCP` 选择 RTP 端口。
Redis 仅绑定回环地址，使用第 8 号数据库；
服务启动不会执行 `FLUSHDB`。
防火墙应允许设备访问实际分配的收流端口；
可缩小 `PORT_START` / `PORT_END`，
但两者差值至少为 100。

## 信令接口约定

客户端首次请求某一路流时，`forwarder-go` 向 `INVITE_API` 发起 HTTP POST。默认发送 JSON；`INVITE_POST_TYPE=FORM` 时发送表单。字段为：

```json
{
  "cam_url": "gb28181://34020000001320000001/34020000001320000002",
  "play_ip": "192.168.1.10",
  "play_port": 25000,
  "mode": "TCP"
}
```

信令服务需要让设备把该通道的 RTP over TCP 推送到 `play_ip:play_port`，每个 RTP 包前带网络字节序的 2 字节长度。HTTP 状态码 `>=400` 被视为点播失败；当前服务不会解析响应 JSON 中的业务状态码。最后一个订阅者退出时，服务以相同字段 POST 到 `CANCEL_INVITE_API`；显式设为空可跳过取消请求。

本仓库不提供 SIP 服务。将已有平台的点播 / 停止点播 API 映射到上述字段即可接入；如果上游只支持 UDP 或其他私有协议，需要先在上游完成适配。

## 播放地址

将 `{设备ID}`、`{通道ID}` 换为 2–20 位数字。流式响应会持续到客户端断开或上游超时。

| 输出 | 地址 | 说明 |
| --- | --- | --- |
| HTTP-PS | `http://主机:8019/http_rtp/{设备ID}/{通道ID}.ps` | 直接查看收到的 PS |
| HTTP-PS | `http://主机:8019/gb28181/{设备ID}/{通道ID}.ps` | 同一服务的别名 |
| HTTP-FLV | `http://主机:8008/play.flv?cam_url=gb28181%3A%2F%2F{设备ID}%2F{通道ID}` | 推荐地址，`cam_url` 应 URL 编码 |
| HTTP-FLV | `http://主机:8008/urlmode/{设备ID}/{通道ID}.flv` | 无查询参数的地址 |

HTTP-PS 地址的 `.ps` 可省略或以 `/` 结尾。`httpflv` 也接受 `cam_url` 为直接可访问的 HTTP-PS URL。对直接 URL，请自行确保来源可信。`httpflv` 还保留 `.ts` / `.m2ts` 路由，本文以 HTTP-FLV 为主要使用方式。

## 配置项

### forwarder-go

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `LISTEN_PORT` | `8019` | HTTP-PS 监听端口 |
| `RECV_RTP_IP` | `127.0.0.1` | 告知信令服务的 RTP 接收 IP，部署时通常需修改 |
| `INVITE_API` | `http://127.0.0.1:5061/api/invite_camera` | 点播 API |
| `CANCEL_INVITE_API` | `http://127.0.0.1:5061/api/cancel_invite_camera` | 停止点播 API；显式设为空则跳过 |
| `INVITE_POST_TYPE` | `JSON` | `JSON` 或 `FORM` |
| `RTP_MODE` | `TCP` | 当前仅支持 `TCP` |
| `PORT_START` / `PORT_END` | `25000` / `55000` | RTP / RTCP 端口范围，仅取偶数起始端口 |
| `MAX_SESSIONS` | `9000` | 最大 HTTP 客户端会话数，超出返回 503 |
| `MULTIPLEX` | `true` | 同一设备通道的多个客户端是否共用一路上游 |
| `KEY_FRAME_WAIT` | `0s` | 中途加入时等待关键帧的最长时间；`0s` 表示不等待 |
| `FIRST_FRAME_TIMEOUT` / `IDLE_TIMEOUT` | `10s` / `5s` | 等待首帧 / 流中断的超时 |
| `INVITE_TIMEOUT` | `3s` | 信令接口请求超时 |

时长配置使用 Go duration 格式，如 `5s`、`500ms`。`GET /status` 返回 `active_sessions`、`active_streams`、`streams` 等 JSON 状态，可区分在线客户端数与实际取流路数。

### httpflv

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `HTTPFLV_PORT` | `8008` | HTTP-FLV 监听端口 |
| `FORWARD_IP` | `127.0.0.1` | `forwarder-go` 的可访问 IP |
| `FORWARD_PORT` | `8019` | `forwarder-go` 的 HTTP 端口 |
| `REDIS_URL` | `redis://127.0.0.1:6379/8` | Redis 地址，建议使用独立数据库 |
| `GOPSIZE` / `GOP_SIZE` | `50` | H.265 转码时的输出 GOP 大小 |

`httpflv` 用 Redis 保存进程间队列和订阅状态，在 `/data/http_ps_streamer` 写运行日志。生产环境应为 Redis 配置适当的访问限制和容量。同一台主机不要在多个独立 `httpflv` 实例间共用同一个 Redis 数据库，因为进程 ID 与本地工作进程生命周期有关。

## 本机运行与开发

先启动 Redis，并确保信令 API 可访问。在两个终端分别运行：

```bash
cd services/forwarder-go
RECV_RTP_IP=192.168.1.10 \
INVITE_API=http://127.0.0.1:5061/api/invite_camera \
CANCEL_INVITE_API=http://127.0.0.1:5061/api/cancel_invite_camera \
go run .
```

```bash
cd services/httpflv
python3.11 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
REDIS_URL=redis://127.0.0.1:6379/8 FORWARD_IP=127.0.0.1 python server.py
```

`httpflv` 使用多进程和本地守护进程启动工作任务，需为 `/data/http_ps_streamer` 与 `/tmp` 提供写权限。CPU 转码 H.265 会增加计算负载；设备能输出 H.264 时可优先使用 H.264。

## 验证与排障

```bash
(cd services/forwarder-go && go test -race ./...)
python3 -m compileall -q services/httpflv
```

- `/status` 可访问但无画面：检查 `INVITE_API` 返回状态、`RECV_RTP_IP` 是否可从设备访问、RTP 端口范围及信令服务的 TCP 模式。
- HTTP-PS 有数据但 HTTP-FLV 无画面：检查 `docker compose logs httpflv`、Redis 连接和摄像机编码；也可用 `ffplay` 检查 PS 地址。
- 多客户端播放：默认 `MULTIPLEX=true`，同一路通道共用一次信令点播；`active_sessions` 可能大于 `active_streams`。
- `httpflv` 未收到流数据约 10 秒后会断开该客户端；Go 服务首帧和闲置超时可通过配置调整。

GitHub Actions 在 push、pull request 和手动触发时运行 Go 竞态测试、Python 语法检查及两个 Docker 镜像的构建检查。推送 `v*` 标签且检查通过后，会使用仓库自带的 `GITHUB_TOKEN` 将两个镜像发布到 GitHub Container Registry，标签与 Git 标签一致，例如 `ghcr.io/组织名/仓库名-forwarder-go:v1.0.0` 和 `ghcr.io/组织名/仓库名-httpflv:v1.0.0`。

## 许可证

本项目按GPL V3 发布。

使用前请同时核对 PyAV、FFmpeg、Redis、Go 依赖及所用播放器各自的许可证。
