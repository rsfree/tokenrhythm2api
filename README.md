# trpool — TokenRhythm 号池网关

[![Release](https://img.shields.io/github/v/release/rsfree/tokenrhythm2api)](https://github.com/rsfree/tokenrhythm2api/releases)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

把多个 `sk_tr_` 密钥池化成一个入口：**客户端只认一把 key，网关负责选号、换号、冷却、记账。**

调度骨架来自 `workbuddy2api`（候选过滤 → 短名单加权抽签 → 熔断冷却 → 粘性会话 → 请求归档 → 容量规划），
但**整条逆向层被删掉了**：tokenrhythm 本身就是 OpenAI/Anthropic 兼容的纯 API，
不需要 OAuth 设备码、客户端指纹伪造、协议桥接、行为上报。剩下的只有一条主干：

```
鉴权 → 选号 → 透传 → 换号 → 记账
```

零外部依赖（`go.mod` 只有 module 声明）、单二进制、前端 `go:embed` 进可执行文件。

---

## 架构

```
                        ┌──────────────────────────────────────────┐
   client (sk-trpool-)  │  server: 鉴权 → body 限流 → 选号 → 透传  │
   ───────────────────► │            │            │            │   │
                        │            ▼            ▼            ▼   │
                        │      livecfg       pool(lease)     reqlog │
                        │   热更新密钥表   在途/冷却/粘性    环形+归档│
                        └────────────┬─────────────┬──────────────┘
                                     │             │
              ┌──────────────────────┴──┐   ┌──────┴───────────────┐
              │ upstream.Client         │   │ scheduler (5s tick)  │
              │ 单 http.Client、无重试  │   │ 探活 / 价目表 / 落盘  │
              └───────────┬─────────────┘   └──────┬───────────────┘
                          │                        │
                          ▼                        ▼
                 tokenrhythm.studio        data/state.json
                 (sk_tr_* 多账号)          data/requests/*.jsonl
```

组件边界刻意做窄，一个包只解决一件事：

| 包 | 职责 | 不知道什么 |
|---|---|---|
| `internal/upstream` | 收发 HTTP，构造/剥离头部 | 不知道有几个号、不知道该重试 |
| `internal/pool` | 号状态机、选号、冷却、熔断、粘性、活跃窗口与弹性 | 不知道 HTTP 长什么样 |
| `internal/fault` | 把状态码 + body 判成失败类别 | 不知道号的存在 |
| `internal/server` | 鉴权、重试循环、SSE 透传、记账 | 不知道号为什么被选出来 |
| `internal/reqlog` | 环形缓冲 + JSONL 归档 | 不知道调度策略 |
| `internal/scheduler` | 5s 巡检：探活、刷价目表、落盘 | 不参与请求路径 |

所以"换个上游"只改 `upstream`，"换套选号算法"只改 `pool`——两侧互不牵连。

---

## 快速开始

### 1. 首次启动会自动生成配置

```bash
go build -o trpool ./cmd/trpool
./trpool -config config.json
```

```
已生成默认配置 config.json（含随机密钥，权限 600）
  admin_key  = sk-trpadmin-8f3c1a...
  client_key = sk-trpool-2b9e04...
trpool dev 启动：listen=:8787 upstream=https://tokenrhythm.studio 号池=0 client_key=1
```

固定 `config.json` 里只有"能公开的东西"（策略、阈值、路径），密钥优先读环境变量：

```bash
export TRPOOL_ADMIN_KEY="sk-trpadmin-$(openssl rand -hex 12)"
export TRPOOL_CLIENT_KEYS="sk-trpool-$(openssl rand -hex 16)"
```

### 2. 灌号（池子非空时忽略，不会重复导入）

```bash
TRPOOL_KEYS="账号A=sk_tr_xxx=100,账号B=sk_tr_yyy=50" ./trpool -config config.json
#                                     ↑ 名称=密钥=充值额（¥，可省）
```

### 3. 打开面板

```bash
open "http://127.0.0.1:8787/panel"     # Bearer admin_key，也支持 ?token=<admin_key>
```

### Docker

```bash
export TRPOOL_ADMIN_KEY=... TRPOOL_CLIENT_KEYS=...
docker compose up -d                    # 自己构建
```

```bash
docker run -d --name trpool --restart unless-stopped \
  -p 8787:8787 \
  -e TRPOOL_ADMIN_KEY="sk-trpadmin-..." \
  -e TRPOOL_CLIENT_KEYS="sk-trpool-..." \
  -v "$PWD/data:/data/data" \
  ghcr.io/rsfree/tokenrhythm2api:latest
```

> 镜像 tag 与 git tag 同版本但**不带 `v` 前缀**（`v0.0.4` → `:0.0.4`），另有 `:latest` 和 `:sha-<7位>`，
> 三者来自同一次构建（digest 相同）。当前只构建 **linux/amd64**。
>
> 镜像带 OCI 标签，可反查构建来源：`docker image inspect <image> --format '{{index .Config.Labels "org.opencontainers.image.revision"}}'`。

**生产部署（反代、升级回滚、排障、安全清单）见 [`DEPLOY.md`](DEPLOY.md)**；
宿主机 nginx 配置与四个不能改错的设置见 [`deploy/nginx/README.md`](deploy/nginx/README.md)。

---

## 客户端接入

把 `base_url` 指到网关、`api_key` 换成 client key，协议完全透传：

```python
from openai import OpenAI

client = OpenAI(
    api_key="sk-trpool-xxxx",           # 网关下发的，不是 sk_tr_
    base_url="http://127.0.0.1:8787/v1",
)
print(client.chat.completions.create(
    model="qwen3.8-flash",
    messages=[{"role": "user", "content": "你好"}],
).choices[0].message.content)
```

| 协议 | 路径 |
|---|---|
| OpenAI | `/v1/chat/completions`、`/v1/embeddings`、`/v1/models` |
| Anthropic | `/v1/messages` |
| 视频 | `/v1/videos/generations`、`/v1/videos/{id}`、`/v1/videos` |
| 决策 | `/v1/decision`、`/v1/systemone` |

`stream: true` 按 SSE **逐行透传**，不改缓冲、不攒包；静默超过 `server.stream_keepalive`（默认 15s）
补一行 `: keepalive` 注释帧，防止中间反代按空闲超时掐断（SSE 规范里以 `:` 开头的行就是注释，SDK 会跳过）。

### 响应头与响应体：不回任何渠道信息

网关**不返回** `X-Trpool-*` 系列（号名、第几次尝试、上游 trace_id 全部去掉），
也**不透传上游的任何响应头**。上游头曾是黑名单转发（只挡 hop-by-hop），
实测 `/v1/models` 会把上游的 `Content-Security-Policy`（里面列着它的前端域名、
阿里云 OSS、飞书、验证码源）、`X-Tr-Frontend-Commit`（上游构建 commit）、
`X-Trace-Id`、`Server` 一并送给调用方——那是实打实的渠道泄露。

现在白名单只放行这四类：

| 头 | 为什么留 |
|---|---|
| `Content-Type` | 客户端必须能区分 JSON 与 `text/event-stream` |
| `Content-Disposition` | 文件下载的文件名 |
| `Range` 相关（`Content-Range`、`Accept-Ranges`） | 分片下载 |

`Retry-After` **不在白名单里**：上游给的可能是不合规的 HTTP-date 或离谱的大数，
由错误出口按 canonical 归一成秒后再设置（限流 60 / 过载 30 / `api_error` 5，
`insufficient_quota` 不给），不让它原样穿过去。

其余一律丢弃。排障需要的信息（是哪个号、第几次、上游 trace）都在面板「运行日志」
与 `data/requests/*.jsonl` 里，客户端按 `error.code`（13 个 canonical 之一，见下节）判断即可。

**body 也过一遍脱敏**（`internal/redact`）。上游在自己 JSON 里塞了不少"这不是给客户看的"字段：

| 删掉的字段 | 它是什么 |
|---|---|
| `trace_id` / `traceId` | 上游链路 ID，能拿去上游工单系统对账 |
| `cost_cny` / `billing_pending` / `billing` | **这笔请求在上游的真实扣费 = 你的进货价** |
| `input_price_per_million` 等 11 个价目字段、`pricing` 系列 | `/v1/models` 里整张进货价目表 |
| `owned_by` 的取值 | 上游品牌名，改成中性的 `system`（字段本身保留） |

文本里出现的上游域名（402 那句"充值地址：`https://<上游>/account/recharge`"、
错误 message 里的文档链接）替换成 `[hidden]`。网络错误对外只回
「上游连接失败，请稍后重试」，不再带 `Get "https://…": dial tcp …` 这种原始错误。

要点：

- **脱敏在记账之后**。`cost_cny` 是本地成本口径（`usage.Parse` 的 `Direct`），
  先洗再算只会把每笔成本记成 0。流式同理：先 `scanUsageLine` 再替换那一帧。
- **`owned_by` 只能改值不能删**。openai SDK 的 `Model` 里它是必填字段，
  删了客户端解析 `/v1/models` 会抛 ValidationError。
- 只处理 JSON；非 JSON 响应体（文件、视频二进制）只做域名替换，不动结构。
- 超过 32MB 的体、以及 `Content-Type` 不是 JSON 的，不重新序列化，避免无谓开销。
- 面板与 `data/requests/*.jsonl` **保留原文**——运营侧要能用这些字段排障。

### 出站请求：不带网关自己的身份

反方向同样要收：**不能把"我是一池子号"写在请求里发给上游**。

| 出站头 | 处理 | 为什么 |
|---|---|---|
| `User-Agent` | 默认**透传客户端 UA**；客户端没带（探活/预热/刷价目表）才用内置 SDK 形态兜底 | 老实现写死 `trpool/2 (+github 仓库地址)`：同一出口 IP 上 20 个号全用这一个字符串，等于自报号池 |
| `X-Forwarded-For` / `X-Real-IP` / `Forwarded` / `CF-Connecting-IP` / `True-Client-IP` 等 | 全部剥掉 | 那是终端用户的 IP。上游本来不该知道"这个号的请求来自哪些 IP"，而一批号轮流带着同一拨客户端 IP，恰好证明这些号被同一个人攥着 |
| `Via` / `X-Via` / `X-Proxy-Id` | 剥掉 | 代理链痕迹 |
| `Origin` / `Referer` / `Cookie` | 剥掉 | 写的是**网关自己**的域名与面板会话，转上去等于把中转站地址报给上游 |
| `OpenAI-Beta` / `Anthropic-Version` / `X-Request-Id` / `Idempotency-Key` | 照常转发 | 正常 API 调用的组成部分，剥了反而更像异常流量 |

需要固定 UA（上游按 UA 做准入时）就配 `upstream_user_agent` 或 `TRPOOL_UPSTREAM_UA`，
但别填 `trpool/xxx` 这种可识别的字符串。面板「配置」页会显示当前策略。

---

## 调度

`Acquire` 的判定顺序，每一层解决一个具体问题：

| 优先级 | 规则 | 为什么 |
|---|---|---|
| ① 视频任务粘性 | `task_id → key`，查询必须回创建者，冷却中也回 | 上游只认创建者，换号就 404 |
| ② 同号重试 | 供应链限流（`UPSTREAM_RATE_LIMITED`）时优先回原号 | 换号救不了，退避后同号才有效 |
| ③ 全局在途上限 | 超过 `max_in_flight_global` 时排队等释放 | 防止把上游打出持续 429 |
| ④ 会话粘性 | 同一段对话尽量落在同一个号 | 命中上游 prompt cache |
| ⑤ 活跃窗口 | 只从窗口内的号里选（窗口自愈 + 429 弹性） | 集中使用少数号，让每个号更快用透 |
| ⑥ 权重抽签 | 短名单（`top_k`）内按权重随机 | 余额多的多用，久置的补偿 |
| ⑦ 兜底 | 全池冷却时挑"最早恢复"的号试一次 | 冷却是按时间恢复的，让真实请求去验证 |

越界即退出，不会层层叠加成"看起来选了 A 实际选了 B"。

### 会话粘性：省钱的那一项

上游各家的 prompt cache **按账号隔离**，会话一旦被打散到不同号，缓存永远命中不了。
价目表里的差价是实打实的：

| 模型 | 输入 | 缓存命中 |
|---|---|---|
| glm-5.1 | ¥8/M | ¥2/M |
| kimi-k2.6 | ¥6.5/M | ¥1.3/M |

指纹取法（按优先级）：

1. 显式会话标识 —— OpenAI 的 `user`、Anthropic 的 `metadata.user_id`、`conversation_id`
2. 否则用 `system` + 首条 `user` 的内容（`prefix_affinity`，默认开）

TTL 默认 30 分钟，表上限 2000 条（超了淘汰最久未用）。**粘住的号出事（冷却 / 余额触底 /
模型被封禁）会自动退让**，不会把会话卡死；下一次请求重新粘到能服务该模型的号上。

### 活跃窗口：100 个号只动用 12 个

号池大起来之后，"全池平分"是个陷阱：100 个号各摊 1% 的流量，每个号都慢慢热、
慢慢撞限流，谁也用不透；余额也是散在 100 个号上，跑空哪个都得单独补。

`fixed` 模式把号分成两层：

| 层 | 数量 | 作用 |
|---|---|---|
| 活跃窗口 | `size`（例：12） | 只有这些号参与派单 |
| 备胎 | 其余 | 待命，不消耗流量 |

窗口是**自愈**的，掉一个补一个：

```text
12 个在用 → 某个号 401/402/余额跑空 → 当场从备胎里补 1 个 → 仍是 12 个在用
```

补号时机不是"下一笔请求进来时"，而是**判定失效的那一刻**（`Release` / 记账 / 探活 /
5 秒巡检都会触发 `refreshBatchLocked`），中间不会出现"只剩 11 个能用"的空档。
余额判断看的是记账（`SpentCNY ≥ Budget`），不用等服务端返回 402。

面板总览的「活跃窗口」一行会直接写出 `12 个在用 / 目标 12` 和 `96 个号 · 可用 88`；
如果可用号本来就不够（比如 100 个号里有 95 个失效），会显示 `缺 N 个` 而不是假装健康。

![活跃窗口与弹性扩容](docs/screenshots/overview.png)

> 20 个号、窗口 12：截图这一刻有 6 个号在 429 冷却 / 1 个欠费停用，
> 窗口已经弹性扩到 15，池子里可用 16——补号与扩容同时发生在同一次巡检里。

### 弹性：429 变多就多开，稳了再退

`batch.elastic.enabled` 打开后，窗口在 `[size, max_size]` 之间浮动：

| 信号 | 动作 |
|---|---|
| 窗口内 429 占比 ≥ `trigger_rate`（默认 15%），且样本够（≥ `min_samples`，或 ≥ `min_hits` 次 429） | `extra += step`，最多到 `max_size` |
| 连续 `stable`（默认 5 分钟）没有新的 429，且距上次扩容 ≥ `hold` | `extra -= decay_step`，退到 0 为止 |

两个防止抖动的约束：

- **一个统计窗口最多扩一次**（`window` 同时是最小间隔），否则一波"每个请求都撞 429"
  会连着几轮把池子拉到上限；
- **缩容只退空闲号**，且中间只要再出现 429 就立刻停手——不会刚退完又扩。

只统计**按号限流**的 429（上游 `RATE_LIMITED`）：那是这个号的次数窗口满了，多开号确实
能加总配额。`UPSTREAM_RATE_LIMITED`（模型侧限流）是全池共享的上游瓶颈，开更多号不加吞吐，
**不计入**——这种压力应该退避重试，不是加号。

### 三种模式怎么选

| 模式 | 行为 | 适用 |
|---|---|---|
| `off` | 全池参与，最均衡 | 号少（≤ 5 个），或额度互不相干 |
| `fixed` | 固定 `size` 个号，死一个补一个 | **号多（几十上百），想让少数号快速跑透** |
| `auto` | `target = ceil(在途并发 / target_inflight_per_key)`，夹在 `[min, max]` | 并发波动大，想让窗口跟着流量走 |

`fixed` 与 `auto` 都能叠加弹性；弹性只是把当前目标往上抬，退的时候回到基准。
缩容只挑空闲号，不会踢掉正在跑请求的号；batch 是软约束——成员全满或被 `tried` 排除时
自动放开到全池，不会把请求卡死。

### 防惊群

`min_pick_gap`（默认 100ms）内同一个号不会被重复选中，避免一波并发全砸在同一个号上；
全部号都刚用过时按 LRU（单调 `seq`）兜底，不会返回"没有可用号"。

### 探活（模型可配置）

探活分两种打法，由 `auto_probe.model` 决定（面板「配置 → 探活」可在线改）：

| `auto_probe.model` | 打什么 | 能证明什么 | 成功后的后果 |
|---|---|---|---|
| 空 | `GET /v1/models` | 只证明**密钥能读模型列表** | **什么都不改**（连 `invalid` 也不清），只回报"没配探活模型" |
| 非空（默认 `glm-5.3-flash`） | `POST /v1/chat/completions`，`max_tokens=1` | 真跑通一次生成：**有钱、模型通** | 可以复活 `invalid`/`exhausted`/`blocked`（`MarkOK`） |

**这一条是「明明欠费却显示可用」的根因**：`/v1/models` 是免费端点，欠费号也返回 200，
老实现用它探活成功就 `MarkOK`，于是刚因 402 停用的号被一次探活又放回可用，
下一笔业务请求再撞一次 402。

2026-12-11 又发现同源的第二个坑：**`/v1/models` 对"chat 已 401"的密钥也返回 200**，
于是 `invalid` 号被每 2 分钟的自动探活反复救活、再被抽中、再 401（`1205_13`/`1206_2`
各白撞 78 次，面板 `invalid` 永远是 0）。所以现在**没配探活模型就完全不改号状态**——
只打模型列表证明不了生成能力，不能拿它当恢复依据。

所以现在只有**真跑一次生成**才能当"这个号能用"的证据。探活撞到 402/403 会照常
`MarkFail` 把号停掉；探活模型没在该号上开通（`MODEL_ACCESS_DENIED`）则**不罚号**，
只提示"探活模型可能填错了"——那是配置问题，不是号坏了。

自动探活只扫 `invalid` 号（`cooling` 按时间自愈，`exhausted`/`blocked` 只能人工恢复），
所以它不会把停用号偷偷放回来。

### 预热

启动时并发探一遍所有启用的号（默认 4 并发），**探出坏号直接写进状态**，让第一波业务请求
不必自己试错。只打 `/v1/models`，不消耗生成额度。

实测：某次启动时两个号已被上游 `ACCOUNT_SUSPENDED` 冻结，预热直接判为 `blocked`（冻结并停用），
随后 3 个业务请求全部 `attempt=1` 一次成功。停用的号不会再进预热（`EnabledKeys` 已排除），
不会每轮白打一遍上游。

---

## 容错

分类逻辑集中在 `internal/fault`：按 `<status, code, type, message>` 判定（code 优先，
status 只是最后一跳），输出一个 `Verdict`。**同一个状态码的不同 body 是不同的事**，
这是整套容错的前提，也是错误契约成立的前提。

`Verdict` 里有**两套结论**，混用会同时弄坏两边：

- `Canonical`：对外唯一允许出现的 13 个 code（见「错误契约」），面向调用方；
- `Kind`：内部调度语义（下表），决定换号、冷却、熔断、是否终态停用。

| 上游返回 | `Kind` | 对外 `canonical` | 号的后果 | 是否换号 |
|---|---|---|---|---|
| 2xx | — | — | 失败计数清零，回到 `active` | — |
| 401 | `auth` | `authentication_error` | `invalid`，不自动恢复，需人工重置 | 是 |
| 402 / body 含 `INSUFFICIENT_BALANCE` / `Arrearage` / `AccountOverdueError` | `quota` | `insufficient_quota` (429) | `exhausted`（余额耗尽）**命中即停用**，不设冷却、不会自动复活；充值后补额度或点「恢复」 | 是 |
| **403 + `ACCOUNT_SUSPENDED`** | `banned` | `authentication_error` (401) | `blocked`（账号已冻结）**命中即停用**；**不计入 429 压力**，解封后点「恢复」 | 是 |
| **403 + `MODEL_ACCESS_DENIED`** | `model_denied` | `permission_denied` (403) | **只封「号 × 模型」**，6h 起指数退避 | 是 |
| 403 其它（无 code/hint） | `model_denied` | `permission_denied` (403) | 保守只封「号 × 模型」，未知 403 记 `rule_id` 待补表 | 是 |
| **429 + `RATE_LIMITED`** | `rate` | `rate_limit_exceeded` (429) | `cooling`，按 `retryAfterSeconds` 精确冷却 | 是 |
| **429 + `UPSTREAM_RATE_LIMITED`** | `upstream_rate` | `rate_limit_exceeded` (429) | **只冷「号 × 模型」**（30s），优先同号重试 | 是 |
| 429 + 过载 code / hint | `upstream` | `server_is_overloaded` (503) | 熔断计数 | 是（先同号重试 1 次） |
| 5xx / 超时 | `upstream` | `api_error` (500) / `upstream_timeout` (504) | 连续 3 次熔断，30s 起指数退避 | 是 |
| 其它 4xx | `client` | 见 13 码表 | **不罚号**，立即返回模板文案 | 否 |

### 模型级封禁（`(key, model)`）

这是相对"一撞 403 就冷却整个号"最关键的一处修正。`MODEL_ACCESS_DENIED` 是
**按号 × 按模型**生效的：A 号没开通 `glm-5.1`，不代表 A 号不能用 `kimi-k2.6`。

- 把账号冻结当成"模型没权限"不重试 → 会话粘在冻结号上，次次撞墙；
- 把模型没权限当成"号的锅"去冷却 → 调一次没权限的模型能把全池冷却掉。

所以封禁记在 `Key.ModelBlocks[]` 上，`usableFor(model)` 逐模型判定：

```
第 1 次 MODEL_ACCESS_DENIED → 封 6h
第 2 次（解除后又撞）      → 封 12h
第 3 次                    → 封 24h（cap）
任意一次该模型成功         → 立刻全部解除
```

同类逻辑用于 `UPSTREAM_RATE_LIMITED`：它换号也救不了（是模型供应链在限流），
所以只对 `(号, 模型)` 做 30s 短冷，退避后**优先回原号**。

封禁状态在账号池页以 `M 模型名` 药丸展示，可单条清除
（`DELETE /panel/api/keys/{id}/models?model=xxx`），不必重置整号。

### 超时：单跳上限、总预算、流式判活

上游慢不是故障，**等待方式错了才是**。这里有三层，缺一层就会出事故：

| 配置 | 默认 | 管什么 |
|---|---|---|
| `pool.upstream_timeout` | `300s` | **单跳**上限，一次上游调用最多等多久 |
| `pool.retry_reserve` | `30s` | 单跳超时后，整个请求还允许多花多久去重试。`0` = 超时不重试 |
| `pool.stream_ttfb` | `60s` | 流式：等响应头的上限 |
| `pool.stream_idle` | `120s` | 流式：出字之后两帧之间最多等多久 |

**总预算 = `upstream_timeout + retry_reserve`，每跳的 ctx = `min(单跳上限, 剩余预算)`。**
预算耗尽就不再发起新一跳。

没有这一层的时候，`retry_max=3` 意味着 3×300s=900s：客户端在 60s 就断了，
网关还在为它等第 2、3 跳。线上实测一条请求 620s 才返回 504，两跳之间那 600s
全花在"一个已经没人要的请求"上。

`retry_reserve` 为什么不是 0：实测超时后换号重发**同一个 prompt**，经常几百毫秒
就返回完整结果——上游其实已经算完，只是响应没回来（prompt cache 命中）。
30s 的尾巴专门用来捞这一类，给多了等于让客户端干等。

> ⚠️ **尾巴重试有门槛：剩余预算不足"半跳"就不发第二跳**（`retryFloor = hopCap/2`，
> 单跳小于 5s 时取 `min(hopCap, 5s)`）。原因是 2026-12-11 的归档里 548 个 504 有
> 524 个撞了第二个号：首跳用满 300s 后只剩 30s，拿 30s 去打一个 p50=144s 的模型，
> 回收率 0%，客户端还多等 30s、上游多烧一次调用。**秒回的错误（5xx/429）剩余预算
> 本来就接近满额，重试不受影响**；被挡掉的只有"超时之后用残值再赌一把"这一类。

**流式不参与总预算**，它按"有没有进展"判活：首字节到了就说明上游在生成，
此后只看两帧之间有没有超过 `stream_idle`。用总时长卡流式会得到最糟的一种结果：

```
状态码 200 已发出  →  输出被截断  →  usage 永远拿不到
```

客户端拿到没有 `[DONE]` 的残缺流，上游已经生成了几百秒的 token 并扣了费，
我们只能记 0。线上真发生过两次（`glm-5.3-flashx`，首字节 4s，跑到 300s 被切断）。

顺带修了一处归因：同样是 `context.Canceled` 形态的写入错误，**我们超时**和
**客户端断开**是两种完全不同的故障。老实现一律记成"客户端断开"，而 note 不进
异常面板——于是这类漏记账的截断在面板上一次都没出现过。现在
`DeadlineExceeded` 记 `Error`（含 `首字节超时` / `空闲超时`），
只有 `r.Context()` 真的被取消才记 note。

### 停用 / 冷却 / 熔断三层

- **停用**（`exhausted` 欠费、`blocked` 冻结）回答"这个号还能不能用"。402 `INSUFFICIENT_BALANCE`
  与 403 `ACCOUNT_SUSPENDED` 一命中就落这里，**没有冷却、不会自动复活**，也不再被选中、
  不再进活跃窗口、不再被预热去打。
- **冷却**（`cooldown_until`）回答"这个号现在能不能用"，一次性事件（429、模型侧限流、超时）触发，
  到期自动恢复派单。
- **熔断**（`breaker_until`）回答"这个号是不是持续在坏"，由 `FailStreak ≥ breaker_threshold` 触发。

为什么欠费/冻结不留冷却：定时把号放回来只是在重演同一批无效请求，还白占活跃窗口名额。
100 个号 99 个没充值时，那会变成每半小时一轮的撞墙。恢复必须有人明确表态，三条通道：

| 场景 | 操作 |
|---|---|
| 充值后 | 补额度（`POST /panel/api/keys/{id}/budget`）→ 欠费号自动恢复 |
| 批量充值后 | 号池右上「恢复停用号」（`POST /panel/api/keys/revive`）一次放回来 |
| 确认已解封 | 单号「探活」成功（需配了探活模型，见下），或「重置」 |
| 号彻底不用了 | 号池右上「清理停用号」（`POST /panel/api/keys/prune`）按状态批量删 |

冻结号（`blocked`）不会被补额度解开——那是上游的处罚，充钱没用；人工停用的号也不会被探活放回来。

> ⚠️ **探活必须配模型才算数**：`auto_probe.model` 为空时探活只打 `GET /v1/models`，
> 欠费／冻结的号照样 200，chat 已 401 的密钥也照样 200，所以它只能证明"列表读得到"，
> **不会**改动任何号状态。想让「探活」成为恢复通道，就在
> 面板「配置 → 探活」填一个模型（默认 `glm-5.3-flash`），它会真跑一次 `max_tokens` 个 token 的生成。
>
> 同理，失效号（`invalid`）要恢复只有两条路：配了模型的自动/手动探活，或面板「恢复」。

### 重试边界

**只有上游响应头已到、但还没向客户端写出任何字节时才换号。**
流式一旦开始刷字节就不再换——否则客户端会收到两个上游拼接的内容。

### 视频任务粘性

`POST /v1/videos/generations` 成功后记下 `task_id → key`，后续 `GET /v1/videos/{id}`
强制回到创建者，**即使那个号正在冷却**。粘性默认保留 72h（`sticky_ttl`）。

---

## 记账

上游**没有公开的余额查询接口**（`/v1/me`、`/v1/usage`、`/v1/balance` 全 404，响应头也无配额头），
所以余额只能反推：

```
剩余 = 充值额（人工填） − 累计成本（本地记账）
```

成本口径不靠估：优先取上游响应里的 `cost_cny` / `billing.total_cost_cny`（结算口径），
没有时用 `/v1/models` 自带的单价 × usage 计算。实测两者完全一致：

| 请求 | usage (prompt/completion) | 本地按单价算 | 上游 `cost_cny` |
|---|---|---|---|
| 非流式 | 65 / 16 | ¥0.00004760 | ¥0.00004760 |
| 流式 | 68 / 32 | ¥0.00007040 | ¥0.00007040 |

价目表里缓存读有独立单价，所以公式不是简单相乘：

```
cost = (prompt − cached) × input + cached × cache_read + completion × output   （单价按 /M token）
```

几个刻意的选择：

- **没填充值额的号**余额显示"未知"，不参与余额加权，也不触发保底——适合先跑起来再补数据。
- **未知模型按"收费"处理**（保守），避免刷新失败期间把余额打空。
- **日账一个请求只记一次**（重试不重复计费），但**日志每次尝试都留一条**，方便区分"贵"和"重试多"。
- 日账按 `Asia/Shanghai` 切日（Dockerfile 里装了 tzdata，否则跨零点会算到前一天）。

余额触底（`credit_floor`，默认 ¥0.5）或上游回 402 后号码**直接停用**（`exhausted`，不会自动复活）；
面板里补一笔充值额（`POST /panel/api/keys/{id}/budget {delta}`）会自动复活。

---

## 请求日志与归档

两层，用途不同：

| 层 | 位置 | 默认量 | 用途 |
|---|---|---|---|
| 环形缓冲 | 内存 + `state.json` | 最近 400 条 | 面板实时看，"刚才那个 429 是谁打的" |
| 归档 | `data/requests/requests-YYYY-MM-DD.jsonl` | 7 天 / 100MB | 跨重启查历史、按号/模型回溯 |

归档只写**元数据**（时间、**客户端 key 编号 `ck1/ck2…`**、号、模型、状态、耗时、tokens、成本、
trace_id、客户端 IP/UA），**不写提示词、不写响应正文、不写任何凭证**——这是能长期开着的前提。
写盘按 32 条一批 flush，`retention_days` 与 `request_archive_max_mb` 任一超限就按天淘汰旧文件；
面板查询前会先 flush 一次，所以"刚发生的那一条"切过去就能看到，不用等下一批。

**失败请求会写 N 条尝试行 + 1 条合计行**（合计行 `"summary": true`，把多跳结果压成
`2×insufficient_quota(402 INSUFFICIENT_BALANCE)`）。合计行不参与历史查询与聚合——它是
"这个请求的结论"，不是"一次尝试"；混进统计会把失败数放大成尝试数（实测 4872 条 vs 1635 个
失败请求），也会让面板上同一次失败刷两行。面板日志表里它显示成 `合计` 标签。

**选不到号也会留一条记录**（`503 server_is_overloaded`，号名为空）：池空了、全部冷却、
全部 401 失效，是最需要人介入的故障，不该在面板上完全静默。

**模型级熔断也会留一条**（`rule=pool.model_outage`，号名为空）：它不是"没号"，而是
"这个模型的上游现在整体不可用"，处置方式完全不同（等上游恢复，不是加号）。

### 错误契约：13 个 canonical，上游 status 只是传输标签

上游的 HTTP 状态码**不是语义**，只是这一跳的传输结果。实测同一个 429 里同时住着
「限流」「余额耗尽」「服务过载」三种完全相反的结论；而「余额耗尽」在不同上游可以是
402 / 403 / 429。所以判定单元是 `<status, code, type, message>` 四元组，顺序固定：

```
provider 业务码 → 厂商 code/type → message hint（受控词表）→ status 兜底 → unknown
```

**禁止跳级**：不允许"看到 429 就判限流"——过载与欠费必须先被 code/hint 排除掉。

对外只允许这 13 个 code：

| code | HTTP | 谁的问题 | 换号重试 |
|---|---|---|---|
| `invalid_request_error` / `context_length_exceeded` / `content_policy_violation` / `request_too_large` | 400/400/400/413 | 请求 | ❌ 换谁都一样 |
| `authentication_error` / `permission_denied` / `model_not_found` | 401/403/404 | 账号/权限 | ✅ / ✅（按模型）/ ❌ |
| `rate_limit_exceeded` | 429 | 账号（短期） | ✅ 按 Retry-After |
| `insufficient_quota` | 429 | 账号（长期） | ✅ 但重试不会让余额变多 |
| `server_is_overloaded` / `api_error` / `upstream_timeout` | 503/500/504 | 渠道 | ✅ 渠道病 |
| `unknown_upstream_error` | 502 | 兜底 | 视情况，必须补表 |

**对外响应只有四个字段**，`message` 由模板生成：

```json
{"error":{"code":"insufficient_quota","type":"insufficient_quota",
  "message":"服务方额度已用尽，在服务方充值前重试无效","request_id":"5cd76eaadd9215181ef25c17970217dc"}}
```

`/v1/messages` 的客户端是 Anthropic SDK，它按外层 `type` 认错误体，所以这条路径多包一层
`{"type":"error","error":{…}}`（内层字段与上面完全一致）。

上游原文（`INSUFFICIENT_BALANCE`、`https://<上游>/account/recharge`、`traceId`、
"账户余额不足"）一个字都不出去——不是"过滤后透传"，是**不透传**：正则拦得住邮箱和 JWT，
拦不住"你本月还剩 3 次"这种纯数字句子。运维侧同一行里留住两个视图：

```
[req] id=ef292e4b6166 key= model=glm-5.1 /v1/chat/completions 429 2ms attempt=2
      canon=insufficient_quota/tr.quota.balance raw=402 INSUFFICIENT_BALANCE err=2×insufficient_quota(402 …)
```

几个容易做歪的点，都用测试锁住了：

- **请求病不换号**。`invalid_request_error` 拿去轮换账号，30 个号就是 30 次无效调用 30 次计费。
- **欠费是终态**，不带 `Retry-After`——给了时间会让客户端以为等一会儿能恢复。
- **`Retry-After` 归一为秒并截断 900s**。上游可能给 HTTP-date 或 `"60s"`，
  原样透传 → 客户端解析失败 → 立即重试 → 一次 429 变成雪崩。
- **200 里带 `error` 成员也算失败**（`api_error`）。当成功处理会记一条空补全并计费。
- **流式已发 200 后报错**：状态码改不了，把 `data:` 里的错误帧换成同一份 canonical body。
- **全池失败时按"对调用方的行动价值"选一个**，不是拿最后一个凑数：
  请求病 > `insufficient_quota` > `authentication_error` > `permission_denied` > 渠道病 > `rate_limit_exceeded`。
  全池欠费对外就是 429 `insufficient_quota`（明确告诉调用方"等也没用"），
  不再自造 `NO_CAPACITY`；池里有几个号、几个欠费仍然只进运维日志。

日志页右上角「历史归档」按钮切成归档模式（服务端过滤，因为归档可能有几十万行）。

---

## 面板

`/panel`（Bearer `admin_key`，也支持 `?token=<admin_key>` 浏览器直开）。左侧导航七页，窄屏收成抽屉。

| 总览 | 账号池 |
|---|---|
| ![总览](docs/screenshots/overview.png) | ![账号池](docs/screenshots/accounts.png) |

| 用量 | 容量规划 |
|---|---|
| ![用量](docs/screenshots/usage.png) | ![容量规划](docs/screenshots/capacity.png) |

| 模型与档位 | 配置 |
|---|---|
| ![模型与档位](docs/screenshots/models.png) | ![配置](docs/screenshots/config.png) |

![运行日志](docs/screenshots/logs.png)

> 截图数据来自本地假上游（`docs/screenshots` 里的密钥与号名均为演示用），
> 刻意造了 429 冷却、402 额度不足、403 模型未开通、换号重试四类现场；
> 总览页那张是「20 个号 / 固定窗口 12 / 弹性扩到 15」的实时状态。

| 页 | 解决什么 |
|---|---|
| **总览** | 可用号/请求/消耗/今日四张卡；调度快照（活跃窗口 `在用/目标`、池子可用数、窗口内 429 占比与触发线、弹性余量、会话/在途/粘性）；**最近异常**——失败请求按时间倒序，带状态码、号名、模型与上游原话 |
| **账号池** | 状态、余额进度条、请求/错误/Token、当前权重、最后错误；`B` = 当前活跃窗口成员，数字 = 粘在该号上的会话数，`M 模型` = 模型级封禁。操作：探活、重置、编辑、启停、删除、补额度、解除单模型封禁；**添加号** 支持「单个 / 批量」——批量页把整列密钥粘进文本框即可，一行一个 |
| **用量** | 今日/近 14 日消耗、单请求均价、Token 总量；日账表；**号 · 消耗构成** 与 **模型 · 近期成本** |
| **容量规划** | 可用号数、理论 RPM（`key_qps × 60 × 可用号`）、安全在飞数（`ceil(key_qps × p95)`）、观测 p95 与实测 RPM；每号容量表。**这页是判断"要不要加号"的依据** |
| **模型与档位** | 上游价目表：输入/输出/缓存读单价、是否按单价记账；搜索 + 一键刷新；**模型级封禁**列表（哪个号在哪个模型上被封、还剩多久、一键解除） |
| **配置** | 调度参数热更新（保存即生效并写回 `config.json` 的 `pool` 段）：搜索策略、活跃窗口模式/大小、弹性扩容（开关/上限/步长/触发线/统计窗口/稳定回退）；运行时只读信息；客户端密钥查看与复制 |
| **运行日志** | 逐请求记录；按状态（全部/仅失败/仅成功）、号、模型、文本过滤；每条带耗时、tokens、成本、第几次尝试、备注，`trace` 按钮复制 trace_id。可切「历史归档」跨重启查 |

### 批量加号

![批量加号](docs/screenshots/batch.png)

账号池 → 右上角「+ 添加号」→ 切到「批量」，把密钥整列粘进去：

```
sk_tr_xxxxxxxx
sk_tr_yyyyyyyy
主账号=sk_tr_zzzzzzzz          ← 「=」、逗号、制表符、空格都能分名称
# 这一行会被跳过
```

- 只给密钥的行按 **名称前缀 + 序号** 自动命名（前缀留空则 `key-<池内条数+1>` 起）；
  也可在批量页填「统一充值额」，一次给整批号记同一个本金。
- **一行失败不影响其它行**：非法形态、池中已有、本批重复都会被单独跳过，失败行号与原因直接列在表单下方；
  已经进池的号不会被重复提交加出第二份（重复密钥一律跳过）。
- 单次上限 500 个。导入后立刻参与活跃窗口，不用等下一笔请求才补齐。

同一个接口给脚本用：

```bash
curl -X POST "https://trpool.1task.cn/panel/api/keys/batch" \
  -H "Authorization: Bearer $TRPOOL_ADMIN_KEY" -H 'Content-Type: application/json' \
  -d '{"secrets":"sk_tr_a\nsk_tr_b","name_prefix":"tr-","budget":100}'
# → {"ok":true,"total":2,"added":2,"skipped":0,"results":[{"line":1,"name":"tr-1","id":"..."},...]}
```

### 批量清理停用号

一堆号集体欠费之后，一个个点「删除」要按几十次确认。号池右上「清理停用号」把这件事一次做完：
勾选要清的状态（**余额不足 402 / 账号冻结 403 / 人工停用 / 密钥失效 401**，每项后面跟着当前有几个），
按钮上实时显示"删除选中的 N 个"，确认框里把名单摊开再动手。

- **只删已停用的号**：`active` / `cooling` 永远不在清理范围，接口收到这两个状态直接 400，
  不会"静默跳过"——那会让人以为清干净了。
- 「人工停用」按面板口径归类：`enabled=false` 的号不管底层状态是 `exhausted` 还是 `blocked`，
  都算人工停用。
- **`invalid`（401）默认不勾**：它还可能被探活救回来，想删得自己勾上。
- 删号**不可逆**：密钥在网关侧只存 `data/state.json` 这一份，删了只能翻备份。
  接口因此留了 `dry_run`，脚本可以先看清单：

```bash
curl -X POST "https://trpool.1task.cn/panel/api/keys/prune" \
  -H "Authorization: Bearer $TRPOOL_ADMIN_KEY" -H 'Content-Type: application/json' \
  -d '{"dry_run":true}'
# 2026-11-11 真实抓包（当时池内 22 个号：20 欠费 + 1 冻结 + 1 可用）：
# {"ok":true,"dry_run":true,"matched":21,"removed":0,
#  "states":["exhausted","blocked","disabled"],
#  "names":["账号C","tr-1","tr-2","tr-3",...]}
```

`states` 留空即默认 `["exhausted","blocked","disabled"]`（也就是面板上的"停用号"）。
删号会顺手清掉该号的 batch 成员身份与粘性会话，不会留下指向空号的脏数据。

排查动线：**总览看异常 → 点号名看该号状态 → 运行日志按号过滤看时间线 → 容量规划判断是不是撞了窗口**。

管理接口（均需 `Authorization: Bearer <admin_key>`）：

```
GET    /panel/api/state
GET    /panel/api/logs?n=400[&history=1&key=&model=&errors=1&q=]
GET    /panel/api/capacity
GET    /panel/api/models
POST   /panel/api/keys              {name, secret, weight, budget}
POST   /panel/api/keys/batch        {secrets, name_prefix?, budget?, weight?}   # 每行一个，可「名称=密钥」
PATCH  /panel/api/keys/{id}         {name?, secret?, weight?, budget?, enabled?}
DELETE /panel/api/keys/{id}
POST   /panel/api/keys/{id}/reset               # 清冷却/熔断/封禁/失败计数
POST   /panel/api/keys/{id}/probe               # 单号探活
POST   /panel/api/keys/{id}/budget  {delta}     # 调整充值额（¥）
DELETE /panel/api/keys/{id}/models?model=xxx    # 解除单模型封禁
POST   /panel/api/keys/probe                    # 全池探活（跳过人工停用的号）
POST   /panel/api/keys/revive                   # 批量恢复因欠费/冻结停用的号
POST   /panel/api/keys/prune                    # 批量删除停用号 {states?, dry_run?}
PUT    /panel/api/probe                         # 改探活模型 {model?, max_tokens?}（空 = 只拉 /v1/models）
PUT    /panel/api/pool                          # 热更新调度参数
POST   /panel/api/prices                        # 刷新价目表
GET    /panel/api/config                        # 运行时信息
```

另外两个非面板端点：`GET /healthz`、`GET /status`（需 admin，JSON 快照）。

`/healthz` **无鉴权时只回 `{"ok":true,"service":"trpool"}`**——它是公开端点，池子规模、
几个号欠费、版本号都算内部信息，不该让谁都能查。带上 admin 令牌才返回计数与运行时长，
容器探针与监控脚本两种用法都照顾到。

---

## 配置

完整示例见 [`config.example.json`](config.example.json)。文件里**只放能公开的东西**，
面板改调度参数时只替换 `pool` 段（`config.WritePool`），不会把密钥写进文件。

### 环境变量

| 变量 | 作用 |
|---|---|
| `TRPOOL_ADMIN_KEY` | 面板/管理接口令牌（**必填**，或写在配置文件） |
| `TRPOOL_CLIENT_KEYS` | 下发给客户端的密钥，逗号分隔（**必填**） |
| `TRPOOL_UPSTREAM` | 上游地址，默认 `https://tokenrhythm.studio` |
| `TRPOOL_LISTEN` | 监听地址，默认 `:8787` |
| `TRPOOL_DATA_DIR` | 数据目录，默认 `./data` |
| `TRPOOL_BODY_LIMIT_MB` | 请求体上限，默认 64 |
| `TRPOOL_UPSTREAM_UA` | 出站 User-Agent，空（默认）= 透传客户端 UA |
| `TRPOOL_KEYS` | 首启灌号：`名称=密钥=充值额,...`（池子非空时忽略） |

### 主要参数

| 键 | 默认 | 说明 |
|---|---|---|
| `pool.strategy` | `weighted_random` | `weighted_random` / `round_robin` / `sequential` |
| `pool.top_k` | 5 | 加权抽签的短名单宽度（1 = 永远选最强，越大越分散） |
| `pool.max_in_flight` | 3 | 单号在途上限 |
| `pool.max_in_flight_global` | 0 | 全池在途上限（0 = 不限） |
| `pool.breaker_threshold` | 3 | 连续失败多少次熔断 |
| `pool.rate_cooldown` / `_max` | 20s / 10m | 429 冷却起点与上限 |
| `pool.model_block_base` / `_max` | 6h / 24h | 模型级封禁的指数退避区间 |
| `pool.model_rate_cooldown` | 30s | 供应链限流的 `(号, 模型)` 短冷 |
| `pool.model_outage_cooldown` | 30s | **模型级上游不可用**的短熔断：同一模型在 ≥2 把号上撞出同一个 503 后，期内直接 `503 + Retry-After`，不再撞号（0 = 关闭） |
| `pool.credit_floor` | 0.5 | 余额低于此值且模型收费则不派单（0 = 关闭） |
| `pool.retry_max` | 3 | 单请求最多换几个号 |
| `pool.min_pick_gap` | 100ms | 同号重复选中最小间隔（防惊群） |
| `pool.fallback_probe` | true | 全池冷却时允许挑最早恢复的号试一次 |
| `pool.key_qps` | 2 | 每号上游配额（只用于容量页估算，不参与选号） |
| `pool.session_sticky.*` | 开/30m/2000 | 会话粘性开关、TTL、表上限、前缀亲和 |
| `pool.batch.*` | fixed/12/1/0/4 | 活跃窗口模式、窗口大小、上下限、auto 的并发换算基准 |
| `pool.batch.elastic.*` | 开/60s/15%/20/2/0/2m/5m/1 | 弹性扩容：开关、统计窗口、429 触发线、最小样本与最小命中数、步长、上限、保持时长、稳定回退时长、回退步长 |
| `server.stream_keepalive` | 15s | SSE 心跳间隔（0 = 关闭） |
| `server.body_limit_mb` | 64 | 请求体上限，超了返 413 |
| `server.param_fix` | true | 入站参数必拒形态的最小改写（目前只有"强制 thinking 的模型摘掉 `reasoning_effort: none`"，0 上游调用省下 400） |
| `server.thinking_required_models` | `["minimax-m3.1"]` | 上面那条改写的模型族前缀（小写、前缀匹配），空 = 用内置默认 |
| `logging.ring_size` | 400 | 内存日志条数 |
| `logging.request_archive` | true | JSONL 归档开关 |
| `logging.retention_days` / `request_archive_max_mb` | 7 / 100 | 归档淘汰阈值 |
| `auto_probe.interval` | 2m | 自动探活间隔（只扫 `invalid` 号） |
| `auto_probe.model` | `glm-5.3-flash` | 探活模型：留空只拉 `/v1/models`（看不出欠费/冻结），填了就真跑一次生成 |
| `auto_probe.max_tokens` | 1 | 探活生成的 token 上限 |
| `prices.refresh_interval` | 10m | 价目表刷新间隔 |

---

## 运维要点

- **状态文件**：`data/state.json`（号、账本、粘性、最近 200 条日志），权限 600，原子写
  （临时文件 + rename）。内存环是 400 条，只落 200 条——状态文件要小，长期历史交给归档。
  删掉它会丢历史账本，号会随配置文件重建。
- **优雅停机**：`SIGTERM` 后先 `Shutdown`（预算 `server.shutdown_timeout`，默认 10s）再落盘再关归档，
  正在跑的流式请求有机会写完最后一个 token。
- **并发上限的真相**：tokenrhythm 的限制是**每号 30 次/约 15 秒滑动窗口（≈2 QPS）**，不是并发数。
  实测 31 并发时正好 30 过 1 拒，而当时串行的 6 个也会被拒。所以安全在飞数 ≈ `2 × 响应耗时`，
  1.5s 响应时约 3 个；超了返 429 `RATE_LIMITED` + `retryAfterSeconds`（13~15s 自愈），
  网关按它精确冷却——这就是 `max_in_flight=3` 与 `key_qps=2` 的来源。
- **`include_usage` 注入**：流式 `/v1/chat/completions` 会强制 `stream_options.include_usage=true`，
  否则拿不到 usage、记账只能估算。多出来的那个 usage chunk 是 OpenAI 官方语义，SDK 会正常忽略。
- **热更新令牌**：`livecfg` 用 `atomic.Pointer` 存快照，改密钥不需要重启；
  密钥比较走 SHA-256 摘要 + `subtle.ConstantTimeCompare`，避免按字节比较泄漏长度与时序。

---

## 目录

```
cmd/trpool/          入口：配置加载、组件装配、优雅停机
internal/config/     配置结构、校验、默认值、pool 段回写
internal/livecfg/    热更新快照（admin/client key、开关）
internal/httpauth/   Bearer / x-api-key 校验（恒定时间比较）
internal/fault/      状态码 + body → 失败类别
internal/upstream/   上游传输层（只负责收发，不含重试）
internal/pool/       号池核心：状态机、选号、冷却、熔断、封禁、粘性、活跃窗口与弹性
internal/session/    会话指纹与粘性表（TTL + LRU）
internal/usage/      usage 解析、价目表、成本、日账
internal/reqlog/     请求日志环 + JSONL 归档
internal/capacity/   容量推算（p50/p95、安全在飞、RPM）
internal/server/     网关：鉴权 → 选号 → 透传 → 换号 → 记账
internal/panel/      管理 API + 内嵌前端（go:embed）
internal/scheduler/  后台巡检：探活、刷价、落盘
```

---

## 已知限制

- 余额是**本地记账推算**，不是上游真实余额。充值/退款/赠送额需要手动改充值额校准。
- 未知模型按"收费"处理（保守），避免刷新失败期间把余额打空。
- 没有接入用户体系：`client_keys` 是静态列表，适合个人或小团队内部用。
- 单实例设计，多副本会各记各的账、粘性表也不共享（归档目录各自独立）。
- 模型级封禁是**本地推断**：上游解除封禁后网关不知道，只能等退避到期或面板手动清除；
  到期后的第一次真实请求会验证并自动清空。
