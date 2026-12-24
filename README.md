# go-echo

同一端口上的 IPv4 TCP + UDP 通讯库。TCP 负责登录、心跳、可靠业务；UDP 负责单向上报（含数据同步）。

```text
客户端 EchoClient                         服务端 EchoServer
  TCP  ── tcp4 host:port  ◄──────────►  Listen tcp4 ip:port
  UDP  ── udp4 同端口      ──────────►  Listen udp4 同端口（只收）
  ClientHandler                         ServerHandler
```

- 只支持 IPv4（`tcp4` / `udp4`）。
- TCP 与 UDP **同一端口号**。
- `slaveId` 标识客户端，**`0xFF` 保留给服务端**。
- 客户端断线、读错误、心跳写出失败、`need_re_login` 由库 **每 5 秒自动重连**；拆会话前会 `OnError`。
- 客户端 **没有** 日志回调；错误看返回值、`OnLogin`、`OnError`。服务端 **Open 前必须** 绑定 info / error 日志。

```go
import go_echo "github.com/vedrlabs/go-echo"
```

---

## 帧格式

多字节均为大端。TCP 失步时丢掉假起始 `0x68` 再同步。

```text
0x68 | slaveId | seq(2) | source | 0x68 | topicLen(2) | topic | dataLen(2) | data | CS | 0x16
```

| 字段 | 说明 |
|------|------|
| `slaveId` | 客户端唯一 id；服务端发出的帧固定 `0xFF` |
| `seq` | `uint16` 大端，`0–65535` 循环。需要回复时请求/应答必须同一 seq |
| `source` | bit0：0 服务端 / 1 客户端；bit1：0 UDP / 1 TCP；bit2：0 不需回复 / 1 需回复（UDP / resp 强制 0）；bit3：0 req / 1 resp（UDP 强制 0） |
| `CS` | topicLen 起至 data 止各字节求和的低 8 位 |

整帧最长 65535 字节。

### 内置 topic（业务禁止占用）

| topic | 方向 | 说明 |
|-------|------|------|
| `login_req` / `login_resp` | C→S / S→C | 登录 |
| `hb_req` / `hb_resp` | C→S / S→C | 心跳 |
| `logout_req` | C→S | 主动下线，服务端不回包直接拆连接 |
| `need_re_login_req` | S→C | 通知客户端重新登录 |
| `data_sync` | C→S UDP | `SyncData` 专用，不等回复 |
| `ctrl_req` / `ctrl_resp` | S→C / C→S | 控制命令（仅服务端下发 req；客户端回 resp） |

业务 `Send*` 使用这些 topic 会返回 `ErrReservedTopic`。

---

## 登录与心跳

客户端连上 TCP 后发 `login_req`（帧头 `slaveId` 与 JSON `sid` 必须相同），阻塞直到 `login_resp` 或超时。登录成功才绑定本地 UDP（源 IP 与登录 TCP 相同，端口随机）。

**login_req**

```json
{"sid": 1, "pwd": "...", "hb_ts": 10, "ts": 1730000000}
```

- `hb_ts`：心跳周期，**1–30 秒**。
- `ts`：秒级时间戳，与服务端相差超过 NCT 则 `ErrTimeSkew`（默认 NCT=10 秒，`SetNCT` 可改）。
- `pwd` 不对则 `ErrPassword`。

**login_resp**：`{"code": 200, "msg": ""}`，`code` 非 200 视为失败。

登录超时：构造参数 `loginTimeout`；`0` 或大于 30s 按 **30s**，小于 3s（含负数）按 **3s**。

心跳：客户端按 `hb_ts` 发 `hb_req` `{"sid","ts"}`。服务端超过 **3 个心跳周期** 未收到则踢掉（`ErrHeartbeatLost`）。偏差过大时 `hb_resp.nct=true`，客户端 `OnTimeWarn`，服务端 `ClientTimeWarnHandle`。

UDP 包的源 IPv4 必须与该 `slaveId` 登录时的 TCP IP 一致，否则丢弃。

---

## 服务端

```go
srv := go_echo.NewEchoServer("0.0.0.0", 9000, "pwd", 10*time.Second, handler)
srv.SetNCT(10) // 可选，默认 10s
srv.SetSyncIdle(30) // 必填，秒，5–600；超时无成功 data_sync 则踢线
srv.SetUDPCopyPayload(true) // 可选；默认 false。true 时 ReceivedUDPMsgHandle 前拷贝 payload
srv.SetAllowIPs("10.0.0.1", "10.0.0.2") // 可选；不调或无参数则不限制
srv.BindInfoLog(log.Printf).BindErrorLog(func(format string, args ...any) {
    log.Printf("[err] "+format, args...)
})
if err := srv.Open(); err != nil {
    log.Fatal(err) // 未绑 Handler → ErrNoHandler；未绑日志 → ErrNoLogger；T 非法 → ErrInvalidSyncIdle
}
defer srv.Close()
```

下发：

```go
// 不等回复
_ = srv.SendTCPNoReply(slaveId, "push", payload)

// 等同一 seq 的回包；timeout==0 等同 NoReply
respTopic, respData, err := srv.SendTCP(slaveId, "cmd", payload, 3*time.Second)

// 控制命令（仅服务端，topic=ctrl_req；参数平铺，包外可直接调）
_ = srv.SendControlNoReply(slaveId, "meter", "001", "sw", 1, true)    // 不等回复
err = srv.SendControl(slaveId, "meter", "001", "sw", 1, true, 3*time.Second) // 等 ctrl_resp；code!=200 时 err 为 msg

// 发给当前所有已登录客户端；失败打 error 日志。要某台回包用 SendTCP
srv.BroadcastTCP("notice", payload, 0)

clients := srv.LoggedClients() // map[slaveId]ip
```

客户端不存在返回 `ErrClientNotExist`；等回复超时返回 `ErrReplyTimeout`。

### ServerHandler

| 方法 | 何时 |
|------|------|
| `TCPAcceptOrUDPReadErrorHandle` | Accept / UDP Read 非超时错误。返回 `true` 则关闭整个服务端 |
| `ClientLoginHandle` | 登录成功（ip、slaveId） |
| `ClientLoginErrorHandle` | 规定时间内未正确登录 |
| `ClientSyncIdleHandle` | 超过 `SetSyncIdle` 未收到成功 `data_sync`（心跳丢失时不走这里） |
| `ClientReadErrorHandle` | TCP 读错误（非超时）。返回 `true` 断开该客户端 |
| `ClientUnexpectedDisConnHandle` | 意外断开（心跳丢失、读失败、服务关闭等） |
| `ClientInitiativeDisConnHandle` | 客户端 `logout_req` |
| `ClientTimeWarnHandle` | 心跳时间偏差过大 |
| `ReceivedClientNoReplyMsgHandle` | 客户端 TCP 不需回复 |
| `ReceivedClientReplyMsgHandle` | 客户端 TCP 需回复；返回的 topic/data 由库按同一 seq 写出，topic 为空则不回 |
| `ReceivedUDPMsgHandle` | 业务 UDP（不含 `data_sync`）。默认 `d` 复用缓冲，返回前须用完；`SetUDPCopyPayload(true)` 后为副本 |
| `ReceivedDataSnapHandle` | `SyncData` 解出的 `[]*DataSnap`（一条 UDP 一批）；JSON 失败则丢包并打日志 |

---

## 客户端

```go
cli := go_echo.NewEchoClient("127.0.0.1", 9000, 1, "pwd", 10, handler)
if err := cli.Connect(); err != nil { // 已在跑 → ErrAlreadyRunning；slaveId=0xFF → ErrSlaveIDReserved
    log.Fatal(err)
}
defer cli.Close() // 先停重连，发 logout_req，再拆连接并等待后台退出
```

`Connect`：首次拨号/登录失败每 5 秒重试直到成功或 `Close`。已运行时再 `Connect` 不会拆当前会话。`IsLoggedIn()` / `IsConnected()` 表示已登录且 TCP/UDP 都可用（重连窗口为 `false`）。

发送：

```go
seq, err := cli.SendTCP("cmd", payload, true)  // 服务端 ReceivedClientReplyMsgHandle；用 seq 在 OnTCPResp 对号
_, err = cli.SendTCP("event", payload, false) // ReceivedClientNoReplyMsgHandle
err = cli.SendUDP("raw", payload)             // ReceivedUDPMsgHandle，不等回复

snap := go_echo.BuildDataSnap("meter", "001").
    AppendData("ua", 220.1, time.Now().Unix())
err = cli.SyncData(snap)           // 一条也可以
err = cli.SyncData(snap, snap2)    // 一条 UDP 发多条 JSON 数组；攒多少由调用方决定
```

`SendTCP` **不会阻塞等回包**。需要应答时设 `needReply=true`，在 `OnTCPResp` 里用返回的 `seq` 匹配。服务端推送走 `OnTCPPush`，与应答分开。

UDP 未登录返回 `ErrUDPNotReady`。UDP 不可靠，`SyncData` 丢包库不重试。客户端 **不收** UDP，服务端也没有对客户端发 UDP。

### ClientHandler

| 方法 | 何时 |
|------|------|
| `OnLogin(ok, msg)` | 登录结果；重连成功会再调 `ok=true`。拨号失败不回调，登录/绑 UDP 失败 `ok=false` |
| `OnError` | 心跳/回包写出失败、读错误、非法帧、组帧失败。可能与读循环并发 |
| `OnTCPReq` | 服务端 `SendTCP` 且 `timeout>0`（req+需回复）。返回 topic/data 按同一 seq 以 resp 回给服务端；topic 为空则不回 |
| `OnTCPResp` | 自己发出的需回复 TCP 的应答（bit3=resp；用 seq 对号） |
| `OnTCPPush` | 服务端 `SendTCPNoReply` 等主动推送（req+不需回复） |
| `OnControl` | 服务端 `SendControl` / `SendControlNoReply`（`ctrl_req`）。返回 error 且需回复时库回 `ctrl_resp` |
| `OnTimeWarn` | 心跳应答认为时钟偏差过大 |

读错误、心跳写出失败、回包写出失败、`need_re_login` 会先 `OnError`，再拆会话并自动重连。组帧失败只 `OnError`，不断开。`OnTCPReq` 返回空 topic 仍是故意不回，不报错。

---

## 数据同步 `DataSnap`

```json
[
  {"dt": "meter", "dc": "001", "items": [{"dc": "ua", "ts": 1730000000, "v": 220.1}]}
]
```

`v` 只支持 `float64`、`int64`、`string`、`bool`、`[]byte`（`[]byte` 按标准 JSON 的 base64 字符串）。不要 nil。收端：整数为 `int64`，带小数/指数为 `float64`；base64 仍是 `string`。

`AppendDataSlice` 使用 `map`，测点顺序不稳定；要对齐顺序请多次 `AppendData`。

---

## 注意

- seq 为 `uint16`。同一连接上同时等待的 TCP 回包不宜接近 65536，否则可能串号。
- `source.bit3` 区分 req/resp：无 waiter 的迟到 resp 会被丢弃，不会当成业务无回复包。
- `SetUDPCopyPayload`：默认 false，业务 UDP 的 `d` 与下一包共享缓冲；要异步持有请设 true 或自行拷贝。`data_sync` 不受影响。
- 顶号：同一 `slaveId` 再次登录会关掉旧连接。
- UDP 必须从登录 TCP 的同一 IPv4 发出。上报只查原子 IP 表，不锁登录表、不改 TCP seq。
- `SetAllowIPs`：不调或无参数不限制；有参数则 TCP/UDP 只放行这些 IPv4。不踢已登录连接。
- `SetSyncIdle`：Open 前必设 5–600 秒。登录时到期点为 now+T，成功 `data_sync` 续约。心跳丢失优先于该踢线。
- README 以外的未导出符号不要依赖。
