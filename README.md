# go_echo
双端口通讯组件 同开一个tcp 和 一个 UDP 端口通信。

---

## 1. 整体架构

```text
┌──────────── 客户端 ────────────┐          ┌──────────── 服务端 ────────────┐
│ Client                         │          │ Server                         │
│  TCP ──► host:tcpPort          │◄────────►│  Listen TCP 0.0.0.0:tcpPort   │
│  UDP ──► host:udpPort          │◄────────►│  Listen UDP 0.0.0.0:udpPort   │
│  ClientHandler   回调           │          │  ServerHandler  回调           │
│  Peer.Send* 发消息              │          │  Peer.Send* 回消息              │
└────────────────────────────────┘          └────────────────────────────────┘
```

- **一服务多客户端**：每个 TCP 连接一个读循环；UDP 按来源地址回包。
- **tcpPort == udpPort**：同端口双协议（操作系统允许 TCP/UDP 各绑同一端口号）。
- **tcpPort != udpPort**：分端口监听/连接。
- 服务端、客户端 Handler **类型分开**：`ServerHandler` / `ClientHandler`（不可交叉传入）。
- **TCP 登录建表**：客户端连上后自动发 `res=login`；服务端 `OnLogin` 返回 true 后按 `orgID` 建连接表，可用 `Server.SendTCP*` 按 orgId 主动推送。

导入：

```go
import "github.com/VedrLabs/go_echo"
```

---

## 2. 线上帧格式

所有多字节整数均为 **大端（Big-Endian）**。

```text
+------+----------+-------+---------+---------+-----+----------+------+--------+
| 0x68 | "echo"×4 | OrgID | Flags×2 | ResLen×2| Res | DataLen×4| Data | CRC×2  |
+------+----------+-------+---------+---------+-----+----------+------+--------+
  1B      4B         1B      2B        2B      变长     4B       变长   2B
```

### 2.1 Flags（2 字节，uint16 大端）

| 位   | 含义  |
| --- | --- |
| bit15 | `1` = resp（应答），`0` = req（请求） |
| bit14 | `1` = 需要对方回复，`0` = 不需要（`AsResp` 固定写 0） |
| bit0–13 | seq，范围 `0…16383`，请求侧 `AsReq` 占号循环 |

### 2.2 字段语义

| 字段  | 说明  |
| --- | --- |
| OrgID | 组织 ID，`byte`（0–255） |
| Res | 组织下资源标识，原始字节（常为路径/资源名的 UTF-8） |
| Data | 载荷，**约定为 JSON**；业务 cmd 等放这里 |
| CRC | CRC-16/MODBUS；覆盖从 `0x68` 到 Data 末字节（**不含** CRC 自身）；帧尾 **大端** 两字节 |

### 2.3 TCP vs UDP 收包

| 通道  | 收包方式 |
| --- | --- |
| TCP | 流式：扫描 `0x68+"echo"` 同步，再按长度读完整帧（`DecodeReader`） |
| UDP | 一包一帧：`Decode([]byte)`；注意 MTU，整帧建议控制在约 1200～1400 字节内 |

---

## 3. Frame API（逐方法）

`Frame` 是规约层对象。网络收发路径上：

- **接收**：每个 TCP 连接 / UDP 读循环内部 **复用一个 Frame** 做 Decode。
- **发送（Send\*Req/Resp）**：内部会 **临时 New 一个 Frame** 编码后写出。
- **发送（Send\*Frame）**：你传入已填好的 Frame，调用 `Encode` 后写出。

### 3.1 构造

#### `func New() *Frame`

无参创建空 Frame。

```go
f := sustom_statute.New()
```

#### `func NewFrame(orgID byte, res, data []byte) *Frame`

等价于 `New().BindMessage(orgID, res, data)`，不设置方向/seq。

```go
f := sustom_statute.NewFrame(1, []byte("device/1"), []byte(`{"cmd":"ping"}`))
```

| 参数  | 类型  | 含义  |
| --- | --- | --- |
| orgID | byte | 组织 ID |
| res | []byte | 资源标识 |
| data | []byte | JSON 载荷原始字节 |

---

### 3.2 写入内容

#### `func (f *Frame) BindMessage(orgID byte, res, data []byte) *Frame`

写入 org/res/data（内部拷贝，尽量复用缓冲）。**不改**方向与 seq。返回 `f` 可链式调用。

```go
f.BindMessage(1, []byte("meter/ua"), []byte(`{"v":220}`))
```

#### `func (f *Frame) MarshalData(orgID byte, res string, v any) error`

`res` 为 string；将 `v` **JSON 序列化**写入 data，并设置 orgID/res。

```go
err := f.MarshalData(1, "meter/ua", map[string]any{"v": 220.5})
```

#### `func (f *Frame) MarshalDataBytes(orgID byte, res []byte, v any) error`

同上，`res` 为 `[]byte`。

```go
err := f.MarshalDataBytes(1, []byte("meter/ua"), MyPayload{V: 220.5})
```

| 参数  | 含义  |
| --- | --- |
| orgID | 组织 ID |
| res | 资源标识 |
| v   | 任意可 `json.Marshal` 的值（struct / map 等） |

---

### 3.3 方向与序号

#### `func (f *Frame) AsReq(needReply bool) *Frame`

标记为 **请求**：

- 立刻占用一个 seq（0…16383 循环），即使后面不 Encode 也会消耗该号；
- `needReply` 写入 Flags.bit14。

```go
f.AsReq(true)  // 需要对方回复
f.AsReq(false) // 不需要回复
```

#### `func (f *Frame) AsResp(seq uint16) *Frame`

标记为 **应答**：

- 绑定对方请求的 seq；
- needReply 固定为 false。

非法 seq（>16383）在 **Encode** 时返回 `ErrBadSeq`。

```go
f.AsResp(seqFromRequest)
```

#### 查询

| 方法  | 返回  | 说明  |
| --- | --- | --- |
| `Seq() uint16` | 当前序号 |     |
| `IsReq() bool` | 是否请求 | 零值 Frame 视为请求 |
| `IsResp() bool` | 是否应答 |     |
| `NeedReply() bool` | 是否需要回复 | 应答恒为 false |

```go
seq := f.Seq()
if f.IsReq() && f.NeedReply() {
    // 业务应回包
}
```

---

### 3.4 读出内容

#### `func (f *Frame) Message() (orgID byte, res, data []byte)`

返回当前三字段。`res`/`data` 是 **内部缓冲视图**，下次 Bind/Decode/Marshal 前有效。

#### `func (f *Frame) OrgRes() (orgID byte, res []byte)`

只要 org + res（[]byte 视图）。

#### `func (f *Frame) OrgResString() (orgID byte, res string)`

res 转成 string（新字符串）。

#### `func (f *Frame) UnmarshalData(v any) error`

将 data 按 JSON 反序列化到 `v`（必须非 nil 指针）。

```go
var p MyPayload
err := f.UnmarshalData(&p)
```

---

### 3.5 编解码

#### `func (f *Frame) Encode() ([]byte, error)`

编码完整帧（含 CRC）。返回切片指向内部 `enc`，**下次 Encode 会覆盖**；异步写出请先 `append([]byte(nil), raw...)`。

常见错误：`ErrBadSeq`、`ErrResTooLarge`、`ErrDataTooLarge`、`ErrNilFrame`。

#### `func (f *Frame) Decode(b []byte) error`

解析 **恰好一帧** 的完整字节（UDP / 已拼好的缓冲）。

#### `func (f *Frame) DecodeReader(r io.Reader) error`

从字节流拆包：扫描 `0x68+"echo"`，再读完整帧。  
**超时请调用方对连接 `SetReadDeadline`**，本方法不管超时。CRC 失败立刻返回，不自动跳过。

---

## 4. Peer 发送 API（逐方法）

`Peer` 出现在 Handler 回调参数中，也是客户端 `Client.Peer()` 的返回值。  
用 Peer 发消息，**不要**直接找 Server/Client 发（当前设计如此）。

### 4.1 能力说明

| Peer 来源 | SendTCP* | SendUDP* |
| --- | --- | --- |
| 服务端 `OnTCPConnect` / `OnTCP*` | ✅   | ❌（无 UDP 目标地址，返回 `ErrNotUDP`） |
| 服务端 `OnUDP*` | ❌（无 TCP，返回 `ErrNotTCP`） | ✅（回到来源地址） |
| 客户端任意回调 / `Client.Peer()` | ✅   | ✅   |

### 4.2 业务体发送（推荐日常使用）

内部会临时 `New()` Frame → `AsReq`/`AsResp` → `MarshalDataBytes` → `Encode` → 写出。

#### `SendTCPReq(orgID byte, res []byte, needReply bool, v any) error`

| 参数  | 说明  |
| --- | --- |
| orgID | 组织 ID |
| res | 资源标识原始字节 |
| needReply | 是否需要对方回复 |
| v   | JSON 序列化对象 |

```go
err := peer.SendTCPReq(1, []byte("rpc/get"), true, map[string]string{"id": "x"})
```

#### `SendTCPResp(orgID byte, res []byte, seq uint16, v any) error`

应答；**seq 必须传入**（一般用回调参数里的 seq）。

```go
err := peer.SendTCPResp(orgID, res, seq, map[string]any{"code": 0, "msg": "ok"})
```

#### `SendUDPReq(orgID byte, res []byte, needReply bool, v any) error`

同 TCP Req，走 UDP。

#### `SendUDPResp(orgID byte, res []byte, seq uint16, v any) error`

同 TCP 应答，走 UDP。

### 4.3 直接发送 Frame

适合你已手动 `AsReq`/`AsResp`/`Marshal*`/`BindMessage` 填好的情况。

#### `SendTCPFrame(f *Frame) error`

调用 `f.Encode()` 后经 TCP 写出。

#### `SendUDPFrame(f *Frame) error`

调用 `f.Encode()` 后经 UDP 写出。

```go
f := sustom_statute.New()
f.AsReq(true)
_ = f.MarshalData(1, "rpc/get", body)
err := peer.SendTCPFrame(f)
```

### 4.4 其它

#### `RemoteAddr() net.Addr`

优先返回 TCP 对端地址；否则返回 UDP 目标地址。

---

## 5. Handler 回调（逐方法）

### 5.1 消息回调统一参数

以下四个方法参数相同：

```go
func (h *H) OnTCPReq(
    peer *Peer,
    orgID byte,
    res []byte,
    data []byte,
    seq uint16,
    needReply bool,
    unmarshal UnmarshalFunc,
)
```

| 参数  | 类型  | 含义  |
| --- | --- | --- |
| peer | `*Peer` | 用于回包 / 继续发送 |
| orgID | `byte` | 组织 ID |
| res | `[]byte` | 资源标识（**已拷贝**，可保存） |
| data | `[]byte` | JSON 原始字节（**已拷贝**，可保存） |
| seq | `uint16` | 帧序号；回应答时原样传入 `Send*Resp` |
| needReply | `bool` | 对端是否要求回复（应答回调里恒为 false） |
| unmarshal | `UnmarshalFunc` | `func(v any) error`，把 data 解到 struct |

`unmarshal` 用法：

```go
type PingReq struct {
    ID string `json:"id"`
}
var req PingReq
if err := unmarshal(&req); err != nil {
    return
}
```

> `unmarshal` 基于本次 data 的拷贝，回调返回后仍可调用（与接收 Frame 复用无关）。

### 5.2 ServerHandler

| 方法  | 何时调用 | 你该做什么 |
| --- | --- | --- |
| `OnTCPConnect(peer)` | 客户端 TCP 连上（尚未 login） | 可选日志；**不要**依赖此时按 orgId 推送 |
| `OnLogin(peer, orgID) bool` | 收到合法 login | `true` 建表并回 data=`200`；`false` 回 data=`500` 后断开 |
| `OnDisconnect(peer)` | 该 TCP 断开 | 清理业务状态（连接表由库自动摘除） |
| `OnTCPReq(...)` | 收到 TCP **业务**请求（不含 login） | 若 `needReply` 则 `peer.SendTCPResp(...)` |
| `OnTCPResp(...)` | 收到 TCP 应答 | 匹配业务 |
| `OnUDPReq(...)` | 收到 UDP 请求 | 回包用 `peer.SendUDPResp(...)` |
| `OnUDPResp(...)` | 收到 UDP 应答 | 业务处理 |
| `OnError(peer, err) bool` | 读/解码错误等 | 返回 `true` → **关闭该 TCP**；`false` → 尽量继续 |

### 5.3 ClientHandler

方法名与参数同 Server，语义差异：

| 方法  | 差异  |
| --- | --- |
| `OnTCPConnect` | 含 **首次连接** 与 **自动重连成功** |
| `OnDisconnect` | 断开后若因 `OnError==true`，库会自动重连 |
| `OnError` 返回 true | **断开并自动重连**（默认间隔 1s，可用 `SetReconnectDelay` 改） |

---

## 6. Server 使用说明

### 6.1 创建与启停

```go
srv := sustom_statute.NewServer(9000, 9000) // TCP/UDP 同端口
// srv := sustom_statute.NewServer(9000, 9001) // 分端口

srv.SetHandler(&MyServerHandler{}) // 必须实现 ServerHandler

if err := srv.Start(); err != nil {
    log.Fatal(err)
}
// Start 非阻塞，立刻返回

// ... 运行 ...

_ = srv.Close() // 停监听，等待后台 goroutine 结束
```

| 方法  | 说明  |
| --- | --- |
| `NewServer(tcpPort, udpPort int)` | 监听 `0.0.0.0` |
| `SetHandler(h ServerHandler)` | **Start 前**设置；未设置则 Start 返回 `ErrNoHandler` |
| `Start() error` | 非阻塞启动 Accept + UDP 读循环 |
| `Close() error` | 关闭并等待退出 |

### 6.2 TCP 登录与连接表（内置）

常量：`ResLogin = "login"`（业务 **禁止** 使用该 res，否则发送返回 `ErrReservedRes`）。

login 应答 `data` 为 JSON 数字功能码：`LoginCodeOK=200` 成功，`LoginCodeFail=500` 失败。

流程：

1. 客户端 TCP 连上后，库自动发：`orgID=<客户端 orgID>`，`res=login`，**data 为空**，`needReply=true`
2. 服务端拦截该请求，**不进** `OnTCPReq`
3. 调用 `OnLogin(peer, orgID) bool` - `true`：按 orgID 写入连接表；若同 orgId 已在线则 **顶号**（关旧 TCP）；并 **库自动**回 login 应答 `data=200`- `false`：回 login 应答 `data=500`，不绑定，**断开该 TCP**；该 org 未入表，UDP 业务帧会被丢弃
4. 客户端仅在收到 `data=200` 的 login 应答后才打开本地 UDP；`500` 不开 UDP
5. 服务端只对 **已 TCP login** 的 orgID 派发 `OnUDP*`；未登录 org 的 UDP 静默丢弃
6. 之后可用 `Server.SendTCPReq/Resp/Frame(orgID, ...)` 主动推送

```go
func (h *MyServerHandler) OnLogin(peer *sustom_statute.Peer, orgID byte) bool {
    // 可做鉴权；返回 true 才建表
    return true
}

// 主动推给 orgId=7 的在线客户端
err := srv.SendTCPReq(7, []byte("sys/notice"), false, map[string]string{"msg": "hi"})
```

| Server 方法 | 说明  |
| --- | --- |
| `SendTCPReq(orgID, res, needReply, v)` | 按 orgId 发 TCP 请求；离线返回 `ErrOrgOffline` |
| `SendTCPResp(orgID, res, seq, v)` | 按 orgId 发 TCP 应答 |
| `SendTCPFrame(orgID, f)` | 按 orgId 发已填好的 Frame |

### 6.3 在 Handler 里回包

回调里的 `peer` 仍可直接 `SendTCPResp`（针对当前连接）：

```go
func (h *MyServerHandler) OnTCPReq(peer *sustom_statute.Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal sustom_statute.UnmarshalFunc) {
    if needReply {
        _ = peer.SendTCPResp(orgID, res, seq, map[string]int{"code": 0})
    }
}
```

注意：

- 仅 TCP、尚未/已经 login 的 peer：对 TCP peer **不要** `SendUDP*`（`ErrNotUDP`）。
- UDP 请求回调里的 peer：用 `SendUDPResp` / `SendUDPReq` / `SendUDPFrame`。
- 按 orgId 主动发目前 **仅 TCP**（连接表只登记 TCP login）。

---

## 7. Client 使用说明

### 7.1 创建与启停

```go
cli := sustom_statute.NewClient("127.0.0.1", 9000, 9000, 7) // 最后参数 orgID
cli.SetHandler(&MyClientHandler{})
cli.SetReconnectDelay(time.Second) // 可选，默认 1s

if err := cli.Start(); err != nil {
    log.Fatal(err)
}
defer cli.Close()
```

| 方法  | 说明  |
| --- | --- |
| `NewClient(host, tcpPort, udpPort, orgID)` | host 为服务端；端口为服务端端口；orgID 用于自动 login |
| `SetHandler(h ClientHandler)` | Start 前设置 |
| `SetReconnectDelay(d time.Duration)` | `OnError==true` 后重连间隔 |
| `Start() error` | 拨号 TCP，非阻塞；连上后 **自动发 login**；收到 `data=200` 的 login 应答后再开本地 UDP |
| `Close() error` | 停止并禁止再重连 |
| `Peer() *Peer` | 当前 peer；重连窗口可能短暂为 nil，**发送优先用回调里的 peer** |

客户端 UDP：收到 login 应答且 `data=200` 后才绑定本地临时端口，发往 `host:udpPort`；此前 `SendUDP*` 返回 `ErrNotUDP`。
重连成功后会再次自动 login。业务在 `OnTCPResp` 里判定登录结果：

```go
if string(res) == sustom_statute.ResLogin {
    var code int
    _ = unmarshal(&code)
    if code == sustom_statute.LoginCodeOK { /* 登录成功 */ }
    if code == sustom_statute.LoginCodeFail { /* 登录失败，随后 TCP 会断 */ }
    return
}
```

### 7.2 客户端如何发送消息

```go
// 方式 A：Start 成功且已 OnTCPConnect 后
p := cli.Peer()
_ = p.SendTCPReq(1, []byte("rpc/get"), true, Req)
_ = p.SendUDPReq(1, []byte("telemetry"), false, telemetry)

// 方式 B：在 OnTCPConnect 里保存 peer 再发
```

收应答在 `OnTCPResp` / `OnUDPResp`。

---

## 8. 完整示例：服务端收请求并回复

```go
package main

import (
    "log"
    "os"
    "os/signal"

    "eal/pkg/sustom_statute"
)

type PingReq struct {
    ID string `json:"id"`
}

type PingResp struct {
    ID  string `json:"id"`
    OK  bool   `json:"ok"`
}

type SrvHandler struct{}

func (h *SrvHandler) OnTCPConnect(peer *sustom_statute.Peer) {
    log.Println("tcp connect", peer.RemoteAddr())
}

func (h *SrvHandler) OnDisconnect(peer *sustom_statute.Peer) {
    log.Println("tcp disconnect", peer.RemoteAddr())
}

func (h *SrvHandler) OnTCPReq(peer *sustom_statute.Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal sustom_statute.UnmarshalFunc) {
    log.Printf("TCP req org=%d res=%s seq=%d needReply=%v raw=%s", orgID, res, seq, needReply, data)

    var req PingReq
    if err := unmarshal(&req); err != nil {
        log.Println("unmarshal:", err)
        return
    }

    if needReply {
        // 关键：用同一个 seq 回应答；通道与请求一致用 TCP
        _ = peer.SendTCPResp(orgID, res, seq, PingResp{ID: req.ID, OK: true})
    }
}

func (h *SrvHandler) OnTCPResp(peer *sustom_statute.Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal sustom_statute.UnmarshalFunc) {
    // 若服务端也主动发过需回复的请求，在这里收应答
}

func (h *SrvHandler) OnUDPReq(peer *sustom_statute.Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal sustom_statute.UnmarshalFunc) {
    if needReply {
        _ = peer.SendUDPResp(orgID, res, seq, map[string]string{"ok": "1"})
    }
}

func (h *SrvHandler) OnUDPResp(peer *sustom_statute.Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal sustom_statute.UnmarshalFunc) {
}

func (h *SrvHandler) OnError(peer *sustom_statute.Peer, err error) bool {
    log.Println("error:", err)
    // true: 关掉这条 TCP；false: 继续
    return false
}

func main() {
    srv := sustom_statute.NewServer(9000, 9000)
    srv.SetHandler(&SrvHandler{})
    if err := srv.Start(); err != nil {
        log.Fatal(err)
    }
    defer srv.Close()

    // 某 org 登录后可主动推：
    // _ = srv.SendTCPReq(orgID, []byte("sys/notice"), false, map[string]string{"msg":"hi"})

    ch := make(chan os.Signal, 1)
    signal.Notify(ch, os.Interrupt)
    <-ch
}
```

请在 `SrvHandler` 中补充：

```go
func (h *SrvHandler) OnLogin(peer *sustom_statute.Peer, orgID byte) bool { return true }
```

**回复要点：**

1. 在对应通道的 `On*Req` 里处理；
2. 看 `needReply`；
3. 调用 `SendTCPResp` / `SendUDPResp`，**seq 用回调参数**；
4. `orgID`/`res` 通常原样带回，也可按业务改。

---

## 9. 完整示例：客户端发请求并收应答

```go
package main

import (
    "log"
    "time"

    "eal/pkg/sustom_statute"
)

type CliHandler struct{}

func (h *CliHandler) OnTCPConnect(peer *sustom_statute.Peer) {
    log.Println("connected", peer.RemoteAddr())
    // 连接成功后发 TCP 请求（需要回复）
    _ = peer.SendTCPReq(1, []byte("rpc/ping"), true, map[string]string{"id": "1"})
    // 同时可发 UDP 上报（不需回复）
    _ = peer.SendUDPReq(1, []byte("telemetry"), false, map[string]any{"t": 36.5})
}

func (h *CliHandler) OnDisconnect(peer *sustom_statute.Peer) {
    log.Println("disconnected")
}

func (h *CliHandler) OnTCPReq(peer *sustom_statute.Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal sustom_statute.UnmarshalFunc) {
    // 服务端主动推的请求
    if needReply {
        _ = peer.SendTCPResp(orgID, res, seq, map[string]string{"ack": "1"})
    }
}

func (h *CliHandler) OnTCPResp(peer *sustom_statute.Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal sustom_statute.UnmarshalFunc) {
    log.Printf("TCP resp res=%s seq=%d data=%s", res, seq, data)
    var resp map[string]any
    _ = unmarshal(&resp)
    log.Printf("parsed: %+v", resp)
}

func (h *CliHandler) OnUDPReq(peer *sustom_statute.Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal sustom_statute.UnmarshalFunc) {
}

func (h *CliHandler) OnUDPResp(peer *sustom_statute.Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal sustom_statute.UnmarshalFunc) {
    log.Printf("UDP resp: %s", data)
}

func (h *CliHandler) OnError(peer *sustom_statute.Peer, err error) bool {
    log.Println("error:", err)
    // true → 断开并自动重连
    return true
}

func main() {
    cli := sustom_statute.NewClient("127.0.0.1", 9000, 9000, 1) // orgID=1，连上后自动 login
    cli.SetHandler(&CliHandler{})
    if err := cli.Start(); err != nil {
        log.Fatal(err)
    }
    defer cli.Close()
    time.Sleep(time.Hour)
}
```

说明：`OnTCPConnect` 里立刻 `SendTCPReq` 时，服务端可能尚未处理完 login；更稳妥是等 `OnTCPResp` 收到 `res=login` 且 `data=200` 后再发业务。

---

## 10. 用 Frame 直接发送

当你需要精细控制 Flags / 多次改 data 再发送时：

```go
f := sustom_statute.New()
f.AsReq(true)
if err := f.MarshalDataBytes(1, []byte("rpc/x"), body); err != nil {
    return err
}
// 也可：f.BindMessage(...); f.AsReq(true)

if err := peer.SendTCPFrame(f); err != nil {
    return err
}

// 应答
f2 := sustom_statute.New()
f2.AsResp(seq)
_ = f2.MarshalDataBytes(orgID, res, respBody)
_ = peer.SendUDPFrame(f2)
```

等价快捷方式仍是 `SendTCPReq` / `SendTCPResp` 等。

---

## 11. 错误与 OnError 约定

### 11.1 Frame / Peer 常见错误（可用 `errors.Is`）

| 错误  | 场景  |
| --- | --- |
| `ErrShortBuffer` | Decode 缓冲不够一帧 |
| `ErrBadStart` / `ErrBadMagic` | 帧头不对 |
| `ErrResTooLarge` / `ErrDataTooLarge` | 长度超限 |
| `ErrBadCRC` | CRC 失败 |
| `ErrLengthMismatch` | Decode 后还有多余字节 |
| `ErrBadSeq` | Encode 时 seq 非法 |
| `ErrNilFrame` / `ErrNilTarget` / `ErrNilReader` | 空指针类 |
| `ErrNotTCP` / `ErrNotUDP` | Peer 不具备该通道 |
| `ErrNoHandler` | Start 前未 SetHandler |
| `ErrNilPeer` | nil Peer 上发送 |

### 11.2 OnError 返回值

| 角色  | 返回 true | 返回 false |
| --- | --- | --- |
| Server | 结束该 TCP 读循环并关闭连接，触发 `OnDisconnect` | 继续读（流式会尝试再同步） |
| Client | 断开当前连接，触发 `OnDisconnect`，然后 **自动重连**，成功再 `OnTCPConnect` | 继续尝试读写 |

---

## 12. 注意与限制

1. **不做 TCP↔UDP 会话绑定**：库不保证「同一客户端」的 TCP peer 与 UDP peer 是同一个对象；身份请放在 JSON/`res` 里由业务关联。
2. **服务端 TCP peer 不能 SendUDP**；UDP peer 不能 SendTCP。
3. **Handler 回调默认在读循环 goroutine 同步调用**；若回调里做重活，请自行丢到业务队列，注意 peer 生命周期。
4. **Send\*Req/Resp 每次临时 New Frame**；高频可用 `Send\*Frame` + 自管 Frame，但仍注意 Encode 返回缓冲复用问题。
5. **UDP 包长**：整帧过大易分片/丢包。
6. **超时**：需要对 TCP 读超时，请对 `peer` 底层连接自行 `SetReadDeadline`（当前 Peer 未导出 Conn；若需要可再扩展）。
7. **并发**：单连接读循环单 goroutine；多连接之间并行。对同一 Peer 发送已加写锁。

---

## 13. 文件一览

| 文件  | 内容  |
| --- | --- |
| `frame.go` | 规约帧编解码 |
| `handler.go` | `ServerHandler` / `ClientHandler` / `UnmarshalFunc` |
| `peer.go` | `Peer` 与全部发送方法 |
| `server.go` | `Server` |
| `client.go` | `Client` |
| `*_test.go` | 单元 / 联调测试 |

---

## 附录：最小调用顺序速查

### 起服务端

```text
NewServer → SetHandler(ServerHandler) → Start → (运行) → Close
```

### 起客户端

```text
NewClient → SetHandler(ClientHandler) → [SetReconnectDelay] → Start → (运行) → Close
```

### 收请求并 TCP 回复

```text
OnTCPReq(..., seq, needReply, unmarshal)
  → unmarshal(&req)
  → if needReply { peer.SendTCPResp(orgID, res, seq, resp) }
```

### 客户端发请求并等应答

```text
OnTCPConnect / Peer()
  → peer.SendTCPReq(orgID, res, true, req)
OnTCPResp(..., seq, unmarshal)
  → unmarshal(&resp)
```
