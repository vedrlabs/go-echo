package go_echo

import "errors"

var (
	ErrNoHandler             = errors.New("echo handler is empty")                                        // Open/Connect 时未设 Handler
	ErrNoLogger              = errors.New("echo info/error log is empty")                                 // 服务端 Open 前未 Bind 日志
	ErrAlreadyRunning        = errors.New("echo client is already running")                               // 已 Connect 且未 Close 时再次 Connect
	ErrReservedTopic         = errors.New("reserved topic")                                               // 业务发送占用了 login/hb/logout/data_sync 等内置 topic
	ErrSlaveIDReserved       = errors.New("slaveId 0xFF is reserved for server")                          // 客户端不能用 0xFF
	ErrInvalidHeartBeat      = errors.New("invalid heart beat ts, must be between 1s and 30s")            // 心跳周期不在 1–30 秒
	ErrUDPNotReady           = errors.New("udp is not ready")                                             // 尚未登录绑 UDP 就发 UDP
	ErrNotConnected          = errors.New("the client has not connected")                                 // TCP 未就绪或会话已拆
	ErrOnlyIPv4              = errors.New("only ipv4 is supported")                                       // 对端不是 IPv4
	ErrLoginTimeout          = errors.New("the connection login timed out")                               // 时限内未完成正确登录
	ErrClientClosed          = errors.New("the client voluntarily closes the connection")                 // 客户端会话 ctx 已取消
	ErrEmptyTopic            = errors.New("empty topic")                                                  // 组帧时 topic 为空
	ErrFrameTooLong          = errors.New("frame too long")                                               // 超过 65535 字节帧上限
	ErrPassword              = errors.New("the password is not correct")                                  // 登录密码不对
	ErrTimeSkew              = errors.New("the time is out of range")                                     // 登录时间戳偏差超过 NCT
	ErrNeedReLogin           = errors.New("client need re login")                                         // 服务端要求重登；客户端会自动重连
	ErrServerClosed          = errors.New("echo server closed")                                           // 服务端已 Close
	ErrSlaveIDMismatch       = errors.New("slaveId mismatch")                                             // 帧头 slaveId 与登录/JSON 不一致
	ErrHeartbeatLost         = errors.New("no heartbeat sent for a long time, the default disconnection") // 超过 3 个心跳周期无 hb_req
	ErrClientNotExist        = errors.New("client not exist")                                             // 向未登录的 slaveId 发 TCP
	ErrBadLoginFrame         = errors.New("not the correct login frame")                                  // login_req JSON 无法解析
	ErrBadHeartBeatFrame     = errors.New("not the correct heartBeat frame")                              // hb_req JSON 无法解析
	ErrNotTCPAddr            = errors.New("not a tcp address")                                            // RemoteAddr 不是 *TCPAddr
	ErrReplyTimeout          = errors.New("wait reply timeout")                                           // SendTCP 等待同 seq 回包超时
	ErrNilDataSnap           = errors.New("data snap is nil")                                             // SyncData/队列 Push 收到空快照
	ErrUnsupportedDataValue  = errors.New("data value must be float64, int64, string, bool or []byte")    // DataItem.Value 类型不支持
	ErrBadDataSyncJSON       = errors.New("invalid data_sync json")                                       // UDP data_sync 不是合法数组 JSON
	ErrBadFrame              = errors.New("invalid frame")                                                // UDP 包里找不到合法 0x68…0x16 帧
	ErrInvalidSyncIdle       = errors.New("sync idle must be between 5s and 600s")                        // Open 时 SetSyncIdle 越界或未设
	ErrSyncIdle              = errors.New("no data_sync for too long, disconnect")                        // 超过 sync idle 无成功 data_sync
	ErrNilControlCmd         = errors.New("control cmd is nil")                                           // controlCmd 为空
	ErrNilValue              = errors.New("control value is nil")                                         // *Value 为空
	ErrEmptyControlField     = errors.New("control cmd dt/dc/tag must not be empty")                      // 控制命令缺必填字段
	ErrControlValueType      = errors.New("control value type mismatch")                                  // GetXxxValue 类型对不上
	ErrControlValueRange     = errors.New("control value out of range")                                   // GetXxxValue 超出目标类型范围
	ErrInvalidControlTimeout = errors.New("control timeout must be > 0")                                  // SendControl 的 timeout 非法
	ErrControlRespTopic      = errors.New("control reply topic must be ctrl_resp")                        // 控制应答 topic 不是 ctrl_resp
	ErrBadControlResp        = errors.New("invalid control resp json")                                    // ctrl_resp JSON 无法解析
)
