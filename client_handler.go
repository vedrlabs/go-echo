package go_echo

// ClientHandler 客户端回调。断线与 need_re_login 由库自动重连；会话被拆掉前会 OnError。
type ClientHandler interface {
	// OnLoginHandle 登录结果；重连成功也会再调一次 ok=true
	OnLoginHandle(ok bool, msg string)

	// OnErrorHandle 运行期失败（心跳写出、回包失败、读错误、非法帧等）。可能与读循环并发，自行加锁。
	// 连接已死时库会接着拆会话并重连；组帧失败等则不断开，只通知。
	OnErrorHandle(err error)

	// OnTCPReqHandle 服务端主动发来的、需要回复的 TCP。返回的 topic/data 按同一 seq 回给服务端；topic 为空则不回。
	OnTCPReqHandle(seq byte, topic string, data []byte) (respTopic string, respData []byte)

	// OnTCPRespHandle 收到自己发出的、需要回复的 TCP 请求的应答，以及服务端不等回复的主动推送（用发出时的 seq 对号）。
	OnTCPRespHandle(seq byte, topic string, data []byte)

	// OnTimeWarnHandle 心跳应答里服务端认为时钟偏差过大
	OnTimeWarnHandle(serverTs int64)
}
