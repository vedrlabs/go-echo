package go_echo

// ClientHandler 客户端回调。断线与 need_re_login 由库自动重连；会话被拆掉前会 OnError。
type ClientHandler interface {
	// OnLoginHandle 登录结果；重连成功也会再调一次 ok=true
	OnLoginHandle(ok bool, msg string)

	// OnErrorHandle 运行期失败（心跳写出、回包失败、读错误、非法帧等）。可能与读循环并发，自行加锁。
	// 连接已死时库会接着拆会话并重连；组帧失败等则不断开，只通知。
	OnErrorHandle(err error)

	// OnTCPReqHandle 服务端主动发来的、需要回复的 TCP 请求（bit3=req, bit2=需回复）。
	// 返回的 topic/data 按同一 seq、bit3=resp 回给服务端；topic 为空则不回。
	OnTCPReqHandle(seq uint16, topic string, data []byte) (respTopic string, respData []byte)

	// OnTCPRespHandle 自己发出的、需要回复的 TCP 请求的应答（bit3=resp；用发出时的 seq 对号）。
	OnTCPRespHandle(seq uint16, topic string, data []byte)

	// OnTCPPushHandle 服务端不等回复的主动推送（bit3=req, bit2=不需回复），如 SendTCPNoReply。
	OnTCPPushHandle(seq uint16, topic string, data []byte)

	// OnControlHandle 收到服务端 ctrl_req。value 可用 GetXxxValue 取值。
	// 返回 error：若本帧需回复，库回 ctrl_resp（nil→code=200；非 nil→code=500 且 msg=err）；
	// 不需回复时返回值忽略。
	OnControlHandle(devType, devCode, tag string, retry byte, value *Value) error

	// OnTimeWarnHandle 心跳应答里服务端认为时钟偏差过大
	OnTimeWarnHandle(serverTs int64)
}
