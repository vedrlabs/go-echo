package go_echo

// ServerHandler 服务端回调。登录成功后的会话生命周期、收包都从这里通知业务。
type ServerHandler interface {
	// TCPAcceptOrUDPReadErrorHandle TCP Accept 或 UDP Read 的非超时错误。返回 true 则 Close 整个服务端。
	TCPAcceptOrUDPReadErrorHandle(err error) bool

	// ClientLoginHandle 登录成功，已写入 LoggedClients，可开始收 UDP / 下发 TCP。
	ClientLoginHandle(ip string, slaveId byte)

	// ClientLoginErrorHandle TCP 已连上但未在时限内正确登录（超时、密码、时间偏差、非登录首包等），连接已断开。
	ClientLoginErrorHandle(ip string, err error)

	// ClientSyncIdleHandle 超过 SetSyncIdle 秒未收到成功的 data_sync，连接已断开。心跳丢失走 Unexpected，不走这里。
	ClientSyncIdleHandle(ip string, slaveId byte)

	// ClientReadErrorHandle 登录后 TCP 读发生非超时错误。返回 true 则踢掉该客户端。
	ClientReadErrorHandle(ip string, slaveId byte, err error) bool

	// ClientUnexpectedDisConnHandle 非主动登出的断开（心跳丢失、读错误、slaveId 错、服务端 Close 等）。
	ClientUnexpectedDisConnHandle(ip string, slaveId byte, err error)

	// ClientTimeWarnHandle 心跳 JSON 里客户端时间与本机偏差超过 SetNCT。
	ClientTimeWarnHandle(ip string, slaveId byte, clientHeartBeatTs int64, receivedTs int64)

	// ClientInitiativeDisConnHandle 客户端发了 logout_req，服务端已拆连接。
	ClientInitiativeDisConnHandle(ip string, slaveId byte)

	// ReceivedClientNoReplyMsgHandle 客户端发来的业务 TCP 请求且不需回复（bit3=req, bit2=0）。
	ReceivedClientNoReplyMsgHandle(ip string, slaveId byte, topic string, data []byte)

	// ReceivedClientReplyMsgHandle 客户端发来、需要回复的业务 TCP 请求（bit3=req, bit2=1）。
	// 返回的 topic/data 由库按同一 seq、bit3=resp 写出；topic 空则不回。
	ReceivedClientReplyMsgHandle(ip string, slaveId byte, topic string, data []byte) (respTopic string, respData []byte)

	// ReceivedUDPMsgHandle 已登录客户端发来的业务 UDP（不含 data_sync）。协议上不回复。
	// 默认 d 复用解码缓冲，返回前须用完或自拷；SetUDPCopyPayload(true) 后为独立副本。
	ReceivedUDPMsgHandle(ip string, slaveId byte, topic string, d []byte)

	// ReceivedDataSnapHandle 一条合法非空 data_sync（JSON 数组，可能多条 DataSnap）。调用前已续约 sync idle。
	ReceivedDataSnapHandle(ip string, slaveId byte, snaps []*DataSnap)
}
