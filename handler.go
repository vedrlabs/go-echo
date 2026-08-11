package go_echo

import (
	"encoding/json"
)

// UnmarshalFunc 将当前消息 data（JSON）反序列化到 v；基于回调时的 data 拷贝，回调返回后仍可用。
type UnmarshalFunc func(v any) error

// ServerHandler 服务端业务回调。
type ServerHandler interface {
	// OnTCPConnect 有客户端 TCP 连上（此时尚未 login）
	OnTCPConnect(peer *Peer)
	// OnDisconnect 该客户端 TCP 断开
	OnDisconnect(peer *Peer)

	// OnLogin 收到内置 login 请求（res="login" 且 data 为空）。
	// 返回 true：写入连接表（同 orgId 顶号），并由库自动回 login 应答（data=200）；
	// 返回 false：回 login 应答（data=500），不绑定并断开该 TCP；未入表前 UDP 不派发。
	OnLogin(peer *Peer, orgID byte) bool

	OnTCPReq(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc)
	OnTCPResp(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc)
	OnUDPReq(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc)
	OnUDPResp(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc)

	// OnError 读/解码等错误。返回 true：关闭该 TCP 连接；返回 false：忽略并尽量继续。
	OnError(peer *Peer, err error) bool
}

// ClientHandler 客户端业务回调。
type ClientHandler interface {
	// OnTCPConnect TCP 连上或重连成功
	OnTCPConnect(peer *Peer)
	// OnDisconnect TCP 断开（随后可能自动重连）
	OnDisconnect(peer *Peer)

	OnTCPReq(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc)
	OnTCPResp(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc)
	OnUDPReq(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc)
	OnUDPResp(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc)

	// OnError 读/解码等错误。返回 true：断开并自动重连；返回 false：忽略并尽量继续。
	OnError(peer *Peer, err error) bool
}

// msgHandler 仅消息投递用的内部接口（Server/Client Handler 均满足）。
type msgHandler interface {
	OnTCPReq(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc)
	OnTCPResp(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc)
	OnUDPReq(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc)
	OnUDPResp(peer *Peer, orgID byte, res, data []byte, seq uint16, needReply bool, unmarshal UnmarshalFunc)
}

// dispatchFrame 按通道与方向回调；res/data 拷贝后传入；unmarshal 基于 data 拷贝。
func dispatchFrame(h msgHandler, peer *Peer, f *Frame, viaTCP bool) {
	if h == nil || f == nil {
		return
	}
	orgID, res0, data0 := f.Message()
	res := append([]byte(nil), res0...)
	data := append([]byte(nil), data0...)
	seq := f.Seq()
	need := f.NeedReply()
	unmarshal := func(v any) error {
		if v == nil {
			return ErrNilTarget
		}
		return json.Unmarshal(data, v)
	}

	switch {
	case viaTCP && f.IsReq():
		h.OnTCPReq(peer, orgID, res, data, seq, need, unmarshal)
	case viaTCP && f.IsResp():
		h.OnTCPResp(peer, orgID, res, data, seq, need, unmarshal)
	case !viaTCP && f.IsReq():
		h.OnUDPReq(peer, orgID, res, data, seq, need, unmarshal)
	default:
		h.OnUDPResp(peer, orgID, res, data, seq, need, unmarshal)
	}
}
