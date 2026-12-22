package go_echo

import (
	"net/http"
	"time"
)

/*----------------登录--------------------*/

// LoginReq 登录请求
type LoginReq struct {
	SlaveId     byte   `json:"sid"`   //客户端地址
	Pwd         string `json:"pwd"`   //登录密码
	HeartBeatTs int64  `json:"hb_ts"` //心跳周期，单位秒，不能是0
	Ts          int64  `json:"ts"`    //时间戳
}

// verify 校验 slaveId、心跳周期、密码、时间戳偏差。失败对应 ErrSlaveIDReserved / ErrInvalidHeartBeat / ErrPassword / ErrTimeSkew。
func (l *LoginReq) verify(pwd string, nct int64) (err error) {
	if l.SlaveId == serverSlaveID {
		err = ErrSlaveIDReserved
		return
	}
	//校验心跳周期
	if l.HeartBeatTs < 1 || l.HeartBeatTs > 30 {
		err = ErrInvalidHeartBeat
		return
	}
	//校验密码
	if l.Pwd != pwd {
		//密码错误，直接返回错误
		err = ErrPassword
		return
	}
	if tsSkewTooLarge(l.Ts, nct) {
		err = ErrTimeSkew
		return
	}
	return
}

// tsSkewTooLarge 客户端时间戳与本机相差是否超过 nct 秒（含未来、过去）
func tsSkewTooLarge(ts, nct int64) bool {
	d := time.Now().Unix() - ts
	if d < 0 {
		d = -d
	}
	return d > nct
}

// buildLoginResp err==nil 时 code=200，否则 500 且 Msg=err.Error()。
func buildLoginResp(err error) *LoginResp {
	lr := &LoginResp{}
	if err != nil {
		lr.Code, lr.Msg = http.StatusInternalServerError, err.Error()
	} else {
		lr.Code = http.StatusOK
	}
	return lr
}

// LoginResp 登录响应
type LoginResp struct {
	Code int    `json:"code"` //登录结果
	Msg  string `json:"msg"`  //结果说明
}

/*----------------心跳--------------------*/

// HeartBeatReq 客户端 hb_req 载荷。sid 必须与登录 slaveId 一致。
type HeartBeatReq struct {
	SlaveId byte  `json:"sid"` // 客户端地址
	Ts      int64 `json:"ts"`  // 秒级时间戳
}

// verify 时间戳偏差是否超过 nct 秒；true 表示需要客户端校时。
func (h *HeartBeatReq) verify(nct int64) bool {
	return tsSkewTooLarge(h.Ts, nct)
}

// buildHeartBeatResp nct=true 时客户端会收到 OnTimeWarnHandle。
func buildHeartBeatResp(nct bool) *HeartBeatResp {
	return &HeartBeatResp{Ts: time.Now().Unix(), NeedCheckTs: nct}
}

// HeartBeatResp 服务端 hb_resp。NeedCheckTs 为真表示偏差过大。
type HeartBeatResp struct {
	Ts          int64 `json:"ts"`  // 秒级时间戳
	NeedCheckTs bool  `json:"nct"` // 时间戳差距较大
}
