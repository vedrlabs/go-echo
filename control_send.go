package go_echo

import (
	"encoding/json"
	"net/http"
)

// prepareControlPayload 组包内 controlCmd、verify 后编成 ctrl_req JSON。
func prepareControlPayload(devType, devCode, tag string, retry byte, value any) ([]byte, error) {
	cmd := &controlCmd{DevType: devType, DevCode: devCode, Tag: tag, Retry: retry}
	if err := cmd.SetValue(value); err != nil {
		return nil, err
	}
	if err := cmd.verify(); err != nil {
		return nil, err
	}
	return json.Marshal(cmd)
}

// buildControlCmdResp 按命令回显 dt/dc/tag；err==nil 时 code=200，否则 500 且 Msg=err.Error()。
func buildControlCmdResp(cmd *controlCmd, err error) *controlCmdResp {
	r := &controlCmdResp{}
	if cmd != nil {
		r.DevType, r.DevCode, r.Tag = cmd.DevType, cmd.DevCode, cmd.Tag
	}
	if err != nil {
		r.Code, r.Msg = http.StatusInternalServerError, err.Error()
	} else {
		r.Code = http.StatusOK
	}
	return r
}

// MarshalJSON 把内层 value 编成 JSON（供 ctrl_req 载荷使用）。
func (v *Value) MarshalJSON() ([]byte, error) {
	if v == nil {
		return []byte("null"), nil
	}
	return json.Marshal(v.value)
}

// UnmarshalJSON 从 JSON 解到内层 value。
func (v *Value) UnmarshalJSON(b []byte) error {
	if v == nil {
		return ErrNilValue
	}
	var raw any
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	return v.Set(raw)
}
