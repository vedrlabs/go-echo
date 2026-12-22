package go_echo

// BuildDataSnap 新建一条设备快照。devType/devCode 对应 JSON 的 dt/dc。
func BuildDataSnap(devType, devCode string) *DataSnap {
	return &DataSnap{DevType: devType, DevCode: devCode}
}

// DataSnap 客户端 UDP data_sync 的一条设备数据。SyncData 可一次发多条。
type DataSnap struct {
	DevType string      `json:"dt"` // 设备类型
	DevCode string      `json:"dc"` // 设备编码
	Items   []*DataItem `json:"items"`
}

// AppendDataSlice 把 map 里每一项追加为 DataItem，共用同一个 ts。
func (s *DataSnap) AppendDataSlice(dataSlice map[string]any, ts int64) *DataSnap {
	for k, v := range dataSlice {
		s.Items = append(s.Items, &DataItem{DataCode: k, Ts: ts, Value: v})
	}
	return s
}

// AppendData 追加一条测点。value 只允许 float64、int64、string、bool、[]byte
// （以及会编成 int64/float64 的短整型/float32）；不要 nil。
func (s *DataSnap) AppendData(dataCode string, value any, ts int64) *DataSnap {
	s.Items = append(s.Items, &DataItem{DataCode: dataCode, Ts: ts, Value: value})
	return s
}

// DataItem 一条测点。[]byte 上线时编成 base64 字符串，对端收到的是 string。
type DataItem struct {
	DataCode string `json:"dc"` // 测点编码
	Ts       int64  `json:"ts"` // 秒级时间戳
	Value    any    `json:"v"`  // 测点值
}
