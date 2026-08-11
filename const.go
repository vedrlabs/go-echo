package go_echo

// ResLogin 内置保留资源标识：客户端 TCP 连上后自动 login；服务端据此建连接表。业务禁止使用。
const ResLogin = "login"

// login 应答 data（JSON 数字）功能码。
const (
	LoginCodeOK   = 200 // 登录成功
	LoginCodeFail = 500 // 登录失败
)

var resLoginBytes = []byte(ResLogin)
