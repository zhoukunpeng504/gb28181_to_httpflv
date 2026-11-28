package main

import (
	"log"
	"os"
	"strconv"
	"time"
)

// Config 全部配置项均来自环境变量，与 python 版 tcp_forwarder.py 保持一致。
type Config struct {
	ListenPort      int    // HTTP 服务端口（python 版固定 8019）
	RecvStreamIP    string // 本机收流 IP，告诉信令服务把 RTP 发到这里
	InviteAPI       string // 点播接口
	CancelInviteAPI string // 停止点播接口，为空则不调用
	PostType        string // JSON / FORM
	Mode            string // 当前收流实现仅支持 RTP over TCP

	PortStart int // 收流端口范围（只取偶数端口，port+1 预留给 RTCP）
	PortEnd   int

	MaxSessions       int           // 最大并发客户端数
	FirstFrameTimeout time.Duration // 点播后等待首帧的超时
	IdleTimeout       time.Duration // 推流中断多久后结束会话
	InviteTimeout     time.Duration // 调用信令接口的超时

	Multiplex    bool          // 同一 cam_url 的多个客户端是否共用一路上游取流
	KeyFrameWait time.Duration // 中途加入的客户端最多等多久关键帧再开始发，0 表示不等
}

func loadConfig() Config {
	c := Config{
		ListenPort:      envInt("LISTEN_PORT", envInt("HTTPFLV_PORT", 8019)),
		RecvStreamIP:    envStr("RECV_RTP_IP", "127.0.0.1"),
		InviteAPI:       envStr("INVITE_API", "http://127.0.0.1:5061/api/invite_camera"),
		CancelInviteAPI: envOptional("CANCEL_INVITE_API", "http://127.0.0.1:5061/api/cancel_invite_camera"),
		PostType:        envStr("INVITE_POST_TYPE", "JSON"),
		Mode:            envStr("RTP_MODE", envStr("MODE", "TCP")),

		PortStart: envInt("PORT_START", 25000),
		PortEnd:   envInt("PORT_END", 55000),

		MaxSessions:       envInt("MAX_SESSIONS", 9000),
		FirstFrameTimeout: envDur("FIRST_FRAME_TIMEOUT", 10*time.Second),
		IdleTimeout:       envDur("IDLE_TIMEOUT", 5*time.Second),
		InviteTimeout:     envDur("INVITE_TIMEOUT", 3*time.Second),

		Multiplex:    envBool("MULTIPLEX", true),
		KeyFrameWait: envDur("KEY_FRAME_WAIT", 0*time.Second),
	}
	if c.Mode != "TCP" {
		log.Fatalf("当前仅支持 RTP_MODE=TCP，收到: %s", c.Mode)
	}
	if c.PortStart%2 != 0 {
		c.PortStart++
	}
	if c.PortEnd-c.PortStart < 100 {
		log.Fatalf("端口范围太小: %d-%d", c.PortStart, c.PortEnd)
	}
	return c
}

func envStr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// envOptional 允许通过显式设置空值关闭可选接口。
func envOptional(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
		log.Printf("环境变量 %s=%q 不是数字，使用默认值 %d", key, v, def)
	}
	return def
}

func envBool(key string, def bool) bool {
	if v := os.Getenv(key); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
		log.Printf("环境变量 %s=%q 不是布尔值(如 true/false/0/1)，使用默认值 %v", key, v, def)
	}
	return def
}

func envDur(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
		log.Printf("环境变量 %s=%q 不是合法时长(如 5s)，使用默认值 %s", key, v, def)
	}
	return def
}
