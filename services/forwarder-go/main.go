// GB28181 PS 流转发服务（Go 版，对应 python 的 tcp_forwarder.py）。
//
// 客户端 GET http://ip:8019/http_rtp/{设备ID}/{通道ID}.ps
// 服务端为这一路点播随机分配一个收流端口，调用信令接口让设备把 RTP 推过来，
// 解析成 PS 帧后以 HTTP chunked 的方式源源不断写给客户端。
package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	cfg := loadConfig()
	log.Printf("listen_port=%d recv_stream_ip=%s mode=%s post_type=%s max_sessions=%d",
		cfg.ListenPort, cfg.RecvStreamIP, cfg.Mode, cfg.PostType, cfg.MaxSessions)
	log.Printf("invite_api=%s cancel_invite_api=%s port_range=%d-%d",
		cfg.InviteAPI, cfg.CancelInviteAPI, cfg.PortStart, cfg.PortEnd)
	log.Printf("multiplex=%v key_frame_wait=%s", cfg.Multiplex, cfg.KeyFrameWait)

	f := NewForwarder(cfg)

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())
	// 用通配符统一接收，再按正则解析设备号/通道号，兼容 xxx.ps 和 xxx/ 两种写法
	r.GET("/http_rtp/*path", f.HandleStream)
	r.GET("/gb28181/*path", f.HandleStream)
	r.GET("/status", f.HandleStatus)

	ln, err := listen(cfg.ListenPort)
	if err != nil {
		log.Fatalf("监听 %d 失败: %v", cfg.ListenPort, err)
	}

	srv := &http.Server{
		Handler:           r,
		ReadHeaderTimeout: 10 * time.Second,
		// WriteTimeout 必须为 0：推流是长连接，不能有写超时
	}

	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Fatalf("服务退出: %v", err)
		}
	}()
	log.Printf("gbs_tcp_forwarder 已启动: http://0.0.0.0:%d/http_rtp/{devId}/{chanId}.ps", cfg.ListenPort)

	// 优雅退出：不再接受新连接，给在线的流 5 秒收尾时间
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Printf("收到退出信号，正在关闭...")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv.Shutdown(ctx)
	log.Printf("已退出")
}

// listen 创建监听socket，并把发送缓冲调大到 32MB（accept 出来的连接会继承），
// 视频码率突发时不至于因为内核缓冲太小而卡顿。
func listen(port int) (net.Listener, error) {
	lc := net.ListenConfig{
		Control: func(network, address string, c syscall.RawConn) error {
			return c.Control(func(fd uintptr) {
				syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_SNDBUF, 32*1024*1024)
			})
		},
	}
	return lc.Listen(context.Background(), "tcp", fmt.Sprintf("0.0.0.0:%d", port))
}
