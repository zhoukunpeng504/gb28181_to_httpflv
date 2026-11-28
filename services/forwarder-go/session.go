package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
)

// camPathRe 解析 /http_rtp/{设备ID}/{通道ID}[.ps|/] 形式的路径。
var camPathRe = regexp.MustCompile(`^/(\d{2,20})/(\d{2,20})(\.ps|/)?$`)

// frameChanSize 是每个客户端的发送队列长度（约几秒画面）。
// 队列有界，某个客户端太慢时只丢它自己的帧，不影响同一路流的其他客户端。
const frameChanSize = 1024

type Forwarder struct {
	cfg    Config
	client *http.Client
	sem    chan struct{} // 并发客户端信号量
	active atomic.Int64
	total  atomic.Int64
	seq    atomic.Int64

	// 多路复用表：cam_url -> 上游流。锁序固定为 Forwarder.mu -> stream.mu
	mu          sync.Mutex
	streams     map[string]*stream
	streamSeq   atomic.Int64
	streamTotal atomic.Int64
}

func NewForwarder(cfg Config) *Forwarder {
	return &Forwarder{
		cfg: cfg,
		client: &http.Client{
			Timeout: cfg.InviteTimeout,
			Transport: &http.Transport{
				MaxIdleConns:        512,
				MaxIdleConnsPerHost: 256,
				IdleConnTimeout:     60 * time.Second,
			},
		},
		sem:     make(chan struct{}, cfg.MaxSessions),
		streams: make(map[string]*stream),
	}
}

// HandleStream 是一个客户端的完整流程：
// 订阅（必要时新建）这路 cam 的上游取流 -> 把扇出过来的 PS 帧写给客户端 -> 结束时退订。
// 同一个 cam_url 的多个客户端共享同一路上游，最后一个退订时才取消点播。
func (f *Forwarder) HandleStream(c *gin.Context) {
	m := camPathRe.FindStringSubmatch(c.Param("path"))
	if m == nil {
		c.String(http.StatusNotFound, "bad path, expect /http_rtp/{devId}/{chanId}.ps")
		return
	}
	camURL := fmt.Sprintf("gb28181://%s/%s", m[1], m[2])

	// 超过最大并发直接拒绝，避免雪崩
	select {
	case f.sem <- struct{}{}:
		defer func() { <-f.sem }()
	default:
		c.String(http.StatusServiceUnavailable, "too many sessions")
		return
	}
	f.active.Add(1)
	f.total.Add(1)
	defer f.active.Add(-1)

	lg := newSessionLogger(fmt.Sprintf("%d %s %s", f.seq.Add(1), camURL, c.ClientIP()))
	start := time.Now()
	lg.Printf("会话开始")

	ctx := c.Request.Context()

	// 1. 订阅上游：已有同一路流就直接复用，否则占端口 + 点播
	st, sub, err := f.acquire(ctx, camURL, lg)
	if err != nil {
		switch {
		case ctx.Err() != nil:
			lg.Printf("等待上游期间客户端已断开")
		case errors.Is(err, errNoPort):
			lg.Printf("分配收流端口失败: %v", err)
			c.String(http.StatusInternalServerError, "no available port")
		default:
			lg.Printf("上游取流失败: %v", err)
			c.String(http.StatusBadGateway, "invite camera failed")
		}
		return
	}
	defer f.release(st, sub)

	// 2. 回 HTTP 头，之后就是裸 PS 流
	h := c.Writer.Header()
	h.Set("Content-Type", "video/mpegps")
	h.Set("Cache-Control", "no-cache")
	h.Set("Access-Control-Allow-Origin", "*")
	h.Set("Access-Control-Allow-Methods", "GET, OPTIONS")
	h.Set("Access-Control-Allow-Credentials", "true")
	c.Writer.WriteHeader(http.StatusOK)
	c.Writer.Flush()

	// 3. 循环发送，超时无数据即结束
	sent := f.pump(ctx, c, st, sub, lg)
	lg.Printf("会话结束, 时长 %s, 发送 %d 帧, 丢弃 %d 帧, 该路流剩余 %d 个客户端",
		time.Since(start).Truncate(time.Millisecond), sent, lg.Drops(), st.subCount())
}

// pump 把扇出过来的 PS 帧写给客户端，返回发送的帧数。
func (f *Forwarder) pump(ctx context.Context, c *gin.Context, st *stream, sub *subscriber, lg *sessionLogger) int64 {
	var sent int64
	timeout := f.cfg.FirstFrameTimeout // 首帧允许等久一点
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			lg.Printf("客户端断开")
			return sent
		case <-st.done:
			lg.Printf("上游已结束")
			return sent
		case <-timer.C:
			lg.Printf("%s 内没有收到流数据，结束会话", timeout)
			return sent
		case frame := <-sub.ch:
			if _, err := c.Writer.Write(frame); err != nil {
				lg.Printf("发送失败: %v", err)
				return sent
			}
			c.Writer.Flush()
			sent++
			timeout = f.cfg.IdleTimeout
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(timeout)
		}
	}
}

// allocPortPair 随机挑一个偶数端口，同时占住 port 和 port+1。
// 直接持有 listener 而不是"探测后释放"，因此不会出现并发抢占同一端口的情况。
func (f *Forwarder) allocPortPair() (rtp, rtcp net.Listener, port int, err error) {
	span := (f.cfg.PortEnd - f.cfg.PortStart) / 2
	for i := 0; i < 200; i++ {
		p := f.cfg.PortStart + rand.Intn(span)*2
		l1, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", p))
		if err != nil {
			continue
		}
		l2, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", p+1))
		if err != nil {
			l1.Close()
			continue
		}
		return l1, l2, p, nil
	}
	return nil, nil, 0, errNoPort
}

func (f *Forwarder) invite(ctx context.Context, camURL string, port int, lg *sessionLogger) error {
	body, err := f.post(ctx, f.cfg.InviteAPI, camURL, port)
	if err != nil {
		return err
	}
	lg.Printf("点播成功 resp=%s", body)
	return nil
}

func (f *Forwarder) cancelInvite(camURL string, port int, lg *sessionLogger) {
	if f.cfg.CancelInviteAPI == "" {
		lg.Printf("未配置 CANCEL_INVITE_API，跳过取消点播")
		return
	}
	// 会话的 ctx 此时已取消，取消点播必须用独立 ctx
	ctx, cancel := context.WithTimeout(context.Background(), f.cfg.InviteTimeout)
	defer cancel()
	body, err := f.post(ctx, f.cfg.CancelInviteAPI, camURL, port)
	if err != nil {
		lg.Printf("取消点播失败: %v", err)
		return
	}
	lg.Printf("取消点播 resp=%s", body)
}

// post 按 JSON 或表单方式调用信令接口，参数与 python 版完全一致。
func (f *Forwarder) post(ctx context.Context, api, camURL string, port int) (string, error) {
	var (
		req         *http.Request
		err         error
		contentType string
		payload     io.Reader
	)
	if f.cfg.PostType == "JSON" {
		b, _ := json.Marshal(map[string]any{
			"cam_url":   camURL,
			"play_ip":   f.cfg.RecvStreamIP,
			"play_port": port,
			"mode":      f.cfg.Mode,
		})
		payload = bytes.NewReader(b)
		contentType = "application/json"
	} else {
		v := url.Values{}
		v.Set("cam_url", camURL)
		v.Set("play_ip", f.cfg.RecvStreamIP)
		v.Set("play_port", strconv.Itoa(port))
		v.Set("mode", f.cfg.Mode)
		payload = bytes.NewBufferString(v.Encode())
		contentType = "application/x-www-form-urlencoded"
	}
	if req, err = http.NewRequestWithContext(ctx, http.MethodPost, api, payload); err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", contentType)

	resp, err := f.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= 400 {
		return "", fmt.Errorf("http %d: %s", resp.StatusCode, b)
	}
	return string(b), nil
}

// HandleStatus 便于运维查看当前并发情况：既看客户端数，也看实际点播的上游路数。
func (f *Forwarder) HandleStatus(c *gin.Context) {
	f.mu.Lock()
	streams := make([]gin.H, 0, len(f.streams))
	for _, st := range f.streams {
		st.mu.Lock()
		clients := len(st.subs)
		st.mu.Unlock()
		streams = append(streams, gin.H{
			"cam_url":  st.cam,
			"port":     st.port,
			"clients":  clients,
			"frames":   st.frames.Load(),
			"uptime_s": int64(time.Since(st.start).Seconds()),
		})
	}
	f.mu.Unlock()

	c.JSON(http.StatusOK, gin.H{
		"active_sessions": f.active.Load(), // 在线客户端数
		"total_sessions":  f.total.Load(),
		"max_sessions":    f.cfg.MaxSessions,
		"active_streams":  len(streams), // 实际点播的上游路数
		"total_streams":   f.streamTotal.Load(),
		"multiplex":       f.cfg.Multiplex,
		"mode":            f.cfg.Mode,
		"recv_stream_ip":  f.cfg.RecvStreamIP,
		"streams":         streams,
	})
}
