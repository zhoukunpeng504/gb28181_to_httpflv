package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

// buildRTP 组装一个 RTP over TCP 包：2 字节长度 + 12 字节 RTP 头 + 负载
func buildRTP(seq uint16, marker bool, payload []byte) []byte {
	pkt := make([]byte, rtpHeaderLen+len(payload))
	pkt[0] = 0x80
	pkt[1] = 96 // payload type
	if marker {
		pkt[1] |= 0x80
	}
	binary.BigEndian.PutUint16(pkt[2:4], seq)
	copy(pkt[rtpHeaderLen:], payload)

	out := make([]byte, 2+len(pkt))
	binary.BigEndian.PutUint16(out[:2], uint16(len(pkt)))
	copy(out[2:], pkt)
	return out
}

// startFakeDevice 模拟摄像机：连到转发服务分配的端口，推 frames 里的每一帧（拆成两个 RTP 包）
func startFakeDevice(t *testing.T, port int, frames [][]byte) {
	go func() {
		var conn net.Conn
		var err error
		for i := 0; i < 50; i++ { // 等待 listener 就绪
			conn, err = net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
			if err == nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if err != nil {
			t.Errorf("模拟设备连接失败: %v", err)
			return
		}
		defer conn.Close()
		var seq uint16
		for _, f := range frames {
			half := len(f) / 2
			conn.Write(buildRTP(seq, false, f[:half]))
			seq++
			conn.Write(buildRTP(seq, true, f[half:]))
			seq++
			time.Sleep(10 * time.Millisecond)
		}
		time.Sleep(500 * time.Millisecond)
	}()
}

func newTestSetup(t *testing.T, frames [][]byte) (streamURL string, canceled chan string, cleanup func()) {
	canceled = make(chan string, 4)

	// 模拟信令服务：收到点播后让"设备"往指定端口推流
	var sig *httptest.Server
	sig = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			CamURL   string `json:"cam_url"`
			PlayIP   string `json:"play_ip"`
			PlayPort int    `json:"play_port"`
			Mode     string `json:"mode"`
		}
		json.NewDecoder(r.Body).Decode(&body)
		if r.URL.Path == "/cancel" {
			select { // 非阻塞，避免并发用例把测试服务的 handler 堵住
			case canceled <- body.CamURL:
			default:
			}
			w.Write([]byte(`{"code":0}`))
			return
		}
		startFakeDevice(t, body.PlayPort, frames)
		w.Write([]byte(`{"code":0}`))
	}))

	cfg := Config{
		RecvStreamIP:      "127.0.0.1",
		InviteAPI:         sig.URL + "/invite",
		CancelInviteAPI:   sig.URL + "/cancel",
		PostType:          "JSON",
		Mode:              "TCP",
		PortStart:         40000,
		PortEnd:           41000,
		MaxSessions:       40,
		FirstFrameTimeout: 3 * time.Second,
		IdleTimeout:       time.Second,
		InviteTimeout:     3 * time.Second,
	}
	gin.SetMode(gin.TestMode)
	r := gin.New()
	f := NewForwarder(cfg)
	r.GET("/http_rtp/*path", f.HandleStream)
	r.GET("/gb28181/*path", f.HandleStream)
	r.GET("/status", f.HandleStatus)
	srv := httptest.NewServer(r)

	return srv.URL, canceled, func() { srv.Close(); sig.Close() }
}

func TestStreamOneSession(t *testing.T) {
	frames := [][]byte{
		append([]byte{0x00, 0x00, 0x01, 0xBA}, bytes.Repeat([]byte("a"), 1000)...),
		append([]byte{0x00, 0x00, 0x01, 0xBA}, bytes.Repeat([]byte("b"), 2000)...),
		append([]byte{0x00, 0x00, 0x01, 0xBA}, bytes.Repeat([]byte("c"), 3000)...),
	}
	base, canceled, cleanup := newTestSetup(t, frames)
	defer cleanup()

	resp, err := http.Get(base + "/http_rtp/34020000001320000001/34020000001320000002.ps")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("状态码 = %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "video/mpegps" {
		t.Fatalf("Content-Type = %s", ct)
	}

	got, err := io.ReadAll(resp.Body) // IdleTimeout 到了服务端会主动结束
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Join(frames, nil)
	if !bytes.Equal(got, want) {
		t.Fatalf("收到 %d 字节，期望 %d 字节", len(got), len(want))
	}

	select {
	case cam := <-canceled:
		if cam != "gb28181://34020000001320000001/34020000001320000002" {
			t.Fatalf("取消点播的 cam_url 不对: %s", cam)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("会话结束后没有调用取消点播接口")
	}
}

// TestConcurrentSessions 并发 30 路，验证端口分配、收发流互不干扰
func TestConcurrentSessions(t *testing.T) {
	frames := [][]byte{
		append([]byte{0x00, 0x00, 0x01, 0xBA}, bytes.Repeat([]byte("x"), 4000)...),
		append([]byte{0x00, 0x00, 0x01, 0xBA}, bytes.Repeat([]byte("y"), 4000)...),
	}
	base, _, cleanup := newTestSetup(t, frames)
	defer cleanup()

	want := bytes.Join(frames, nil)
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			url := fmt.Sprintf("%s/gb28181/3402000000132000%04d/34020000001320000002/", base, i)
			resp, err := http.Get(url)
			if err != nil {
				t.Errorf("第 %d 路请求失败: %v", i, err)
				return
			}
			defer resp.Body.Close()
			got, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Errorf("第 %d 路读取失败: %v", i, err)
				return
			}
			if !bytes.Equal(got, want) {
				t.Errorf("第 %d 路数据不一致: 收到 %d 字节，期望 %d 字节", i, len(got), len(want))
			}
		}(i)
	}
	wg.Wait()
}

func TestBadPath(t *testing.T) {
	base, _, cleanup := newTestSetup(t, nil)
	defer cleanup()

	resp, err := http.Get(base + "/http_rtp/abc/def")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Fatalf("状态码 = %d, 期望 404", resp.StatusCode)
	}
}
