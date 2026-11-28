package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// errNoPort 表示端口池已经用完，与点播失败区分开，便于返回不同的状态码。
var errNoPort = errors.New("找不到空闲的收流端口")

// stream 是一路上游取流：一次 invite + 一对收流端口 + 设备推过来的 RTP 连接。
// 同一个 cam_url 的多个 HTTP 客户端共享同一个 stream（多路复用），
// 收到的每个 PS 帧扇出给所有订阅者；最后一个订阅者断开时才取消点播、释放端口。
type stream struct {
	key string // 复用键，多路复用开启时就是 camURL
	cam string // gb28181://设备ID/通道ID
	f   *Forwarder
	lg  *sessionLogger

	ctx    context.Context
	cancel context.CancelFunc
	ready  chan struct{} // 上游准备完毕（成功或失败）后关闭
	done   chan struct{} // 整路流彻底结束后关闭

	startErr error // 仅在 ready 关闭后可读
	port     int   // 仅在 ready 关闭后可读

	mu     sync.Mutex // 保护 subs / closed；锁序固定为 Forwarder.mu -> stream.mu
	subs   map[*subscriber]struct{}
	closed bool

	frames   atomic.Int64
	lastData atomic.Int64 // 最后一次收到帧的时间（UnixNano）
	start    time.Time
}

// subscriber 是订阅了某路流的一个 HTTP 客户端。
type subscriber struct {
	ch      chan []byte
	lg      *sessionLogger
	waitKey bool      // 中途加入，等到关键帧再开始发送，避免开头花屏
	keyDdl  time.Time // 等不到关键帧时的兜底时间
}

// acquire 为一个客户端找到（或创建）对应的上游流并完成订阅。
// 返回后 sub 已经在收帧，调用方必须在结束时调用 release。
func (f *Forwarder) acquire(ctx context.Context, camURL string, lg *sessionLogger) (*stream, *subscriber, error) {
	sub := &subscriber{ch: make(chan []byte, frameChanSize), lg: lg}
	key := f.streamKey(camURL)

	f.mu.Lock()
	st, fresh := f.streams[key], false
	if st != nil {
		st.mu.Lock()
		if st.closed { // 正在拆除的流不能再复用
			st.mu.Unlock()
			st = nil
		}
	}
	if st == nil {
		st = f.newStream(key, camURL)
		f.streams[key] = st
		fresh = true
		st.mu.Lock()
	}
	// 中途加入已经在出帧的流，等一个关键帧再开始发
	if !fresh && f.cfg.KeyFrameWait > 0 && st.frames.Load() > 0 {
		sub.waitKey = true
		sub.keyDdl = time.Now().Add(f.cfg.KeyFrameWait)
	}
	st.subs[sub] = struct{}{}
	n := len(st.subs)
	st.mu.Unlock()
	f.mu.Unlock()

	if fresh {
		f.streamTotal.Add(1)
		go st.run()
	} else {
		lg.Printf("复用已有上游 %s，当前 %d 个客户端", st.lg.tag, n)
	}

	select {
	case <-st.ready:
	case <-ctx.Done():
		f.release(st, sub)
		return nil, nil, ctx.Err()
	}
	if st.startErr != nil {
		f.release(st, sub)
		return nil, nil, st.startErr
	}
	return st, sub, nil
}

// release 退订。最后一个订阅者离开时顺带把整路上游关掉。
func (f *Forwarder) release(st *stream, sub *subscriber) {
	f.mu.Lock()
	st.mu.Lock()
	delete(st.subs, sub)
	left := len(st.subs)
	last := left == 0 && !st.closed
	if last {
		st.closed = true
		if f.streams[st.key] == st {
			delete(f.streams, st.key)
		}
	}
	st.mu.Unlock()
	f.mu.Unlock()

	if last {
		st.lg.Printf("最后一个客户端已断开，关闭上游")
		st.cancel()
	}
}

// subCount 返回当前订阅这路流的客户端数量。
func (st *stream) subCount() int {
	st.mu.Lock()
	defer st.mu.Unlock()
	return len(st.subs)
}

// streamKey 决定哪些请求共享同一路上游。关闭多路复用时每个请求都拿到独立的键，
// 行为与旧版（一个客户端一路取流）完全一致。
func (f *Forwarder) streamKey(camURL string) string {
	if f.cfg.Multiplex {
		return camURL
	}
	return fmt.Sprintf("%s#%d", camURL, f.streamSeq.Add(1))
}

func (f *Forwarder) newStream(key, camURL string) *stream {
	// 上游的生命周期由订阅者数量决定，不能挂在某个客户端的请求 ctx 上
	ctx, cancel := context.WithCancel(context.Background())
	st := &stream{
		key:    key,
		cam:    camURL,
		f:      f,
		lg:     newSessionLogger(fmt.Sprintf("上游%d %s", f.streamSeq.Add(1), camURL)),
		ctx:    ctx,
		cancel: cancel,
		ready:  make(chan struct{}),
		done:   make(chan struct{}),
		subs:   make(map[*subscriber]struct{}),
		start:  time.Now(),
	}
	st.lastData.Store(st.start.UnixNano())
	return st
}

// run 跑完一路上游的完整生命周期：占端口 -> 点播 -> 收流扇出 -> 收尾。
func (st *stream) run() {
	defer close(st.done)
	defer st.shutdown() // 上游先挂掉时，把还挂着的客户端一起踢掉

	rtpLn, rtcpLn, port, err := st.f.allocPortPair()
	if err != nil {
		st.fail(errNoPort)
		return
	}
	defer rtpLn.Close()
	defer rtcpLn.Close()
	st.port = port
	st.lg.Printf("收流端口 %d, 模式 %s", port, st.f.cfg.Mode)

	if err := st.f.invite(st.ctx, st.cam, port, st.lg); err != nil {
		st.fail(fmt.Errorf("点播失败: %w", err))
		return
	}
	defer st.f.cancelInvite(st.cam, port, st.lg)

	go recvRTPStream(st.ctx, rtpLn, st, st.lg)
	close(st.ready)

	st.watch()
	st.lg.Printf("上游结束, 时长 %s, 共 %d 帧", time.Since(st.start).Truncate(time.Millisecond), st.frames.Load())
}

// fail 记录启动失败的原因并唤醒所有等待中的客户端。
func (st *stream) fail(err error) {
	st.startErr = err
	st.lg.Printf("上游启动失败: %v", err)
	close(st.ready)
}

// watch 盯着收流情况：迟迟等不到首帧、或者推流中断超时，就结束这路上游。
func (st *stream) watch() {
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-st.ctx.Done():
			return
		case now := <-tick.C:
			timeout := st.f.cfg.FirstFrameTimeout
			if st.frames.Load() > 0 {
				timeout = st.f.cfg.IdleTimeout
			}
			if now.Sub(time.Unix(0, st.lastData.Load())) > timeout {
				st.lg.Printf("%s 内没有收到流数据，结束上游", timeout)
				return
			}
		}
	}
}

// shutdown 把这路流从复用表里摘掉并停掉收流，之后新的请求会重新点播。
func (st *stream) shutdown() {
	st.f.mu.Lock()
	st.mu.Lock()
	first := !st.closed
	st.closed = true
	if first && st.f.streams[st.key] == st {
		delete(st.f.streams, st.key)
	}
	st.mu.Unlock()
	st.f.mu.Unlock()
	st.cancel()
}

// Emit 实现 frameSink：把一个 PS 帧扇出给所有订阅者。
// frame 只读共享，不做拷贝；某个客户端队列满就只丢它自己的帧，不影响其他人。
func (st *stream) Emit(frame []byte) {
	now := time.Now()
	st.lastData.Store(now.UnixNano())
	st.frames.Add(1)

	st.mu.Lock()
	for sub := range st.subs {
		if sub.waitKey {
			switch {
			case isKeyFrame(frame):
				sub.waitKey = false
			case now.After(sub.keyDdl):
				sub.waitKey = false
				sub.lg.Printf("未等到关键帧，直接开始发送")
			default:
				continue
			}
		}
		select {
		case sub.ch <- frame:
		default:
			sub.lg.CountDrop()
		}
	}
	st.mu.Unlock()
}

// psSystemHeader / psMapHeader: GB28181 的 PS 流里，I 帧所在的包通常带系统头
// (00 00 01 BB) 和节目流映射 (00 00 01 BC)，P 帧包只有包头 (00 00 01 BA)。
// 中途加入的客户端从这样的帧开始收，能避免开头一段花屏。
var (
	psSystemHeader = []byte{0x00, 0x00, 0x01, 0xBB}
	psMapHeader    = []byte{0x00, 0x00, 0x01, 0xBC}
)

func isKeyFrame(frame []byte) bool {
	head := frame
	if len(head) > 1024 {
		head = head[:1024]
	}
	return bytes.Contains(head, psSystemHeader) || bytes.Contains(head, psMapHeader)
}
