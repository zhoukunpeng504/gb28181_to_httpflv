package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"time"
)

const (
	rtpHeaderLen = 12               // 只处理最常见的 12 字节 RTP 头
	maxRTPLen    = 1024 * 1024      // 单个 RTP 包最大长度，超过认为数据错乱
	maxFrameSize = 8 * 1024 * 1024  // 单个 PS 帧最大长度，超过丢弃重来
	readBufSize  = 256 * 1024       // 每连接读缓冲
	recvIdleTime = 12 * time.Second // 12 秒收不到数据就断开（与 python 版一致）
)

// psStartCodes 是 PS 帧的起始码，用于兼容部分设备（如海康）marker 位打错的情况。
var psStartCodes = [][]byte{
	{0x00, 0x00, 0x01, 0xBA}, // Pack header
	{0x00, 0x00, 0x01, 0xC0}, // Audio stream
}

// frameSink 接收拼好的 PS 帧，由 stream 实现（扇出给这路流的所有客户端）。
type frameSink interface {
	Emit(frame []byte)
}

// recvRTPStream 在 ln 上接受设备的 TCP 连接（RTP over TCP，2 字节长度前缀），
// 解析出一个个完整的 PS 帧后交给 sink。ctx 结束或 ln 关闭时返回。
func recvRTPStream(ctx context.Context, ln net.Listener, sink frameSink, lg *sessionLogger) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return // 会话结束时 listener 被关闭，正常退出
		}
		lg.Printf("设备已连接: %s", conn.RemoteAddr())
		// 一路会话理论上只有一个设备连接，但设备可能重连，因此每个连接独立处理。
		go func() {
			defer conn.Close()
			// ctx 结束时立刻打断阻塞中的 Read
			done := make(chan struct{})
			defer close(done)
			go func() {
				select {
				case <-ctx.Done():
					conn.Close()
				case <-done:
				}
			}()
			readRTPConn(ctx, conn, sink, lg)
			lg.Printf("设备连接断开: %s", conn.RemoteAddr())
		}()
	}
}

func readRTPConn(ctx context.Context, conn net.Conn, sink frameSink, lg *sessionLogger) {
	if tc, ok := conn.(*net.TCPConn); ok {
		tc.SetReadBuffer(4 * 1024 * 1024)
	}
	r := bufio.NewReaderSize(conn, readBufSize)

	var (
		frame   bytes.Buffer // 当前正在拼接的 PS 帧
		lenBuf  [2]byte
		lastSeq uint16
		hasSeq  bool
	)

	for {
		if ctx.Err() != nil {
			return
		}
		conn.SetReadDeadline(time.Now().Add(recvIdleTime))

		if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
			if err != io.EOF {
				lg.Printf("读取 RTP 长度失败: %v", err)
			}
			return
		}
		n := int(binary.BigEndian.Uint16(lenBuf[:]))
		if n < rtpHeaderLen || n > maxRTPLen {
			lg.Printf("RTP 包长度异常(%d)，断开连接", n)
			return
		}

		pkt := make([]byte, n)
		if _, err := io.ReadFull(r, pkt); err != nil {
			lg.Printf("读取 RTP 包失败: %v", err)
			return
		}

		marker := pkt[1]&0x80 != 0 // RTP marker 位：一帧结束
		seq := binary.BigEndian.Uint16(pkt[2:4])
		payload := pkt[rtpHeaderLen:]

		if hasSeq && seq != lastSeq+1 {
			lg.Printf("RTP 序号跳变: %d -> %d", lastSeq, seq)
		}
		lastSeq, hasSeq = seq, true

		// 过滤设备混在流里的 RTCP/心跳小包
		if n <= 100 && bytes.Contains(payload, []byte("localhost")) {
			continue
		}
		if len(payload) == 0 {
			continue
		}

		// 兼容 marker 位不可靠的设备：遇到新的 PS 起始码就认为上一帧结束
		if frame.Len() > 0 && hasPSStartCode(payload) {
			emitFrame(&frame, sink)
		}
		frame.Write(payload)
		if marker {
			emitFrame(&frame, sink)
		}
		if frame.Len() > maxFrameSize {
			lg.Printf("PS 帧超过 %d 字节，丢弃", maxFrameSize)
			frame.Reset()
		}
	}
}

func hasPSStartCode(payload []byte) bool {
	if len(payload) < 4 {
		return false
	}
	for _, code := range psStartCodes {
		if bytes.Equal(payload[:4], code) {
			return true
		}
	}
	return false
}

// emitFrame 把拼好的 PS 帧交给 sink 扇出。帧数据拷贝一份后只读共享给所有客户端，
// 具体某个客户端队列满时的丢帧策略由 sink 决定（见 stream.Emit）。
func emitFrame(frame *bytes.Buffer, sink frameSink) {
	if frame.Len() == 0 {
		return
	}
	data := make([]byte, frame.Len())
	copy(data, frame.Bytes())
	frame.Reset()
	sink.Emit(data)
}
