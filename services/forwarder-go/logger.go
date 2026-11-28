package main

import (
	"log"
	"sync/atomic"
)

// sessionLogger 给每条日志加上会话前缀，方便在高并发下追踪单路流。
type sessionLogger struct {
	tag   string
	drops atomic.Int64
}

func newSessionLogger(tag string) *sessionLogger {
	return &sessionLogger{tag: tag}
}

func (l *sessionLogger) Printf(format string, args ...any) {
	log.Printf("["+l.tag+"] "+format, args...)
}

// CountDrop 记录一次丢帧，每 100 帧打一条日志，避免日志刷屏拖慢转发。
func (l *sessionLogger) CountDrop() {
	if n := l.drops.Add(1); n%100 == 1 {
		l.Printf("客户端接收过慢，已丢弃 %d 帧", n)
	}
}

func (l *sessionLogger) Drops() int64 { return l.drops.Load() }
