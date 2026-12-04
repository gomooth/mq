// Package logutil 提供驱动的 slog 日志适配（驱动仓共享内核）。

package logutil

import (
	"context"
	"log/slog"
)

// Logger MQ 模块内部使用的日志接口
type Logger interface {
	Debug(msg string, args ...any)
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
	Error(msg string, args ...any)
	// ErrorContext 带链路 ctx 的错误日志（ctx 携带 span 时行尾自动注入
	// trace_id——引擎重启事件等异步形态的链路入口）。
	ErrorContext(ctx context.Context, msg string, args ...any)
}

// slogLogger 适配 slog.Logger 到 Logger 接口
type slogLogger struct {
	l *slog.Logger
}

// NewSlogLogger 创建 Logger 实例。
// 如果 l 为 nil，则使用 slog.Default()。
func NewSlogLogger(l *slog.Logger) Logger {
	if l == nil {
		l = slog.Default()
	}
	return &slogLogger{l: l}
}

func (s *slogLogger) Debug(msg string, args ...any) { s.l.Debug(msg, args...) }
func (s *slogLogger) Info(msg string, args ...any)  { s.l.Info(msg, args...) }
func (s *slogLogger) Warn(msg string, args ...any)  { s.l.Warn(msg, args...) }
func (s *slogLogger) Error(msg string, args ...any) { s.l.Error(msg, args...) }

func (s *slogLogger) ErrorContext(ctx context.Context, msg string, args ...any) {
	s.l.ErrorContext(ctx, msg, args...)
}
