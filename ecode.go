package mq

import (
	"net/http"

	xc "github.com/gomooth/xerror/xcode"
)

// 消息队列错误码，号段 103xx（族平台 10 段内）。
var (
	// ErrMQPublish 消息队列发布失败。
	ErrMQPublish = xc.NewWithHTTPStatus(10301, http.StatusInternalServerError, "消息队列发布失败")
	// ErrMQConsume 消息队列消费失败。
	ErrMQConsume = xc.NewWithHTTPStatus(10302, http.StatusInternalServerError, "消息队列消费失败")
)

func init() {
	xc.Register(ErrMQPublish, ErrMQConsume)
}
