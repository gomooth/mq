package mq

import (
	"net/http"
	"testing"

	xc "github.com/gomooth/xerror/xcode"
)

// TestMQEcodeCodes 锁定消息队列错误码三元组（码值/HTTP 状态/文案）
func TestMQEcodeCodes(t *testing.T) {
	if got := ErrMQPublish.Code(); got != 10301 {
		t.Errorf("ErrMQPublish.Code() = %d, want 10301", got)
	}
	if got := ErrMQPublish.HttpStatus(); got != http.StatusInternalServerError {
		t.Errorf("ErrMQPublish.HttpStatus() = %d, want %d", got, http.StatusInternalServerError)
	}
	if got := ErrMQPublish.String(); got != "消息队列发布失败" {
		t.Errorf("ErrMQPublish.String() = %q, want %q", got, "消息队列发布失败")
	}

	if got := ErrMQConsume.Code(); got != 10302 {
		t.Errorf("ErrMQConsume.Code() = %d, want 10302", got)
	}
	if got := ErrMQConsume.HttpStatus(); got != http.StatusInternalServerError {
		t.Errorf("ErrMQConsume.HttpStatus() = %d, want %d", got, http.StatusInternalServerError)
	}
	if got := ErrMQConsume.String(); got != "消息队列消费失败" {
		t.Errorf("ErrMQConsume.String() = %q, want %q", got, "消息队列消费失败")
	}
}

// TestMQEcodeRegistered 断言两码已登记全局注册表（对已注册码再 Register 应 panic）
func TestMQEcodeRegistered(t *testing.T) {
	for _, c := range []xc.XCode{ErrMQPublish, ErrMQConsume} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("code %d not registered: Register did not panic on duplicate", c.Code())
				}
			}()
			xc.Register(c)
		}()
	}
}
