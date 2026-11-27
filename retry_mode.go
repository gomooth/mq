package mq

import "github.com/gomooth/mq/types"

// RetryMode re-export
type RetryMode = types.RetryMode

const (
	RetryModeSync    = types.RetryModeSync
	RetryModeRequeue = types.RetryModeRequeue
)
