package cli

import "time"

const (
	defaultExecTimeoutDur   = 30 * time.Second
	defaultExecMaxBytes     = 4 * 1024 * 1024 // 4 MiB
	defaultLogsDurationDur  = 30 * time.Second
	defaultLogsMaxBytesSize = 4 * 1024 * 1024
)
