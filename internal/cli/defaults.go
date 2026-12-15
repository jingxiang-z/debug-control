package cli

import "time"

const (
	defaultExecTimeoutDur   = 30 * time.Second
	defaultExecMaxBytes     = 4 * 1024 * 1024 // 4 MiB
	defaultLogsDurationDur  = 30 * time.Second
	defaultLogsMaxBytesSize = 4 * 1024 * 1024
	defaultInsecureTLS      = true
)

func defaultExecTimeout() time.Duration {
	return defaultExecTimeoutDur
}

func defaultExecMaxOutput() uint64 {
	return defaultExecMaxBytes
}

func defaultLogsDuration() time.Duration {
	return defaultLogsDurationDur
}

func defaultLogsMaxBytes() uint64 {
	return defaultLogsMaxBytesSize
}

func isInsecureDefault() bool {
	return defaultInsecureTLS
}
