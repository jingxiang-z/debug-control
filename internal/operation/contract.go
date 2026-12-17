// Package operation defines the shared v1 command and log contracts.
package operation

import (
	"errors"
	"strings"
	"unicode"
)

const (
	DefaultSeconds       = 60
	MaxSeconds           = 3600
	MaxBytes             = 4 << 20
	MaxTailLines         = 10_000
	MaxLogBytesPerSecond = 1 << 20
)

// DurationSeconds applies the default before enforcing the upper bound.
func DurationSeconds(seconds uint32) uint32 {
	if seconds == 0 {
		return DefaultSeconds
	}
	return min(seconds, MaxSeconds)
}

func OutputBytes(n uint64) uint64 {
	if n == 0 {
		return MaxBytes
	}
	return min(n, MaxBytes)
}

// ValidID checks a nonempty operation ID that can be used in a cancellation path.
func ValidID(id string) bool {
	return len(id) <= 255 && strings.TrimSpace(id) != "" && id != "." && id != ".." &&
		!strings.ContainsAny(id, "/\\") && strings.IndexFunc(id, unicode.IsControl) < 0
}

func ValidCommand(command string) bool { return strings.TrimSpace(command) != "" }

// LogSource validates the selection and returns its audit representation.
// Presence is separate from the timestamp because Unix epoch is a valid input.
func LogSource(file, unit string, hasSince bool) (string, error) {
	if (file == "") == (unit == "") {
		return "", errors.New("specify exactly one file or journal unit")
	}
	if file == "" {
		return "journal:" + unit, nil
	}
	if hasSince {
		return "", errors.New("since requires a journal unit")
	}
	return "file:" + file, nil
}

// Successful delivery of a completion is independent of command exit status.
const (
	Exited        = "exited"
	EOF           = "eof"
	Timeout       = "timeout"
	Canceled      = "canceled"
	LimitExceeded = "limit_exceeded"
)

// Failures are recorded in audits and sent as SSE errors.
const (
	Error         = "error"
	Denied        = "denied"
	FailedToStart = "failed_to_start"
	Interrupted   = "interrupted"
)

func ValidExecCompletion(reason string) bool {
	return reason == Exited || commonCompletion(reason)
}

func ValidLogCompletion(reason string) bool {
	return reason == EOF || commonCompletion(reason)
}

func commonCompletion(reason string) bool {
	return reason == Timeout || reason == Canceled || reason == LimitExceeded
}
