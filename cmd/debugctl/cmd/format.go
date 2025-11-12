package cmd

import (
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
)

func humanizeUptime(seconds uint64) string {
	if seconds == 0 {
		return "-"
	}
	d := time.Duration(seconds) * time.Second
	switch {
	case d.Hours() >= 24:
		days := int(d.Hours()) / 24
		hours := int(d.Hours()) % 24
		return fmt.Sprintf("%dd%dh", days, hours)
	case d.Hours() >= 1:
		return fmt.Sprintf("%.1fh", d.Hours())
	case d.Minutes() >= 1:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	default:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	}
}

func timeAgo(ts *timestamppb.Timestamp) string {
	if ts == nil {
		return "-"
	}
	t := ts.AsTime()
	if t.IsZero() {
		return "-"
	}
	diff := time.Since(t)
	switch {
	case diff.Hours() >= 24:
		return fmt.Sprintf("%dd", int(diff.Hours()/24))
	case diff.Hours() >= 1:
		return fmt.Sprintf("%dh", int(diff.Hours()))
	case diff.Minutes() >= 1:
		return fmt.Sprintf("%dm", int(diff.Minutes()))
	default:
		return fmt.Sprintf("%ds", int(diff.Seconds()))
	}
}

func timeAgoDetailed(ts *timestamppb.Timestamp) string {
	if ts == nil {
		return "-"
	}
	t := ts.AsTime().UTC()
	return fmt.Sprintf("%s (%s ago)", t.Format(time.RFC3339), timeAgo(ts))
}

func formatTimestampShort(ts *timestamppb.Timestamp) string {
	if ts == nil {
		return "-"
	}
	return ts.AsTime().UTC().Format(time.RFC3339)
}
