package logs

import (
	"context"
	"log/slog"

	"github.com/jingxiang-z/debug-control/internal/agent/policy"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

// JournalTailer streams logs from journald.
type JournalTailer struct {
	logger      *slog.Logger
	policyCache *policy.Cache
}

// NewJournalTailer creates a new journal tailer.
func NewJournalTailer(policyCache *policy.Cache, logger *slog.Logger) *JournalTailer {
	return &JournalTailer{
		logger:      logger,
		policyCache: policyCache,
	}
}

// TailJournal streams logs from journald.
func (j *JournalTailer) TailJournal(
	ctx context.Context,
	req *agentv1.LogReq,
	chunkSender func(*commonv1.LogChunk),
) (*LogResult, error) {
	// TODO: Validate unit against policy allow_journal_units
	// TODO: Use journalctl or go-systemd library
	// TODO: Implement tail, since, follow filters
	// TODO: Apply size and rate limits
	// TODO: Stream chunks
	return nil, nil
}

