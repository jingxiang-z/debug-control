package dispatcher

// Attempt contains the metadata retained for a denied operation.
type Attempt struct {
	MachineID, OperationID, Actor string
	Command, Source               string
	Args                          []string
}

type ExecRequest struct {
	MachineID, OperationID, Command string
	Args                            []string
	TimeoutSec                      uint32
	MaxOutputBytes                  uint64
}

type LogRequest struct {
	MachineID, OperationID, FilePath, JournalUnit string
	TailLines                                     uint32
	SinceUnixMs                                   int64
	Follow                                        bool
	MaxDurationS                                  uint32
	MaxBytes                                      uint64
}

type ExecChunk struct {
	Stream string
	Data   []byte
	Seq    uint64
}

type ExecResult struct {
	OperationID     string
	ExitCode        int32
	Note            string
	BytesStdout     uint64
	BytesStderr     uint64
	TruncatedStdout bool
	TruncatedStderr bool
	StartUnixMs     int64
	EndUnixMs       int64
}

type LogChunk struct {
	Data []byte
	Seq  uint64
}

type LogResult struct {
	OperationID string
	BytesSent   uint64
	Truncated   bool
	EndedReason string
	StartUnixMs int64
	EndUnixMs   int64
}

// Event represents a response emitted by an agent for a specific request.
type Event struct {
	auditID    string
	ExecChunk  *ExecChunk
	ExecResult *ExecResult
	LogChunk   *LogChunk
	LogResult  *LogResult
	Err        error
}

// StreamHandle exposes the request ID and event channel for a dispatched request.
type StreamHandle struct {
	RequestID string
	Events    <-chan Event
	state     *requestState
}

// DispatchMetadata carries pre-authorized identity.
type DispatchMetadata struct {
	Actor string
}
