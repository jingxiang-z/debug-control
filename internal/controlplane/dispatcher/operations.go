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
	OperationID string
	Stream      string
	Data        []byte
	Seq         uint64
}

type ExecResult struct {
	OperationID     string
	ExitCode        int32
	Note            string
	ResolvedPath    string
	BytesStdout     uint64
	BytesStderr     uint64
	Sha256StdoutHex string
	Sha256StderrHex string
	TruncatedStdout bool
	TruncatedStderr bool
	StartUnixMs     int64
	EndUnixMs       int64
}

type LogChunk struct {
	OperationID string
	Data        []byte
	Seq         uint64
}

type LogResult struct {
	OperationID string
	BytesSent   uint64
	Truncated   bool
	EndedReason string
	StartUnixMs int64
	EndUnixMs   int64
}
