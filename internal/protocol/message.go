package protocol

// MessageType defines control and data packet types exchanged over TCP.
type MessageType string

const (
	MsgRegister     MessageType = "REGISTER"
	MsgAck          MessageType = "ACK"
	MsgRequestTask  MessageType = "REQUEST_TASK"
	MsgTaskPayload  MessageType = "TASK_PAYLOAD"
	MsgNoTask       MessageType = "NO_TASK"
	MsgHeartbeat    MessageType = "HEARTBEAT"
	MsgSubmitResult MessageType = "SUBMIT_RESULT"
)

// Message represents the JSON header preceding raw image payload bytes.
type Message struct {
	Type        MessageType `json:"type"`
	WorkerID    string      `json:"worker_id,omitempty"`
	TaskID      string      `json:"task_id,omitempty"`
	Filename    string      `json:"filename,omitempty"`
	Ops         []string    `json:"ops,omitempty"`
	PayloadSize int         `json:"payload_size"`
	DurationMs  int64       `json:"duration_ms,omitempty"`
	Error       string      `json:"error,omitempty"`
}
