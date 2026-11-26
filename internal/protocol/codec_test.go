package protocol

import (
	"bytes"
	"testing"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	wantMessage := Message{
		Type:     MsgTaskPayload,
		WorkerID: "worker-1",
		TaskID:   "task-1",
		Filename: "input.png",
		Ops:      []string{"grayscale"},
	}
	wantPayload := []byte{0, 1, 2, 255}

	var packet bytes.Buffer
	if err := Encode(&packet, wantMessage, wantPayload); err != nil {
		t.Fatalf("Encode() error = %v", err)
	}

	gotMessage, gotPayload, err := Decode(&packet)
	if err != nil {
		t.Fatalf("Decode() error = %v", err)
	}
	if gotMessage.Type != wantMessage.Type ||
		gotMessage.WorkerID != wantMessage.WorkerID ||
		gotMessage.TaskID != wantMessage.TaskID ||
		gotMessage.Filename != wantMessage.Filename ||
		gotMessage.PayloadSize != len(wantPayload) ||
		len(gotMessage.Ops) != 1 || gotMessage.Ops[0] != wantMessage.Ops[0] {
		t.Errorf("decoded message = %#v, want fields from %#v", gotMessage, wantMessage)
	}
	if !bytes.Equal(gotPayload, wantPayload) {
		t.Errorf("decoded payload = %v, want %v", gotPayload, wantPayload)
	}
}

func TestDecodeRejectsInvalidHeaderLength(t *testing.T) {
	var packet bytes.Buffer
	packet.Write([]byte{0, 0, 0, 0})

	if _, _, err := Decode(&packet); err == nil {
		t.Fatal("Decode() expected an error for an empty header")
	}
}
