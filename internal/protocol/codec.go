package protocol

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

const (
	maxHeaderSize  = 64 * 1024
	maxPayloadSize = 50 * 1024 * 1024
)

// Encode writes a length-prefixed JSON header followed by its raw payload.
func Encode(w io.Writer, msg Message, payload []byte) error {
	msg.PayloadSize = len(payload)
	header, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal message header: %w", err)
	}
	if len(header) > maxHeaderSize {
		return fmt.Errorf("message header too large: %d bytes", len(header))
	}
	if len(payload) > maxPayloadSize {
		return fmt.Errorf("message payload too large: %d bytes", len(payload))
	}

	var length [4]byte
	binary.BigEndian.PutUint32(length[:], uint32(len(header)))
	if err := writeAll(w, length[:]); err != nil {
		return fmt.Errorf("write message header length: %w", err)
	}
	if err := writeAll(w, header); err != nil {
		return fmt.Errorf("write message header: %w", err)
	}
	if err := writeAll(w, payload); err != nil {
		return fmt.Errorf("write message payload: %w", err)
	}
	return nil
}

// Decode reads a length-prefixed JSON header and its raw payload.
func Decode(r io.Reader) (Message, []byte, error) {
	var length [4]byte
	if _, err := io.ReadFull(r, length[:]); err != nil {
		return Message{}, nil, err
	}
	headerSize := binary.BigEndian.Uint32(length[:])
	if headerSize == 0 || headerSize > maxHeaderSize {
		return Message{}, nil, fmt.Errorf("invalid message header length: %d", headerSize)
	}

	header := make([]byte, int(headerSize))
	if _, err := io.ReadFull(r, header); err != nil {
		return Message{}, nil, fmt.Errorf("read message header: %w", err)
	}
	var msg Message
	if err := json.Unmarshal(header, &msg); err != nil {
		return Message{}, nil, fmt.Errorf("decode message header: %w", err)
	}
	if msg.PayloadSize < 0 || msg.PayloadSize > maxPayloadSize {
		return Message{}, nil, errors.New("invalid message payload size")
	}

	payload := make([]byte, msg.PayloadSize)
	if _, err := io.ReadFull(r, payload); err != nil {
		return Message{}, nil, fmt.Errorf("read message payload: %w", err)
	}
	return msg, payload, nil
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
