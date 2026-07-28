package network

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	api "github.com/dioptra-io/retina-commons/api/v2"
	"google.golang.org/protobuf/proto"
)

// maxFrameSize bounds the declared payload length to prevent
// unbounded allocation from a corrupted or malicious length prefix.
//
// Justification: a single ForwardingInfoElement or ProbingDirective
// serializes to well under 1KB in practice (a handful of scalar/string
// fields, no repeated/nested collections). 32MB leaves several orders
// of magnitude of headroom for schema growth while still being small
// enough that a bogus declared length is rejected long before it can
// cause meaningful memory pressure. This value should be revisited if
// StreamMessage ever gains a field that legitimately carries bulk data
// (e.g. a batch of FIEs in one frame).
const maxFrameSize = 32 * 1024 * 1024 // 32MB

// ErrProtocolViolation is a sentinel wrapped into errors that indicate
// the stream itself is desynchronized or the peer sent a malformed
// message (as opposed to a transient network error). See "Error
// handling contract" below for how callers must react to it.
var ErrProtocolViolation = errors.New("protocol violation")

// SendStreamMessage prefixes the message with its size and sends it over the socket.
func SendStreamMessage(conn net.Conn, timeout time.Duration, msg *api.StreamMessage) error {
	if timeout > 0 {
		if err := conn.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
			return fmt.Errorf("failed to set write deadline: %w", err)
		}
	}

	payload, err := proto.Marshal(msg)
	if err != nil {
		return fmt.Errorf("failed to marshal protobuf: %w", err)
	}

	length := uint32(len(payload))
	header := make([]byte, 4)
	binary.BigEndian.PutUint32(header, length)

	if _, err := conn.Write(header); err != nil {
		return fmt.Errorf("failed to write header: %w", err)
	}
	if _, err := conn.Write(payload); err != nil {
		return fmt.Errorf("failed to write payload: %w", err)
	}

	return nil
}

// ReceiveStreamMessage reads the header prefix first, then pulls the exact payload bytes.
func ReceiveStreamMessage(conn net.Conn, timeout time.Duration) (*api.StreamMessage, error) {
	if timeout > 0 {
		if err := conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
			return nil, fmt.Errorf("failed to set read deadline: %w", err)
		}
	}

	header := make([]byte, 4)
	if _, err := io.ReadFull(conn, header); err != nil {
		return nil, err // Propagates io.EOF or net timeouts
	}

	length := binary.BigEndian.Uint32(header)
	if length > maxFrameSize {
		return nil, fmt.Errorf("%w: declared frame size %d exceeds max allowed %d", ErrProtocolViolation, length, maxFrameSize)
	}

	payload := make([]byte, length)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return nil, fmt.Errorf("failed to read full payload: %w", err)
	}

	var msg api.StreamMessage
	if err := proto.Unmarshal(payload, &msg); err != nil {
		return nil, fmt.Errorf("%w: failed to unmarshal protobuf: %v", ErrProtocolViolation, err)
	}

	return &msg, nil
}
