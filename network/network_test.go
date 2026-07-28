package network

import (
	"encoding/binary"
	"errors"
	"net"
	"testing"
	"time"

	api "github.com/dioptra-io/retina-commons/api/v2"
)

// Test nominal : vérifie que l'envoi et la réception fonctionnent
func TestSendAndReceive_Success(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	msg := &api.StreamMessage{
		Payload: &api.StreamMessage_AuthRequest{
			AuthRequest: &api.AuthRequest{
				AgentId: "test-agent",
				Secret:  "super-secret",
			},
		},
	}

	go func() {
		err := SendStreamMessage(client, 2*time.Second, msg)
		if err != nil {
			t.Errorf("SendStreamMessage failed: %v", err)
		}
	}()

	received, err := ReceiveStreamMessage(server, 2*time.Second)
	if err != nil {
		t.Fatalf("ReceiveStreamMessage failed: %v", err)
	}

	req, ok := received.GetPayload().(*api.StreamMessage_AuthRequest)
	if !ok || req.AuthRequest.AgentId != "test-agent" {
		t.Fatalf("Received incorrect payload")
	}
}

// Test d'erreur 1 : En-tête déclarant une taille supérieure à maxFrameSize[cite: 1]
func TestReceive_OversizedFrame(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	go func() {
		// On forge un faux en-tête malveillant (maxFrameSize + 1)
		header := make([]byte, 4)
		binary.BigEndian.PutUint32(header, uint32(maxFrameSize+1))
		_, _ = client.Write(header)
	}()

	_, err := ReceiveStreamMessage(server, 2*time.Second)

	if err == nil {
		t.Fatalf("Expected an error for oversized frame, got nil")
	}

	// On vérifie que c'est bien notre sentinelle ErrProtocolViolation qui est renvoyée[cite: 1]
	if !errors.Is(err, ErrProtocolViolation) {
		t.Fatalf("Expected ErrProtocolViolation, got: %v", err)
	}

	t.Logf("Succès ! Erreur renvoyée : %v", err)
}

// Test d'erreur 2 : Charge utile tronquée (le flux se coupe en plein milieu)[cite: 1]
func TestReceive_TruncatedPayload(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	go func() {
		// On promet 10 octets...
		header := make([]byte, 4)
		binary.BigEndian.PutUint32(header, 10)
		_, _ = client.Write(header)

		// ...mais on n'en envoie que 3, puis on ferme la connexion
		_, _ = client.Write([]byte{0x01, 0x02, 0x03})
		client.Close()
	}()

	_, err := ReceiveStreamMessage(server, 2*time.Second)
	if err == nil {
		t.Fatalf("Expected an error for truncated payload, got nil")
	}
	t.Logf("Succès ! Erreur renvoyée : %v", err)
}
