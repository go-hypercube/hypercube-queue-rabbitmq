package rabbitmqqueue

import (
	"bytes"
	"testing"

	"github.com/go-hypercube/go-hypercube/queue"
)

func TestPayloadEncodingTransport(t *testing.T) {
	for n := 0; n < 256; n++ {
		msg := &queue.Message{ID: "id", QueueName: "jobs", Payload: []byte{0, 255}, PayloadEncoding: queue.PayloadEncoding(n)}
		body, err := encodeEnvelope(envelopeFromMessage(msg, 0))
		if err != nil {
			t.Fatal(err)
		}
		e, err := decodeEnvelope(body)
		if err != nil {
			t.Fatal(err)
		}
		delivered, err := e.message()
		if err != nil {
			t.Fatal(err)
		}
		if delivered.PayloadEncoding != msg.PayloadEncoding || !bytes.Equal(delivered.Payload, msg.Payload) {
			t.Fatal("transport changed payload")
		}
	}
	if _, err := decodeEnvelope([]byte(`{"version":1}`)); err == nil {
		t.Fatal("legacy version accepted")
	}
}
