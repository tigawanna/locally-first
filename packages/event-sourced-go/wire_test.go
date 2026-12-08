package eventsourced

import (
	"encoding/json"
	"testing"
)

func TestOutboundEventJSON(t *testing.T) {
	event := OutboundEvent{
		EventID:       "e1",
		CollectionID:  "todos",
		Type:          MutationUpdate,
		Key:           "t1",
		Payload:       Payload{"title": "x"},
		TxID:          "tx1",
		ClientID:      "c1",
		SchemaVersion: 1,
		Timestamp:     100,
	}

	encoded, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"eventId":"e1","collectionId":"todos","type":"update","key":"t1",` +
		`"payload":{"title":"x"},"txId":"tx1","clientId":"c1","schemaVersion":1,` +
		`"baseVersion":null,"timestamp":100}`
	if string(encoded) != want {
		t.Fatalf("wire JSON drifted\n got: %s\nwant: %s", encoded, want)
	}
}

func TestOutboundEventOptionalFields(t *testing.T) {
	previous := Payload{"title": "before"}
	compactedAt := int64(7)
	event := OutboundEvent{
		EventID:       "e2",
		CollectionID:  "todos",
		Type:          MutationInsert,
		Key:           int64(42),
		Payload:       Payload{"id": int64(42)},
		Previous:      &previous,
		TxID:          "tx2",
		ClientID:      "c1",
		SchemaVersion: 2,
		BaseVersion:   stringPointer("head"),
		Timestamp:     200,
		Compaction:    true,
		CompactedAt:   &compactedAt,
	}

	encoded, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"eventId", "collectionId", "type", "key", "payload", "previous",
		"txId", "clientId", "schemaVersion", "baseVersion", "timestamp", "compaction", "compactedAt"} {
		if _, ok := decoded[field]; !ok {
			t.Errorf("missing wire field %q in %s", field, encoded)
		}
	}
	if key, ok := decoded["key"].(float64); !ok || key != 42 {
		t.Errorf("numeric key should be a JSON number, got %v", decoded["key"])
	}
}

func TestPullResponseDecodesOptionalFields(t *testing.T) {
	body := `{"events":[{"globalSeq":3,"eventId":"e3","collectionId":"todos",` +
		`"type":"delete","key":"t1","payload":{"id":"t1"},"timestamp":10,"cursor":"3"}],` +
		`"cursor":"3","hasMore":false,"backendId":"prod"}`
	var response PullResponse
	if err := json.Unmarshal([]byte(body), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Events) != 1 || response.Events[0].GlobalSeq != 3 {
		t.Fatalf("unexpected events: %+v", response.Events)
	}
	if response.BackendID == nil || *response.BackendID != "prod" {
		t.Errorf("backendId was not decoded: %v", response.BackendID)
	}
	if response.Events[0].SchemaVersion != nil {
		t.Errorf("absent schemaVersion should decode as nil")
	}
}
