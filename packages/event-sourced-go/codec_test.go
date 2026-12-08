package eventsourced

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestNormalizePayloadNumbers(t *testing.T) {
	input := `{"big":9007199254740993,"small":7,"fraction":1.5,"nested":[true,null,"s"],"flag":true}`
	payload, err := NormalizePayload(json.RawMessage(input))
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := payload["big"].(int64); !ok || got != 9007199254740993 {
		t.Errorf("big integer lost precision: %T(%v)", payload["big"], payload["big"])
	}
	if got, ok := payload["small"].(int64); !ok || got != 7 {
		t.Errorf("small integer: %T(%v)", payload["small"], payload["small"])
	}
	if got, ok := payload["fraction"].(float64); !ok || got != 1.5 {
		t.Errorf("fraction: %T(%v)", payload["fraction"], payload["fraction"])
	}
	if _, ok := payload["nested"].([]any); !ok {
		t.Errorf("nested array: %T", payload["nested"])
	}
}

func TestNormalizePayloadStructUsesJSONTags(t *testing.T) {
	type todo struct {
		ID    string `json:"id"`
		Done  bool   `json:"done"`
		Count int    `json:"count"`
		Skip  string `json:"-"`
	}
	payload, err := NormalizePayload(todo{ID: "t1", Done: true, Count: 3, Skip: "hidden"})
	if err != nil {
		t.Fatal(err)
	}
	if payload["id"] != "t1" || payload["done"] != true || payload["count"] != int64(3) {
		t.Fatalf("unexpected payload: %#v", payload)
	}
	if _, ok := payload["Skip"]; ok {
		t.Errorf("json:\"-\" field leaked into the payload")
	}
}

func TestNormalizeKey(t *testing.T) {
	tests := []struct {
		name    string
		input   any
		want    any
		wantErr bool
	}{
		{name: "text", input: "t1", want: "t1"},
		{name: "json number", input: json.Number("42"), want: int64(42)},
		{name: "integer", input: 42, want: int64(42)},
		{name: "integral float", input: float64(42), want: int64(42)},
		{name: "fractional float", input: 1.5, wantErr: true},
		{name: "empty text", input: "", wantErr: true},
		{name: "nil", input: nil, wantErr: true},
		{name: "boolean", input: true, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := NormalizeKey(test.input)
			if test.wantErr {
				if err == nil {
					t.Fatalf("expected an error, got %v", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Errorf("got %T(%v), want %T(%v)", got, got, test.want, test.want)
			}
		})
	}
}

func TestSQLAndScanValueRoundTrip(t *testing.T) {
	if got := SQLValue(true, "BOOLEAN"); got != int64(1) {
		t.Errorf("bool should bind as integer 1, got %v", got)
	}
	if got := ScanValue(int64(1), "BOOLEAN"); got != true {
		t.Errorf("BOOLEAN column should scan as true, got %v", got)
	}
	if got := ScanValue(int64(1), "INTEGER"); got != int64(1) {
		t.Errorf("INTEGER column should stay numeric, got %v", got)
	}
	if got := SQLValue(time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC), "DATETIME"); got != "2026-12-04T00:00:00Z" {
		t.Errorf("time should bind as RFC 3339 text, got %v", got)
	}
	if got := ScanValue(time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC), "DATETIME"); got != "2026-12-04T00:00:00Z" {
		t.Errorf("driver time should normalise to RFC 3339 text, got %v", got)
	}
	blob := []byte{1, 2, 3}
	encoded := ScanValue(blob, "BLOB")
	if encoded != "AQID" {
		t.Errorf("blob should become base64, got %v", encoded)
	}
	if got := SQLValue(encoded, "BLOB"); string(got.([]byte)) != string(blob) {
		t.Errorf("base64 should decode back to the blob, got %v", got)
	}
}

func TestPayloadJSONIsSorted(t *testing.T) {
	payload := Payload{"z": 1, "a": 2}
	text, err := payload.JSON()
	if err != nil {
		t.Fatal(err)
	}
	if text != `{"a":2,"z":1}` {
		t.Errorf("payload JSON is not canonical: %s", text)
	}
	if !PayloadsEqual(payload, Payload{"a": 2, "z": 1}) {
		t.Error("equal payloads should compare equal")
	}
	if PayloadsEqual(payload, Payload{"a": 2, "z": 3}) {
		t.Error("different payloads should compare different")
	}
}

func TestParsePayloadRejectsNonObjects(t *testing.T) {
	if _, err := ParsePayload(`[1,2]`); err == nil {
		t.Error("an array is not a row payload")
	}
	if _, err := ParsePayload(`null`); err == nil {
		t.Error("null is not a row payload")
	}
	if payload, err := ParsePayload(`{"title":"x"}`); err != nil || payload["title"] != "x" {
		t.Fatalf("unexpected result: %v, %v", payload, err)
	}
}

func TestNormalizePayloadRejectsScalar(t *testing.T) {
	_, err := NormalizePayload(42)
	if err == nil || !strings.Contains(err.Error(), "row") {
		t.Errorf("expected a decode error, got %v", err)
	}
}
