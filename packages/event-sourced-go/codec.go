package eventsourced

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// NormalizePayload converts a struct, map or JSON object into a Payload whose
// numbers are int64 or float64. json.Number is never passed to the SQL driver:
// the baseline spike showed a 17-digit integer losing precision that way.
func NormalizePayload(input any) (Payload, error) {
	var object map[string]any

	switch value := input.(type) {
	case Payload:
		object = map[string]any(value)
	case map[string]any:
		object = value
	case json.RawMessage:
		if err := decodeObject([]byte(value), &object); err != nil {
			return nil, err
		}
	case []byte:
		if err := decodeObject(value, &object); err != nil {
			return nil, err
		}
	case string:
		if err := decodeObject([]byte(value), &object); err != nil {
			return nil, err
		}
	default:
		encoded, err := json.Marshal(value)
		if err != nil {
			return nil, fmt.Errorf("es: encode %T as a row: %w", input, err)
		}
		if err := decodeObject(encoded, &object); err != nil {
			return nil, err
		}
	}

	payload := make(Payload, len(object))
	for column, value := range object {
		payload[column] = normalizeValue(value)
	}
	return payload, nil
}

func decodeObject(data []byte, into *map[string]any) error {
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.UseNumber()
	if err := decoder.Decode(into); err != nil {
		return fmt.Errorf("es: decode row: %w", err)
	}
	if *into == nil {
		return fmt.Errorf("es: row must be a JSON object")
	}
	return nil
}

// ParsePayload decodes JSON text written by the server or stored in the outbox.
func ParsePayload(text string) (Payload, error) {
	var object map[string]any
	if err := decodeObject([]byte(text), &object); err != nil {
		return nil, err
	}
	payload := make(Payload, len(object))
	for column, value := range object {
		payload[column] = normalizeValue(value)
	}
	return payload, nil
}

func normalizeValue(value any) any {
	switch typed := value.(type) {
	case json.Number:
		if !strings.ContainsAny(string(typed), ".eE") {
			if integer, err := strconv.ParseInt(string(typed), 10, 64); err == nil {
				return integer
			}
		}
		if floating, err := strconv.ParseFloat(string(typed), 64); err == nil {
			return floating
		}
		return string(typed)
	case map[string]any:
		nested := make(map[string]any, len(typed))
		for key, item := range typed {
			nested[key] = normalizeValue(item)
		}
		return nested
	case []any:
		nested := make([]any, len(typed))
		for index, item := range typed {
			nested[index] = normalizeValue(item)
		}
		return nested
	default:
		return value
	}
}

// JSON returns the payload as JSON text. encoding/json sorts map keys, which
// makes byte-size calculations for push batches deterministic.
func (p Payload) JSON() (string, error) {
	encoded, err := json.Marshal(map[string]any(p))
	if err != nil {
		return "", fmt.Errorf("es: encode payload: %w", err)
	}
	return string(encoded), nil
}

// PayloadsEqual compares two payloads by their canonical JSON form.
func PayloadsEqual(left, right Payload) bool {
	leftJSON, err := left.JSON()
	if err != nil {
		return false
	}
	rightJSON, err := right.JSON()
	if err != nil {
		return false
	}
	return leftJSON == rightJSON
}

// NormalizeKey accepts strings and integral numbers, and rejects everything
// else. Numeric keys become int64 so they survive JSON round trips exactly.
func NormalizeKey(value any) (Key, error) {
	switch typed := value.(type) {
	case string:
		if typed == "" {
			return nil, fmt.Errorf("es: key must not be empty")
		}
		return typed, nil
	case json.Number:
		text := string(typed)
		if !strings.ContainsAny(text, ".eE") {
			if integer, err := strconv.ParseInt(text, 10, 64); err == nil {
				return integer, nil
			}
		}
		if floating, err := strconv.ParseFloat(text, 64); err == nil {
			return normalizeFloat(floating)
		}
		return nil, fmt.Errorf("es: key %q is not a valid number", text)
	case int:
		return int64(typed), nil
	case int8:
		return int64(typed), nil
	case int16:
		return int64(typed), nil
	case int32:
		return int64(typed), nil
	case int64:
		return typed, nil
	case uint:
		return normalizeUnsigned(uint64(typed))
	case uint8:
		return int64(typed), nil
	case uint16:
		return int64(typed), nil
	case uint32:
		return int64(typed), nil
	case uint64:
		return normalizeUnsigned(typed)
	case float32:
		return normalizeFloat(float64(typed))
	case float64:
		return normalizeFloat(typed)
	case nil:
		return nil, fmt.Errorf("es: key must not be nil")
	default:
		reflected := reflect.ValueOf(value)
		switch reflected.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			return reflected.Int(), nil
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			return normalizeUnsigned(reflected.Uint())
		default:
			return nil, fmt.Errorf("es: unsupported key type %T", value)
		}
	}
}

func normalizeUnsigned(value uint64) (Key, error) {
	if value > math.MaxInt64 {
		return nil, fmt.Errorf("es: key %d is larger than int64", value)
	}
	return int64(value), nil
}

func normalizeFloat(value float64) (Key, error) {
	if value != math.Trunc(value) || value < math.MinInt64 || value > math.MaxInt64 {
		return nil, fmt.Errorf("es: key %v is not an int64", value)
	}
	return int64(value), nil
}

// KeyString is the text form stored in the internal tables and row versions.
func KeyString(key Key) string {
	switch typed := key.(type) {
	case string:
		return typed
	case int64:
		return strconv.FormatInt(typed, 10)
	case nil:
		return ""
	default:
		return fmt.Sprint(typed)
	}
}

// SQLValue converts a normalized payload value into a driver value, using the
// column's declared type where the two engines disagree (booleans and blobs).
func SQLValue(value any, declaredType string) any {
	if value != nil && isJSONColumn(declaredType) {
		encoded, err := json.Marshal(value)
		if err != nil {
			return fmt.Sprint(value)
		}
		return string(encoded)
	}
	switch typed := value.(type) {
	case nil:
		return nil
	case bool:
		if typed {
			return int64(1)
		}
		return int64(0)
	case time.Time:
		return typed.Format(time.RFC3339Nano)
	case []byte:
		if !isBlobColumn(declaredType) {
			return string(typed)
		}
		return typed
	case string:
		if isBlobColumn(declaredType) {
			if decoded, err := base64.StdEncoding.DecodeString(typed); err == nil {
				return decoded
			}
		}
		return typed
	case map[string]any, []any, Payload:
		encoded, err := json.Marshal(typed)
		if err != nil {
			return fmt.Sprint(typed)
		}
		return string(encoded)
	default:
		return value
	}
}

// ScanValue converts a value scanned from a column into a JSON-safe value.
func ScanValue(value any, declaredType string) any {
	if isJSONColumn(declaredType) {
		if decoded, ok := decodeJSONColumn(value); ok {
			return decoded
		}
	}
	switch typed := value.(type) {
	case nil, bool, int64, float64:
		if number, ok := value.(int64); ok && isBoolColumn(declaredType) {
			return number != 0
		}
		return value
	case time.Time:
		return typed.Format(time.RFC3339Nano)
	case []byte:
		if isBlobColumn(declaredType) {
			return base64.StdEncoding.EncodeToString(typed)
		}
		return string(typed)
	case string:
		return typed
	case int:
		return int64(typed)
	case uint64:
		return int64(typed)
	case json.Number:
		return normalizeValue(typed)
	default:
		return fmt.Sprint(typed)
	}
}

// isJSONColumn reports a column declared as JSON (JSON, JSONB, ...). Its values
// are stored as JSON text and decoded on read, so nested objects, arrays and
// typed scalars round-trip exactly.
func isJSONColumn(declaredType string) bool {
	return strings.Contains(strings.ToUpper(declaredType), "JSON")
}

func decodeJSONColumn(value any) (any, bool) {
	var text []byte
	switch typed := value.(type) {
	case string:
		text = []byte(typed)
	case []byte:
		text = typed
	default:
		return nil, false
	}
	decoder := json.NewDecoder(bytes.NewReader(text))
	decoder.UseNumber()
	var decoded any
	if err := decoder.Decode(&decoded); err != nil {
		return nil, false
	}
	return normalizeValue(decoded), true
}

// isStructured reports values that only a JSON column can hold.
func isStructured(value any) bool {
	switch value.(type) {
	case map[string]any, []any, Payload:
		return true
	default:
		return false
	}
}

func isBoolColumn(declaredType string) bool {
	return strings.Contains(strings.ToUpper(declaredType), "BOOL")
}

func isBlobColumn(declaredType string) bool {
	return strings.Contains(strings.ToUpper(declaredType), "BLOB")
}
