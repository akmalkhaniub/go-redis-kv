package resp

import (
	"bytes"
	"strings"
	"testing"
)

func TestRESPReader_AllWireTypes(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		wantType byte
		wantStr  string
		wantNum  int64
		wantBulk string
		wantNull bool
		wantArr  int
	}{
		{
			name:     "SimpleString OK",
			input:    "+OK\r\n",
			wantType: SimpleString,
			wantStr:  "OK",
		},
		{
			name:     "Error frame",
			input:    "-ERR unknown command\r\n",
			wantType: Error,
			wantStr:  "ERR unknown command",
		},
		{
			name:     "Integer positive",
			input:    ":1000\r\n",
			wantType: Integer,
			wantNum:  1000,
		},
		{
			name:     "BulkString standard",
			input:    "$5\r\nhello\r\n",
			wantType: BulkString,
			wantBulk: "hello",
		},
		{
			name:     "Null BulkString",
			input:    "$-1\r\n",
			wantType: BulkString,
			wantNull: true,
		},
		{
			name:     "Nested Array command (*2 $4 ECHO $5 world)",
			input:    "*2\r\n$4\r\nECHO\r\n$5\r\nworld\r\n",
			wantType: Array,
			wantArr:  2,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			reader := NewReader(strings.NewReader(tc.input))
			val, err := reader.ReadValue()
			if err != nil {
				t.Fatalf("ReadValue() unexpected error: %v", err)
			}
			if val.Type != tc.wantType {
				t.Errorf("Type = %q, want %q", val.Type, tc.wantType)
			}
			if val.Str != tc.wantStr {
				t.Errorf("Str = %q, want %q", val.Str, tc.wantStr)
			}
			if val.Num != tc.wantNum {
				t.Errorf("Num = %d, want %d", val.Num, tc.wantNum)
			}
			if val.Bulk != tc.wantBulk {
				t.Errorf("Bulk = %q, want %q", val.Bulk, tc.wantBulk)
			}
			if val.Null != tc.wantNull {
				t.Errorf("Null = %v, want %v", val.Null, tc.wantNull)
			}
			if len(val.Array) != tc.wantArr {
				t.Errorf("len(Array) = %d, want %d", len(val.Array), tc.wantArr)
			}
		})
	}
}

func TestRESPWriter_RoundTrip(t *testing.T) {
	var buf bytes.Buffer
	writer := NewWriter(&buf)

	if err := writer.WriteSimpleString("PONG"); err != nil {
		t.Fatalf("WriteSimpleString failed: %v", err)
	}
	if got := buf.String(); got != "+PONG\r\n" {
		t.Fatalf("got %q, want +PONG\\r\\n", got)
	}
}
