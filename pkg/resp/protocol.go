package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
)

// RESP Data Type Markers
const (
	SimpleString = '+'
	Error        = '-'
	Integer      = ':'
	BulkString   = '$'
	Array        = '*'
)

// Value represents a deserialized RESP value.
type Value struct {
	Type  byte
	Str   string
	Num   int64
	Bulk  string
	Array []Value
	Null  bool
}

// Reader provides stream-based parsing for RESP protocol bytes.
type Reader struct {
	reader *bufio.Reader
}

// NewReader wraps an io.Reader with buffered parsing.
func NewReader(rd io.Reader) *Reader {
	return &Reader{
		reader: bufio.NewReader(rd),
	}
}

func (r *Reader) readLine() ([]byte, error) {
	line, err := r.reader.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return nil, errors.New("malformed RESP line: missing \\r\\n")
	}
	return line[:len(line)-2], nil
}

func (r *Reader) readInteger() (int64, error) {
	line, err := r.readLine()
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(string(line), 10, 64)
}

// ReadValue parses the next RESP message from the stream.
func (r *Reader) ReadValue() (Value, error) {
	typeByte, err := r.reader.ReadByte()
	if err != nil {
		return Value{}, err
	}

	switch typeByte {
	case SimpleString:
		line, err := r.readLine()
		if err != nil {
			return Value{}, err
		}
		return Value{Type: SimpleString, Str: string(line)}, nil

	case Error:
		line, err := r.readLine()
		if err != nil {
			return Value{}, err
		}
		return Value{Type: Error, Str: string(line)}, nil

	case Integer:
		num, err := r.readInteger()
		if err != nil {
			return Value{}, err
		}
		return Value{Type: Integer, Num: num}, nil

	case BulkString:
		lenNum, err := r.readInteger()
		if err != nil {
			return Value{}, err
		}
		if lenNum == -1 {
			return Value{Type: BulkString, Null: true}, nil
		}

		buf := make([]byte, lenNum+2) // bulk data + \r\n
		_, err = io.ReadFull(r.reader, buf)
		if err != nil {
			return Value{}, err
		}
		return Value{Type: BulkString, Bulk: string(buf[:lenNum])}, nil

	case Array:
		count, err := r.readInteger()
		if err != nil {
			return Value{}, err
		}
		if count == -1 {
			return Value{Type: Array, Null: true}, nil
		}

		arr := make([]Value, 0, count)
		for i := int64(0); i < count; i++ {
			val, err := r.ReadValue()
			if err != nil {
				return Value{}, err
			}
			arr = append(arr, val)
		}
		return Value{Type: Array, Array: arr}, nil

	default:
		// Fallback for plain-text / inline telnet commands
		_ = r.reader.UnreadByte()
		line, err := r.readLine()
		if err != nil {
			return Value{}, err
		}
		return Value{Type: SimpleString, Str: string(line)}, nil
	}
}

// Writer serializes responses into RESP wire protocol.
type Writer struct {
	writer io.Writer
}

func NewWriter(w io.Writer) *Writer {
	return &Writer{writer: w}
}

func (w *Writer) WriteSimpleString(s string) error {
	_, err := fmt.Fprintf(w.writer, "+%s\r\n", s)
	return err
}

func (w *Writer) WriteError(errStr string) error {
	_, err := fmt.Fprintf(w.writer, "-ERR %s\r\n", errStr)
	return err
}

func (w *Writer) WriteInteger(n int64) error {
	_, err := fmt.Fprintf(w.writer, ":%d\r\n", n)
	return err
}

func (w *Writer) WriteBulk(s string) error {
	_, err := fmt.Fprintf(w.writer, "$%d\r\n%s\r\n", len(s), s)
	return err
}

func (w *Writer) WriteNull() error {
	_, err := fmt.Fprint(w.writer, "$-1\r\n")
	return err
}

func (w *Writer) WriteArray(vals []Value) error {
	if _, err := fmt.Fprintf(w.writer, "*%d\r\n", len(vals)); err != nil {
		return err
	}
	for _, v := range vals {
		if err := w.WriteValue(v); err != nil {
			return err
		}
	}
	return nil
}

func (w *Writer) WriteValue(v Value) error {
	switch v.Type {
	case SimpleString:
		return w.WriteSimpleString(v.Str)
	case Error:
		return w.WriteError(v.Str)
	case Integer:
		return w.WriteInteger(v.Num)
	case BulkString:
		if v.Null {
			return w.WriteNull()
		}
		return w.WriteBulk(v.Bulk)
	case Array:
		if v.Null {
			_, err := fmt.Fprint(w.writer, "*-1\r\n")
			return err
		}
		return w.WriteArray(v.Array)
	default:
		return w.WriteNull()
	}
}
