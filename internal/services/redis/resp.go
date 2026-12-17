package redis

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// ReplyType represents a RESP2 reply frame kind.
type ReplyType byte

const (
	ReplySimpleString ReplyType = '+'
	ReplyError        ReplyType = '-'
	ReplyInteger      ReplyType = ':'
	ReplyBulkString   ReplyType = '$'
	ReplyArray        ReplyType = '*'
)

// Reply represents a structured RESP2 response frame.
type Reply struct {
	Type  ReplyType
	Str   string
	Int   int64
	Null  bool
	Array []Reply
}

func SimpleString(s string) Reply { return Reply{Type: ReplySimpleString, Str: s} }
func ErrorReply(s string) Reply   { return Reply{Type: ReplyError, Str: s} }
func IntReply(n int64) Reply      { return Reply{Type: ReplyInteger, Int: n} }
func BulkString(s string) Reply   { return Reply{Type: ReplyBulkString, Str: s} }
func NullBulk() Reply             { return Reply{Type: ReplyBulkString, Null: true} }
func NullArray() Reply            { return Reply{Type: ReplyArray, Null: true} }
func ArrayReply(a []Reply) Reply  { return Reply{Type: ReplyArray, Array: a} }

var (
	replyOK    = SimpleString("OK")
	replyPong  = SimpleString("PONG")
	replyZero  = IntReply(0)
	replyOne   = IntReply(1)
	replyWrong = ErrorReply("WRONGTYPE Operation against a key holding the wrong kind of value")
)

// WriteTo encodes the Reply into RESP2 wire format.
func (r Reply) WriteTo(w *bufio.Writer) error {
	switch r.Type {
	case ReplySimpleString:
		if err := w.WriteByte('+'); err != nil {
			return err
		}
		if _, err := w.WriteString(r.Str); err != nil {
			return err
		}
		_, err := w.WriteString("\r\n")
		return err
	case ReplyError:
		if err := w.WriteByte('-'); err != nil {
			return err
		}
		if _, err := w.WriteString(r.Str); err != nil {
			return err
		}
		_, err := w.WriteString("\r\n")
		return err
	case ReplyInteger:
		if err := w.WriteByte(':'); err != nil {
			return err
		}
		if _, err := w.WriteString(strconv.FormatInt(r.Int, 10)); err != nil {
			return err
		}
		_, err := w.WriteString("\r\n")
		return err
	case ReplyBulkString:
		if r.Null {
			_, err := w.WriteString("$-1\r\n")
			return err
		}
		if err := w.WriteByte('$'); err != nil {
			return err
		}
		if _, err := w.WriteString(strconv.Itoa(len(r.Str))); err != nil {
			return err
		}
		if _, err := w.WriteString("\r\n"); err != nil {
			return err
		}
		if _, err := w.WriteString(r.Str); err != nil {
			return err
		}
		_, err := w.WriteString("\r\n")
		return err
	case ReplyArray:
		if r.Null {
			_, err := w.WriteString("*-1\r\n")
			return err
		}
		if err := w.WriteByte('*'); err != nil {
			return err
		}
		if _, err := w.WriteString(strconv.Itoa(len(r.Array))); err != nil {
			return err
		}
		if _, err := w.WriteString("\r\n"); err != nil {
			return err
		}
		for _, item := range r.Array {
			if err := item.WriteTo(w); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("unknown reply type %q", r.Type)
	}
}

// ToJSON converts a Reply into a human-friendly representation for the web console CLI.
func (r Reply) ToJSON() any {
	switch r.Type {
	case ReplySimpleString:
		return r.Str
	case ReplyError:
		return map[string]any{"error": r.Str}
	case ReplyInteger:
		return r.Int
	case ReplyBulkString:
		if r.Null {
			return nil
		}
		return r.Str
	case ReplyArray:
		if r.Null {
			return nil
		}
		out := make([]any, len(r.Array))
		for i, item := range r.Array {
			out[i] = item.ToJSON()
		}
		return out
	default:
		return nil
	}
}

// EncodeCommand encodes a command argument slice as a RESP2 array for AOF persistence or client use.
func EncodeCommand(args []string) []byte {
	var buf bytes.Buffer
	buf.Grow(32 + len(args)*16)
	buf.WriteByte('*')
	buf.WriteString(strconv.Itoa(len(args)))
	buf.WriteString("\r\n")
	for _, a := range args {
		buf.WriteByte('$')
		buf.WriteString(strconv.Itoa(len(a)))
		buf.WriteString("\r\n")
		buf.WriteString(a)
		buf.WriteString("\r\n")
	}
	return buf.Bytes()
}

// ReadCommand parses one RESP2 multibulk or inline command from a buffered reader.
func ReadCommand(r *bufio.Reader) ([]string, error) {
	for {
		line, err := readLine(r)
		if err != nil {
			return nil, err
		}
		if len(line) == 0 {
			continue
		}
		if line[0] != '*' {
			return parseInlineCommand(string(line))
		}
		count, err := strconv.Atoi(string(line[1:]))
		if err != nil || count < 0 || count > 1_000_000 {
			return nil, fmt.Errorf("ERR protocol error: invalid multibulk length")
		}
		if count == 0 {
			return nil, nil
		}
		args := make([]string, count)
		for i := 0; i < count; i++ {
			hdr, err := readLine(r)
			if err != nil {
				return nil, err
			}
			if len(hdr) == 0 || hdr[0] != '$' {
				return nil, fmt.Errorf("ERR protocol error: expected '$', got %q", string(hdr))
			}
			n, err := strconv.Atoi(string(hdr[1:]))
			if err != nil || n < 0 || n > 512*1024*1024 {
				return nil, fmt.Errorf("ERR protocol error: invalid bulk length")
			}
			buf := make([]byte, n+2)
			if _, err := io.ReadFull(r, buf); err != nil {
				return nil, err
			}
			if buf[n] != '\r' || buf[n+1] != '\n' {
				return nil, fmt.Errorf("ERR protocol error: missing CRLF after bulk string")
			}
			args[i] = string(buf[:n])
		}
		return args, nil
	}
}

func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	if len(line) >= 2 && line[len(line)-2] == '\r' {
		return line[:len(line)-2], nil
	}
	return line[:len(line)-1], nil
}

// parseInlineCommand splits a shell-like inline command respecting single and double quotes.
func parseInlineCommand(s string) ([]string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, nil
	}
	var args []string
	var cur strings.Builder
	var quote byte
	escaped := false

	for i := 0; i < len(s); i++ {
		ch := s[i]
		if escaped {
			switch ch {
			case 'n':
				cur.WriteByte('\n')
			case 'r':
				cur.WriteByte('\r')
			case 't':
				cur.WriteByte('\t')
			default:
				cur.WriteByte(ch)
			}
			escaped = false
			continue
		}
		if quote != 0 {
			if ch == '\\' && quote == '"' {
				escaped = true
				continue
			}
			if ch == quote {
				quote = 0
				continue
			}
			cur.WriteByte(ch)
			continue
		}
		if ch == '"' || ch == '\'' {
			quote = ch
			continue
		}
		if ch == ' ' || ch == '\t' {
			if cur.Len() > 0 {
				args = append(args, cur.String())
				cur.Reset()
			}
			continue
		}
		cur.WriteByte(ch)
	}
	if quote != 0 {
		return nil, errors.New("ERR unbalanced quotes in request")
	}
	if cur.Len() > 0 {
		args = append(args, cur.String())
	}
	return args, nil
}
