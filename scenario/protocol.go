package scenario

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/smtp"
	"strconv"
	"strings"
	"time"
)

// Dependencies are unique to one check. Never persist the addresses.
// When using an existing client instead of Complete and Notify, write a
// completed:<eventID> key and send to <eventID>@scenario.invalid.
type Dependencies struct {
	RedisNetwork string // tcp for embedded, unix for native Redis
	RedisAddr    string
	SMTPAddr     string
}

// Complete conditionally creates a record and returns true only on insertion.
func (d Dependencies) Complete(ctx context.Context, id string) (bool, error) {
	if id != "E17" && id != "E18" {
		return false, errors.New("unknown synthetic event")
	}
	result, err := d.integer(ctx, "SETNX completed:"+id+" 1")
	return result == 1, err
}

// Notify submits one synthetic notification to the local SMTP catcher.
func (d Dependencies) Notify(ctx context.Context, id string) error {
	if id != "E17" && id != "E18" {
		return errors.New("unknown synthetic event")
	}
	conn, closeConn, err := dial(ctx, "tcp", d.SMTPAddr)
	if err != nil {
		return err
	}
	defer closeConn()
	c, err := smtp.NewClient(conn, "localhost")
	if err != nil {
		return err
	}
	defer c.Close()
	if err := c.Mail("sender@scenario.invalid"); err != nil {
		return err
	}
	if err := c.Rcpt(id + "@scenario.invalid"); err != nil {
		return err
	}
	w, err := c.Data()
	if err != nil {
		return err
	}
	if _, err := io.WriteString(w, "Subject: Synthetic export\r\n\r\n"+id+"\r\n"); err != nil {
		return err
	}
	return w.Close()
}

// All commands use fixed words and allowlisted fixture IDs. Redis supports
// inline commands over both the private socket and the embedded listener.
func (d Dependencies) integer(ctx context.Context, command string) (int, error) {
	conn, closeConn, err := dial(ctx, d.RedisNetwork, d.RedisAddr)
	if err != nil {
		return 0, err
	}
	defer closeConn()
	if _, err := io.WriteString(conn, command+"\r\n"); err != nil {
		return 0, err
	}
	line, err := bufio.NewReader(io.LimitReader(conn, 32)).ReadString('\n')
	if err != nil || !strings.HasPrefix(line, ":") {
		return 0, errors.New("missing Redis evidence")
	}
	n, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil || n < 0 {
		return 0, errors.New("invalid Redis evidence")
	}
	return n, nil
}

func dial(ctx context.Context, network, address string) (net.Conn, func(), error) {
	op, cancel := context.WithTimeout(ctx, 3*time.Second)
	conn, err := (&net.Dialer{}).DialContext(op, network, address)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	stop := context.AfterFunc(op, func() { _ = conn.Close() })
	return conn, func() {
		stop()
		cancel()
		_ = conn.Close()
	}, nil
}
