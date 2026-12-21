package replay

import (
	"bufio"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	wsOpContinuation byte = 0x0
	wsOpText         byte = 0x1
	wsOpBinary       byte = 0x2
	wsOpClose        byte = 0x8
	wsOpPing         byte = 0x9
	wsOpPong         byte = 0xA
)

const maxWSFrameBytes = 32 << 20 // 32 MiB safety cap per frame

type wsFrame struct {
	fin     bool
	opcode  byte
	payload []byte
}

// readWSFrame reads a single RFC 6455 WebSocket frame, unmasking payload if masked.
func readWSFrame(r *bufio.Reader) (wsFrame, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return wsFrame{}, err
	}
	fin := (hdr[0] & 0x80) != 0
	opcode := hdr[0] & 0x0F
	masked := (hdr[1] & 0x80) != 0
	length := uint64(hdr[1] & 0x7F)

	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			return wsFrame{}, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			return wsFrame{}, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	}
	if length > maxWSFrameBytes {
		return wsFrame{}, fmt.Errorf("ws frame too large (%d bytes)", length)
	}

	var maskKey [4]byte
	if masked {
		if _, err := io.ReadFull(r, maskKey[:]); err != nil {
			return wsFrame{}, err
		}
	}

	payload := make([]byte, int(length))
	if length > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return wsFrame{}, err
		}
		if masked {
			for i := range payload {
				payload[i] ^= maskKey[i%4]
			}
		}
	}
	return wsFrame{fin: fin, opcode: opcode, payload: payload}, nil
}

// writeWSFrame writes a single RFC 6455 WebSocket frame (masked when acting as a client).
func writeWSFrame(w io.Writer, fin bool, opcode byte, payload []byte, mask bool) error {
	var hdr [14]byte
	b0 := opcode & 0x0F
	if fin {
		b0 |= 0x80
	}
	hdr[0] = b0

	n := len(payload)
	idx := 2
	var b1 byte
	if mask {
		b1 = 0x80
	}
	switch {
	case n <= 125:
		hdr[1] = b1 | byte(n)
	case n <= 65535:
		hdr[1] = b1 | 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
		idx = 4
	default:
		hdr[1] = b1 | 127
		binary.BigEndian.PutUint64(hdr[2:10], uint64(n))
		idx = 10
	}

	var maskKey [4]byte
	if mask {
		if _, err := rand.Read(maskKey[:]); err != nil {
			return err
		}
		copy(hdr[idx:idx+4], maskKey[:])
		idx += 4
	}

	if _, err := w.Write(hdr[:idx]); err != nil {
		return err
	}
	if n == 0 {
		return nil
	}
	if !mask {
		_, err := w.Write(payload)
		return err
	}
	masked := make([]byte, n)
	for i := range payload {
		masked[i] = payload[i] ^ maskKey[i%4]
	}
	_, err := w.Write(masked)
	return err
}

// readWSMessage reads a complete (possibly fragmented) WebSocket message.
// Control frames (ping/pong/close) are returned immediately with their own opcode.
func readWSMessage(r *bufio.Reader) (opcode byte, payload []byte, err error) {
	var assembled []byte
	var msgOp byte
	for {
		f, err := readWSFrame(r)
		if err != nil {
			return 0, nil, err
		}
		if f.opcode >= 0x8 {
			return f.opcode, f.payload, nil
		}
		if f.opcode != wsOpContinuation {
			if msgOp != 0 {
				return 0, nil, errors.New("ws: unexpected non-continuation frame mid-message")
			}
			msgOp = f.opcode
		} else if msgOp == 0 {
			return 0, nil, errors.New("ws: unexpected continuation frame")
		}
		assembled = append(assembled, f.payload...)
		if len(assembled) > maxWSFrameBytes {
			return 0, nil, errors.New("ws: assembled message exceeds limit")
		}
		if f.fin {
			return msgOp, assembled, nil
		}
	}
}
