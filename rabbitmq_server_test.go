package logkit

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

// rabbitServer is a stand-in RabbitMQ server that speaks just enough AMQP 0-9-1 to
// accept a connection and record what is published on it.
type rabbitServer struct {
	mu        sync.Mutex
	published []rabbitMessage
}

type rabbitMessage struct{ exchange, key, contentType, body string }

// AMQP frame types and the end-of-frame marker.
const (
	frameMethod = 1
	frameHeader = 2
	frameBody   = 3
	frameEnd    = 0xCE
)

// newRabbitChannel returns a channel that is connected to a stand-in server.
func newRabbitChannel(t *testing.T) (*amqp.Channel, *rabbitServer) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	s := &rabbitServer{}
	go func() {
		if conn, err := ln.Accept(); err == nil {
			s.serve(conn)
		}
	}()
	conn, err := amqp.Dial("amqp://guest:guest@" + ln.Addr().String() + "/")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	return ch, s
}

func (s *rabbitServer) messages() []rabbitMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]rabbitMessage(nil), s.published...)
}

func (s *rabbitServer) serve(conn net.Conn) {
	defer conn.Close()
	reply := func(channel, class, method uint16, args []byte) {
		b := []byte{frameMethod}
		b = binary.BigEndian.AppendUint16(b, channel)
		b = binary.BigEndian.AppendUint32(b, uint32(4+len(args)))
		b = binary.BigEndian.AppendUint16(b, class)
		b = binary.BigEndian.AppendUint16(b, method)
		b = append(append(b, args...), frameEnd)
		_, _ = conn.Write(b)
	}
	if _, err := io.ReadFull(conn, make([]byte, len("AMQP\x00\x00\x09\x01"))); err != nil {
		return
	}
	start := []byte{0, 9, 0, 0, 0, 0} // version 0-9, no server properties
	for _, s := range []string{"PLAIN", "en_US"} {
		start = append(binary.BigEndian.AppendUint32(start, uint32(len(s))), s...)
	}
	reply(0, 10, 10, start)

	var msg rabbitMessage
	var size uint64
	for {
		head := make([]byte, 7)
		if _, err := io.ReadFull(conn, head); err != nil {
			return
		}
		channel := binary.BigEndian.Uint16(head[1:])
		payload := make([]byte, binary.BigEndian.Uint32(head[3:])+1)
		if _, err := io.ReadFull(conn, payload); err != nil {
			return
		}
		payload = payload[:len(payload)-1]
		switch head[0] {
		case frameMethod:
			switch id := [2]uint16{binary.BigEndian.Uint16(payload), binary.BigEndian.Uint16(payload[2:])}; id {
			case [2]uint16{10, 11}: // connection.start-ok: answer with tune
				reply(0, 10, 30, []byte{0, 0, 0, 2, 0, 0, 0, 0})
			case [2]uint16{10, 40}: // connection.open
				reply(0, 10, 41, []byte{0})
			case [2]uint16{20, 10}: // channel.open
				reply(channel, 20, 11, []byte{0, 0, 0, 0})
			case [2]uint16{60, 40}: // basic.publish
				args := bytes.NewReader(payload[6:])
				msg = rabbitMessage{exchange: readShortString(args), key: readShortString(args)}
			case [2]uint16{10, 50}: // connection.close
				reply(0, 10, 51, nil)
				return
			}
		case frameHeader:
			size = binary.BigEndian.Uint64(payload[4:])
			// The content type comes first, if the highest bit of the property flags is set.
			if props := payload[12:]; props[0]&0x80 != 0 {
				msg.contentType = readShortString(bytes.NewReader(props[2:]))
			}
		case frameBody:
			msg.body += string(payload)
			if uint64(len(msg.body)) >= size {
				s.mu.Lock()
				s.published = append(s.published, msg)
				s.mu.Unlock()
			}
		}
	}
}

func readShortString(r *bytes.Reader) string {
	n, _ := r.ReadByte()
	b := make([]byte, n)
	_, _ = io.ReadFull(r, b)
	return string(b)
}
