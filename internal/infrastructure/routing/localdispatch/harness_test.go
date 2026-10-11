package localdispatch

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	eiotypes "github.com/zishang520/engine.io/v2/types"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/domain/routing"
)

const benchEvent = "DIRECT_MESSAGE_DELIVERED"

// payload4KiB is a ResponsePayload-shaped frame of exactly 4096 bytes,
// padded through a ciphertext field like a real message delivery.
func payload4KiB(tb testing.TB) []byte {
	tb.Helper()
	head := `{"event":"` + benchEvent + `","status":"success","data":{"messageId":"0192f0c4-7b1e-7c3a-9d2e-5f6a7b8c9d0e","chatId":"0192f0c4-7b1e-7c3a-9d2e-aaaaaaaaaaaa","deviceEventSeq":42,"ciphertext":"`
	tail := `"}}`
	pad := 4096 - len(head) - len(tail)
	p := []byte(head + strings.Repeat("A", pad) + tail)
	if len(p) != 4096 || !json.Valid(p) {
		tb.Fatalf("bad payload: len=%d valid=%v", len(p), json.Valid(p))
	}
	return p
}

// wsClient is a raw Socket.IO client: it joins "/" and records every
// frame the server pushes.
type wsClient struct {
	conn   *websocket.Conn
	sid    routing.SocketID
	frames chan string
}

type harness struct {
	io  *socket.Server
	url string
}

func newHarness(tb testing.TB) *harness {
	tb.Helper()
	opts := socket.DefaultServerOptions()
	opts.SetTransports(eiotypes.NewSet("websocket"))
	io := socket.NewServer(nil, opts)
	mux := http.NewServeMux()
	mux.Handle("/socket.io/", io.ServeHandler(nil))
	srv := httptest.NewServer(mux)
	tb.Cleanup(func() {
		io.Close(nil)
		srv.Close()
	})
	return &harness{io: io, url: "ws" + strings.TrimPrefix(srv.URL, "http") + "/socket.io/?EIO=4&transport=websocket"}
}

// connect joins the default namespace and waits until the server holds
// the socket. engine.io can drop an early "40", so it redials.
func (h *harness) connect(tb testing.TB) *wsClient {
	tb.Helper()
	for attempt := 0; attempt < 5; attempt++ {
		conn, _, err := websocket.DefaultDialer.Dial(h.url, nil)
		if err != nil {
			tb.Fatal(err)
		}
		c := &wsClient{conn: conn, frames: make(chan string, 1024)}
		go c.readLoop()
		if !c.await(func(f string) bool { return strings.HasPrefix(f, "0") }) {
			_ = conn.Close()
			continue
		}
		c.write("40")
		var sid string
		c.await(func(f string) bool {
			if !strings.HasPrefix(f, "40") {
				return false
			}
			var ack struct {
				SID string `json:"sid"`
			}
			_ = json.Unmarshal([]byte(strings.TrimPrefix(f, "40")), &ack)
			sid = ack.SID
			return true
		})
		if sid == "" {
			_ = conn.Close()
			continue
		}
		c.sid = routing.SocketID(sid)
		tb.Cleanup(func() { _ = conn.Close() })
		return c
	}
	tb.Fatal("namespace connect was never acknowledged")
	return nil
}

func (c *wsClient) readLoop() {
	defer close(c.frames)
	for {
		_, msg, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		f := string(msg)
		if f == "2" { // engine.io ping
			c.write("3")
			continue
		}
		select {
		case c.frames <- f:
		default: // benchmarks don't read frames; never block the reader
		}
	}
}

func (c *wsClient) write(f string) { _ = c.conn.WriteMessage(websocket.TextMessage, []byte(f)) }

func (c *wsClient) await(match func(string) bool) bool {
	deadline := time.After(2 * time.Second)
	for {
		select {
		case f, ok := <-c.frames:
			if !ok {
				return false
			}
			if match(f) {
				return true
			}
		case <-deadline:
			return false
		}
	}
}
