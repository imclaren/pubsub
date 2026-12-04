package pubsub

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// TestAllowInsecureConnectionsIsPerClient checks that one client's
// AllowInsecureConnections changes neither gorilla's shared default dialer
// nor the dialer of another client.
func TestAllowInsecureConnectionsIsPerClient(t *testing.T) {
	before := websocket.DefaultDialer.TLSClientConfig
	defer func() { websocket.DefaultDialer.TLSClientConfig = before }()

	insecure := NewClient("localhost:1", true, "/ws", "1")
	other := NewClient("localhost:1", true, "/ws", "1")
	insecure.AllowInsecureConnections()

	if insecure.Dialer.TLSClientConfig == nil || !insecure.Dialer.TLSClientConfig.InsecureSkipVerify {
		t.Fatal("The client that allows insecure connections does not skip verification.")
	}
	if websocket.DefaultDialer.TLSClientConfig != before {
		t.Fatal("AllowInsecureConnections changed websocket.DefaultDialer.")
	}
	if other.Dialer.TLSClientConfig != nil && other.Dialer.TLSClientConfig.InsecureSkipVerify {
		t.Fatal("AllowInsecureConnections changed the dialer of another client.")
	}
}

// TestAllowInsecureConnectionsWithSharedDialer checks that a client whose
// Dialer a caller has set to websocket.DefaultDialer does not change that
// shared dialer, and that an existing TLS configuration is kept.
func TestAllowInsecureConnectionsWithSharedDialer(t *testing.T) {
	before := websocket.DefaultDialer.TLSClientConfig
	defer func() { websocket.DefaultDialer.TLSClientConfig = before }()

	c := NewClient("localhost:1", true, "/ws", "1")
	c.Dialer = websocket.DefaultDialer
	c.AllowInsecureConnections()
	if websocket.DefaultDialer.TLSClientConfig != before {
		t.Fatal("AllowInsecureConnections changed websocket.DefaultDialer.")
	}

	d := &websocket.Dialer{TLSClientConfig: &tls.Config{ServerName: "example.com"}}
	c.Dialer = d
	c.AllowInsecureConnections()
	if !c.Dialer.TLSClientConfig.InsecureSkipVerify || c.Dialer.TLSClientConfig.ServerName != "example.com" {
		t.Fatal("AllowInsecureConnections did not keep the existing TLS configuration.")
	}
}

// TestWriteAfterFailedConnection checks that writes and reads on a client
// whose first connection failed return an error instead of panicking.
func TestWriteAfterFailedConnection(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	c := NewClient(strings.TrimPrefix(srv.URL, "http://"), false, "/ws", "1")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Start(ctx, nil); err == nil {
		t.Fatal("Start succeeded against a server that refuses connections.")
	}

	checks := map[string]func() error{
		"WriteMessage":      func() error { return c.WriteMessage(websocket.TextMessage, []byte("a")) },
		"WriteTextMessage":  func() error { return c.WriteTextMessage([]byte("a")) },
		"WriteMessageSlice": func() error { return c.WriteMessageSlice([][]byte{[]byte("a")}) },
		"WriteJSON":         func() error { return c.WriteJSON("a") },
		"ReadMessage":       func() error { _, _, err := c.ReadMessage(); return err },
	}
	for name, f := range checks {
		if err := f(); !errors.Is(err, ErrNotConnected) {
			t.Fatalf("%s returned %v, and the expected error is ErrNotConnected.", name, err)
		}
	}
}

// TestStoreLimit checks that a store limit of 2 admits exactly 2
// connections, and that the server closes a refused connection.
func TestStoreLimit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s := NewServer(ctx)
	errCh := make(chan error, 10)
	var handlers sync.WaitGroup
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlers.Add(1)
		defer handlers.Done()
		errCh <- s.HandleSubWithHeaderAndLimits("1", nil, 2, 0, w, r)
	}))
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")

	dial := func() *websocket.Conn {
		conn, _, err := websocket.DefaultDialer.Dial("ws://"+host+"/ws/1", nil)
		if err != nil {
			t.Fatalf("Dial failed: %v", err)
		}
		return conn
	}

	// Each admitted connection is registered before the next dial, so
	// wait until the server holds it.
	waitForStores := func(n int) {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			s.RLock()
			got := len(s.m["1"])
			s.RUnlock()
			if got == n {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("The server does not hold %d connections.", n)
	}

	first := dial()
	defer first.Close()
	waitForStores(1)
	second := dial()
	defer second.Close()
	waitForStores(2)

	third := dial()
	defer third.Close()
	select {
	case err := <-errCh:
		if !errors.Is(err, ErrStoreLimitExceeded) {
			t.Fatalf("The third connection returned %v, and the expected error is ErrStoreLimitExceeded.", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("The third connection was admitted, although the limit is 2.")
	}

	// The refused connection must be closed by the server.
	third.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, _, err := third.ReadMessage()
	var closeErr *websocket.CloseError
	if !errors.As(err, &closeErr) {
		t.Fatalf("The refused connection returned %v, and the expected result is a close message.", err)
	}
	if closeErr.Code != websocket.CloseTryAgainLater {
		t.Fatalf("The refused connection was closed with code %d, and the expected code is %d.", closeErr.Code, websocket.CloseTryAgainLater)
	}

	cancel()
	handlers.Wait()
}
