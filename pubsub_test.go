package pubsub

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
)

// TestConnectUnauthorizedTyped asserts that a 401 from the WS upgrade is
// surfaced as a *DialError matching ErrUnauthorized via errors.Is, with
// the StatusCode populated and "status 401" present in the error string.
// Also asserts the X-Reject-Reason header is captured into DialError.RejectReason
// when set by the server, and that the formatted error string includes it.
func TestConnectUnauthorizedTyped(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Reject-Reason", "jwt-expired")
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	host := strings.TrimPrefix(srv.URL, "http://")

	c := NewClientWithBearerToken(host, "any-token", false, "/ws", "1")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := c.Start(ctx, func(message []byte) error { return nil })
	if err == nil {
		t.Fatalf("expected error from 401 dial, got nil")
	}
	if !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("expected errors.Is(err, ErrUnauthorized) to be true; got: %v", err)
	}
	if !strings.Contains(err.Error(), "status 401") {
		t.Fatalf("expected error string to contain \"status 401\"; got: %s", err.Error())
	}
	if !strings.Contains(err.Error(), `reject-reason "jwt-expired"`) {
		t.Fatalf("expected error string to surface reject-reason; got: %s", err.Error())
	}

	var de *DialError
	if !errors.As(err, &de) {
		t.Fatalf("expected error to be a *DialError; got: %T", err)
	}
	if de.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected StatusCode 401; got %d", de.StatusCode)
	}
	if de.RejectReason != "jwt-expired" {
		t.Fatalf("expected RejectReason \"jwt-expired\"; got %q", de.RejectReason)
	}
}

// TestConnectUnauthorizedNoRejectReason asserts that a 401 without an
// X-Reject-Reason header (older servers, generic 401) leaves DialError.RejectReason
// empty, and the formatted error falls back to the original "(status %d)" form.
func TestConnectUnauthorizedNoRejectReason(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	host := strings.TrimPrefix(srv.URL, "http://")

	c := NewClientWithBearerToken(host, "any-token", false, "/ws", "1")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := c.Start(ctx, func(message []byte) error { return nil })
	if err == nil {
		t.Fatalf("expected error from 401 dial, got nil")
	}
	var de *DialError
	if !errors.As(err, &de) {
		t.Fatalf("expected *DialError; got: %T", err)
	}
	if de.RejectReason != "" {
		t.Fatalf("expected empty RejectReason; got %q", de.RejectReason)
	}
	if strings.Contains(err.Error(), "reject-reason") {
		t.Fatalf("error string should not include reject-reason when header absent; got: %s", err.Error())
	}
}

// TestConnectGenericFailure asserts that a non-401 dial failure (no listener
// on the target address) does NOT match ErrUnauthorized.
func TestConnectGenericFailure(t *testing.T) {
	// Bind a listener, immediately close it. Connecting to its address now
	// fails without an HTTP response, so resp is nil and StatusCode is 0.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	addr := l.Addr().String()
	l.Close()

	c := NewClientWithBearerToken(addr, "any-token", false, "/ws", "1")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = c.Start(ctx, func(message []byte) error { return nil })
	if err == nil {
		t.Fatalf("expected error from closed-listener dial, got nil")
	}
	if errors.Is(err, ErrUnauthorized) {
		t.Fatalf("expected errors.Is(err, ErrUnauthorized) to be false for non-401 failure; got: %v", err)
	}
}

// TestClient runs a server with a subscriber, a publisher that stays
// connected and publishers that connect for one message each. Goroutines
// report failures through errCh, and every goroutine ends before the test
// returns, so no goroutine calls t after the test has ended.
func TestClient(t *testing.T) {
	parentCtx, parentCancel := context.WithCancel(context.Background())
	defer parentCancel()

	// Variables
	pubSubAuthToken := "abc"
	pubAuthToken := "abc123"
	subAuthToken := "abc123456"
	isSecure := false
	wsPath := "/ws"
	id := "1"

	// errCh receives the first failures of the goroutines. A send never
	// blocks, so a goroutine never waits on a test that has ended.
	errCh := make(chan error, 16)
	report := func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}

	// Create mux router
	r := mux.NewRouter().StrictSlash(true)

	// Start websockets server with integer channels
	s := NewServer(parentCtx)
	var wg sync.WaitGroup
	r.HandleFunc(fmt.Sprintf("%s/{id:[0-9]+}", wsPath), func(w http.ResponseWriter, r *http.Request) {
		wg.Add(1)
		defer wg.Done()

		id := mux.Vars(r)["id"]

		// Auth
		var err error
		bearerToken := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		switch bearerToken {
		case pubSubAuthToken:
			err = s.HandlePubSub(id, w, r)
		case pubAuthToken:
			err = s.HandlePub(id, w, r)
		case subAuthToken:
			err = s.HandleSub(id, w, r)
		default:
			report(fmt.Errorf("auth failure: (actual: %s)", bearerToken))
			http.Error(w, "Forbidden.", http.StatusForbidden)
			return
		}
		// Errors that arrive after the test has finished are expected,
		// because the server then closes every connection.
		if err != nil && parentCtx.Err() == nil {
			report(fmt.Errorf("websockets error: %w", err))
		}
	})

	// Create http server
	httpServer := httptest.NewServer(r)
	defer httpServer.Close()
	wsHost := strings.TrimPrefix(httpServer.URL, "http://")

	ctx, cancel := context.WithCancel(parentCtx)
	defer cancel()

	// done is closed when the subscriber has received enough messages.
	done := make(chan struct{})
	var doneOnce sync.Once

	// Create subscription only websockets client
	// Wait for single pub and 10 successful client pub messages
	openClientPubCount := 0
	newClientPubCount := 0
	subClient := NewClientWithBearerToken(
		wsHost,
		subAuthToken,
		isSecure,
		wsPath,
		id,
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := subClient.Start(ctx, func(message []byte) (err error) {
			switch string(message) {
			case "abc":
				openClientPubCount += 1
			case "def":
				newClientPubCount += 1
			default:
				return fmt.Errorf("message error: %s", string(message))
			}
			if openClientPubCount > 10 && newClientPubCount >= 10 {
				doneOnce.Do(func() { close(done) })
			}
			return nil
		})
		if err != nil && ctx.Err() == nil {
			report(fmt.Errorf("sub client start error: %w", err))
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()

		// Send 1000 messages to the sub client - should not be broadcast
		for i := 0; i < 1000; i++ {
			err := subClient.WriteMessage(websocket.TextMessage, []byte("invalid"))
			if err != nil {
				report(err)
				return
			}
		}

		// Create publish only websockets client
		// Send messages with the open client
		pubClient := NewClientWithBearerToken(
			wsHost,
			pubAuthToken,
			isSecure,
			wsPath,
			id,
		)
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := pubClient.Start(ctx, func(message []byte) (err error) {
				return fmt.Errorf("message should not be received using a pub client: %s", string(message))
			})
			if err != nil && ctx.Err() == nil {
				report(fmt.Errorf("pub client start error: %w", err))
			}
		}()
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:

				// Send pub message with open client
				err := pubClient.WriteMessage(websocket.TextMessage, []byte("abc"))
				if err != nil {
					if ctx.Err() == nil {
						report(err)
					}
					return
				}

				// Send pub message with a new client
				err = PubWithBearerToken(
					ctx,
					wsHost,
					pubAuthToken,
					isSecure,
					wsPath,
					id,
					[]byte("def"),
				)
				if err != nil {
					if ctx.Err() == nil {
						report(err)
					}
					return
				}
			}
		}
	}()

	var failure error
	select {
	case <-done:
	case failure = <-errCh:
	case <-time.After(30 * time.Second):
		failure = errors.New("the subscriber did not receive the messages within 30 seconds")
	}

	// Stop the clients and the server, and wait for every goroutine.
	cancel()
	parentCancel()
	wg.Wait()

	if failure != nil {
		t.Fatal(failure)
	}
}
