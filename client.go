package pubsub

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// ErrUnauthorized is the sentinel returned when a websocket dial is
// rejected with HTTP 401. Match with errors.Is.
var ErrUnauthorized = errors.New("websocket dial unauthorized")

// ErrNotConnected is returned by a read or a write on a client that has no
// connection, because its first connection attempt failed.
var ErrNotConnected = errors.New("websocket client is not connected")

// DialError wraps a websocket dial failure together with the HTTP status
// code from the response (0 if no response was received) and the optional
// X-Reject-Reason header set by the sync server to classify auth failures
// (e.g. "jwt-expired", "jwt-malformed", "group-access-denied"). Empty when
// the server did not set the header (older server, generic 401, network
// error before any HTTP response).
type DialError struct {
	Err          error
	StatusCode   int
	RejectReason string
}

func (e *DialError) Error() string {
	switch {
	case e.RejectReason != "":
		return fmt.Sprintf("DialContext dial: %s (status %d, reject-reason %q)", e.Err.Error(), e.StatusCode, e.RejectReason)
	case e.StatusCode != 0:
		return fmt.Sprintf("DialContext dial: %s (status %d)", e.Err.Error(), e.StatusCode)
	default:
		return fmt.Sprintf("DialContext dial: %s", e.Err.Error())
	}
}

func (e *DialError) Unwrap() error { return e.Err }

func (e *DialError) Is(target error) bool {
	if target == ErrUnauthorized {
		return e.StatusCode == http.StatusUnauthorized
	}
	return false
}

// Client is the websockets client.
type Client struct {
	connectionLock sync.Mutex // stop concurrent client connect() calls
	readLock       sync.Mutex // gorilla/websocket does not allow concurrent reads
	writeLock      sync.Mutex // gorilla/websocket does not allow concurrent writes

	// Settings
	WriteWait        time.Duration // Time allowed to write a message to the peer.
	PongWait         time.Duration // Time allowed to read the next pong message from the peer.
	PingPeriod       time.Duration // Send pings to peer with this period. Must be less than PongWait.
	MaxMessageSize   int64         // Maximum message size allowed from peer.
	CloseGracePeriod time.Duration // Grace period after closing websocket.

	host     string
	header   http.Header
	isSecure bool
	path     string
	id       string

	conn *websocket.Conn

	// Dialer is the dialer that the client uses. A new client has its own
	// copy of websocket.DefaultDialer, so changes to it affect only this
	// client.
	Dialer *websocket.Dialer

	isFirstConnectionDone bool
}

// NewClient creates a new websockets client.
func NewClient(
	host string,
	isSecure bool,
	path string,
	id string,
) *Client {
	return NewClientWithHeader(
		host,
		nil,
		isSecure,
		path,
		id,
	)
}

// NewClientWithBearerToken creates a new websockets client with a brearer token.
func NewClientWithBearerToken(
	host string,
	token string,
	isSecure bool,
	path string,
	id string,
) *Client {
	var header http.Header
	if token != "" {
		header = http.Header{}
		header.Set("Authorization", fmt.Sprintf("Bearer %s", token))
	}
	return NewClientWithHeader(
		host,
		header,
		isSecure,
		path,
		id,
	)
}

// NewClientWithHeader creates a new websockets client with a custom header.
func NewClientWithHeader(
	host string,
	header http.Header,
	isSecure bool,
	path string,
	id string,
) *Client {
	c := &Client{
		WriteWait:        defaultWriteWait,
		PongWait:         defaultPongWait,
		PingPeriod:       defaultPingPeriod,
		MaxMessageSize:   defaultMaxMessageSize,
		CloseGracePeriod: defaultCloseGracePeriod,

		host:     host,
		header:   header,
		isSecure: isSecure,
		path:     path,
		id:       id,

		conn:                  nil,
		Dialer:                newDialer(websocket.DefaultDialer),
		isFirstConnectionDone: false,
	}

	// Lock until we connect
	c.readLock.Lock()
	c.writeLock.Lock()

	return c
}

// Pub creates a new websockets client.
// Pub publishes a message and then closes the client connection.
func Pub(
	ctx context.Context,
	host string,
	isSecure bool,
	path string,
	id string,
	message []byte,
) (err error) {
	return PubWithHeader(ctx, host, nil, isSecure, path, id, message)
}

// PubWithBearerToken creates a new websockets client with a brearer token.
// PubWithBearerToken publishes a message and then closes the client connection.
func PubWithBearerToken(
	ctx context.Context,
	host string,
	token string,
	isSecure bool,
	path string,
	id string,
	message []byte,
) (err error) {
	var header http.Header
	if token != "" {
		header = http.Header{}
		header.Set("Authorization", fmt.Sprintf("Bearer %s", token))
	}
	return PubWithHeader(ctx, host, header, isSecure, path, id, message)
}

// PubWithHeader creates a new websockets client with a custom header.
// PubWithHeader publishes a message and then closes the client connection.
func PubWithHeader(
	parentCtx context.Context,
	host string,
	header http.Header,
	isSecure bool,
	path string,
	id string,
	message []byte,
) (err error) {
	ctx, cancel := context.WithCancel(parentCtx)
	defer cancel()

	c := NewClientWithHeader(
		host,
		header,
		isSecure,
		path,
		id,
	)
	err = c.connect(ctx)
	if err != nil {
		return err
	}
	defer c.conn.Close()
	err = c.WriteMessage(websocket.TextMessage, message)
	if err != nil {
		return err
	}
	err = c.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	select {
	case <-ctx.Done():
	case <-time.After(c.CloseGracePeriod):
	}
	return c.conn.Close()
}

// newDialer returns a copy of d with its own TLS configuration, so that a
// change to the copy does not affect d.
func newDialer(d *websocket.Dialer) *websocket.Dialer {
	copied := *d
	if d.TLSClientConfig != nil {
		copied.TLSClientConfig = d.TLSClientConfig.Clone()
	}
	return &copied
}

// AllowInsecureConnections allows the client to make insecure connections
// (i.e. to servers with self-signed certificates).
// It changes only this client's dialer. If the client's Dialer is
// websocket.DefaultDialer, the client is first given its own copy of it.
func (c *Client) AllowInsecureConnections() {
	if c.Dialer == nil || c.Dialer == websocket.DefaultDialer {
		c.Dialer = newDialer(websocket.DefaultDialer)
	}
	if c.Dialer.TLSClientConfig == nil {
		c.Dialer.TLSClientConfig = &tls.Config{}
	}
	c.Dialer.TLSClientConfig.InsecureSkipVerify = true
}

// ReadMessage reads messageType int and p []byte from the websocket connection.
func (c *Client) ReadMessage() (messageType int, p []byte, err error) {
	c.readLock.Lock()
	defer c.readLock.Unlock()

	if c.conn == nil {
		return 0, nil, ErrNotConnected
	}
	return c.conn.ReadMessage()
}

// WriteMessage writes b []byte to the websocket connection.
func (c *Client) WriteMessage(messageType int, data []byte) (err error) {
	c.writeLock.Lock()
	defer c.writeLock.Unlock()

	if c.conn == nil {
		return ErrNotConnected
	}
	c.conn.SetWriteDeadline(time.Now().Add(c.WriteWait))
	return c.conn.WriteMessage(messageType, data)
}

// WriteTextMessage writesa websocket.TextMessage b []byte message to the websocket connection.
func (c *Client) WriteTextMessage(data []byte) (err error) {
	return c.WriteMessage(websocket.TextMessage, data)
}

// WriteMessageSlice writes each set of bytes in the dataSlice [][]byte to one websocket connection.
func (c *Client) WriteMessageSlice(dataSlice [][]byte) (err error) {
	c.writeLock.Lock()
	defer c.writeLock.Unlock()

	if c.conn == nil {
		return ErrNotConnected
	}
	c.conn.SetWriteDeadline(time.Now().Add(c.WriteWait))
	w, err := c.conn.NextWriter(websocket.TextMessage)
	if err != nil {
		return err
	}
	for i, data := range dataSlice {
		if i > 0 {
			_, err = w.Write([]byte{'\n'})
			if err != nil {
				return err
			}
		}
		_, err = w.Write(data)
		if err != nil {
			return err
		}
	}
	return nil
}

// WriteJSON writes marshalls v interface{} as JSON and sends the json []byte to the websocket connection.
func (c *Client) WriteJSON(v interface{}) (err error) {
	c.writeLock.Lock()
	defer c.writeLock.Unlock()

	if c.conn == nil {
		return ErrNotConnected
	}
	c.conn.SetWriteDeadline(time.Now().Add(c.WriteWait))
	return c.conn.WriteJSON(v)
}

func (c *Client) connect(ctx context.Context) (err error) {
	c.connectionLock.Lock()
	defer c.connectionLock.Unlock()

	// Unlock reads and writes after first connection
	if !c.isFirstConnectionDone {
		c.isFirstConnectionDone = true
		defer c.readLock.Unlock()
		defer c.writeLock.Unlock()
	}

	p := c.path
	if c.id != "" {
		p = c.path + "/" + c.id
	}

	wsScheme := "ws"
	if c.isSecure {
		wsScheme = "wss"
	}

	u := url.URL{Scheme: wsScheme, Host: c.host, Path: p}
	conn, resp, err := c.Dialer.DialContext(ctx, u.String(), c.header)
	if err != nil {
		de := &DialError{Err: err}
		if resp != nil {
			de.StatusCode = resp.StatusCode
			de.RejectReason = resp.Header.Get("X-Reject-Reason")
		}
		return de
	}
	c.conn = conn
	return nil
}

// Start starts the websocket client.
func (c *Client) Start(parentCtx context.Context, messageFunc func(message []byte) (err error)) (err error) {
	ctx, cancel := context.WithCancel(parentCtx)

	// Create connection
	err = c.connect(ctx)
	if err != nil {
		defer cancel()
		return err
	}
	defer c.conn.Close()

	// Set connection variables
	c.conn.SetReadLimit(c.MaxMessageSize)
	c.conn.SetReadDeadline(time.Now().Add(c.PongWait))
	c.conn.SetPongHandler(func(string) error { c.conn.SetReadDeadline(time.Now().Add(c.PongWait)); return nil })

	// Force close connection on context cancellation to unblock ReadMessage()
	go func() {
		<-ctx.Done()
		c.conn.Close() // This will cause ReadMessage() to return immediately with an error
	}()

	// Read and process websocket messages
	messageErrCh := make(chan error, 1)
	go func() {
		defer close(messageErrCh)
		defer cancel()

		for {
			select {
			case <-ctx.Done():
				messageErrCh <- nil
				return
			default:
			}

			_, message, err := c.ReadMessage()
			if err != nil {
				messageErrCh <- fmt.Errorf("c.ReadMessage: %s", err.Error())
				return
			}

			if messageFunc != nil {
				err = messageFunc(message)
				if err != nil {
					messageErrCh <- fmt.Errorf("messageFunc: %s", err.Error())
					return
				}
			}
		}
	}()

	// Ping
	pingErrCh := make(chan error, 1)
	go func() {
		defer close(pingErrCh)
		defer cancel()

		ticker := time.NewTicker(c.PingPeriod)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				pingErrCh <- nil
				return
			case <-ticker.C:
				err := c.WriteMessage(websocket.PingMessage, nil)
				if err != nil {
					pingErrCh <- fmt.Errorf("websocket.PingMessage: %s", err.Error())
					return
				}
			}
		}
	}()

	// Return any errors
	messageErr := <-messageErrCh
	if messageErr != nil {
		err = messageErr
	}
	pingErr := <-pingErrCh
	if err != nil && pingErr != nil {
		err = pingErr
	}
	return err
}
