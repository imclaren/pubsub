# pubsub

[![godoc](https://godoc.org/github.com/imclaren/pubsub?status.svg)](https://godoc.org/github.com/imclaren/pubsub)

`github.com/imclaren/pubsub` is a Go library for publishing and subscribing
over websockets. It has a server, which passes each message that a
connection sends on a channel to every connection that subscribes to that
channel, and a client, which connects to such a server. It is built on
[gorilla/websocket](https://github.com/gorilla/websocket).

## Purpose

Programs that need to tell each other about events, such as a server that
tells its clients about a change, or a background program that sends
progress to an interface, need a channel through which one side can send a
message to every listener at once. This library provides that channel over
websockets, which pass through ordinary HTTP servers and proxies.

- **The server** is a set of HTTP handlers. The caller's own HTTP server
  routes a request to one of them with the name of a channel, after it has
  authenticated the request. The handler upgrades the request to a
  websocket and registers the connection on the channel. Each connection
  may publish, subscribe or both, according to the handler that accepted
  it.
- **The client** connects to `ws://host/path/id` or `wss://host/path/id`,
  calls a function for each message that it receives, and sends messages.
  `Pub` connects, sends one message and disconnects.

calmdocs uses it in its sync server, its desktop client and the
[gogui](https://github.com/imclaren/gogui) demonstration.

## When to use it and when not to

Use it when all of the following are true:

- the listeners are connected when a message is sent, or can recover from
  a missed message by other means, such as asking again for the current
  state;
- one process holds every connection to a channel;
- the caller can authenticate requests before it passes them to the
  library.

Do not use it in these cases:

- **Messages that must not be lost.** The server keeps no messages. A
  subscriber that is not connected when a message arrives never receives
  it, and a subscriber that falls behind is disconnected (see
  [Limitations](#limitations)).
- **Several server processes behind a load balancer.** Channels exist only
  in the memory of one server, so connections to different processes do
  not hear each other.
- **Binary messages.** The server passes every message on as a text
  message.

## Installation

    go get github.com/imclaren/pubsub

The module declares Go 1.20. It depends on `github.com/gorilla/websocket`
and, in its tests, on `github.com/gorilla/mux`.

## Usage

The following program runs a server with one channel for each number in the
path `/ws/{id}`. A subscriber connects to channel 1, and a publisher sends
a message to that channel, which the server passes to the subscriber. It
prints `hello`.

Because the server keeps no messages, a message reaches only the
subscribers that are connected when it arrives. The publisher therefore
sends again until the subscriber has received the message.

```go
ctx, cancel := context.WithCancel(context.Background())
defer cancel()

const subToken, pubToken = "subscriber-token", "publisher-token"

// The server authenticates each connection and decides whether it may
// publish, subscribe or both.
server := pubsub.NewServer(ctx)
r := mux.NewRouter()
r.HandleFunc("/ws/{id:[0-9]+}", func(w http.ResponseWriter, r *http.Request) {
	channel := mux.Vars(r)["id"]
	switch strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ") {
	case subToken:
		server.HandleSub(channel, w, r)
	case pubToken:
		server.HandlePub(channel, w, r)
	default:
		http.Error(w, "Forbidden.", http.StatusForbidden)
	}
})
httpServer := httptest.NewServer(r)
defer httpServer.Close()
host := strings.TrimPrefix(httpServer.URL, "http://")

// The subscriber passes the first message that it receives to received.
received := make(chan string, 1)
subscriber := pubsub.NewClientWithBearerToken(host, subToken, false, "/ws", "1")
go subscriber.Start(ctx, func(message []byte) error {
	select {
	case received <- string(message):
	default:
	}
	return nil
})

// The publisher connects, sends one message and disconnects, each time
// that it is called.
for {
	err := pubsub.PubWithBearerToken(ctx, host, pubToken, false, "/ws", "1", []byte("hello"))
	if err != nil {
		log.Fatal(err)
	}
	select {
	case message := <-received:
		fmt.Println(message)
		return
	case <-time.After(50 * time.Millisecond):
	}
}
```

The program is kept in the repository as the Go example in
`example_test.go`, which `go test` runs and checks.

### The server

`NewServer(ctx)` returns a server with the default settings. Cancelling
`ctx` closes every connection, and the server then refuses new ones.
`NewServerWithSettings` sets the following values, whose defaults are
given.

| Setting | Default | Meaning |
| --- | --- | --- |
| `writeWait` | 10 seconds | The time allowed to write a message to a connection. |
| `pongWait` | 60 seconds | The time allowed to receive the next pong. |
| `pingPeriod` | 54 seconds | The interval between pings, which must be shorter than `pongWait`. |
| `maxMessageSize` | 2 MB | The largest message that the server accepts from a connection. |

There are three handlers, and each has two variants. Each handler returns
when its connection closes.

| Handler | The connection may |
| --- | --- |
| `HandlePubSub` | publish and subscribe |
| `HandlePub` | publish only |
| `HandleSub` | subscribe only |

- The `WithHeader` variants, such as `HandlePubSubWithHeader`, add the
  given headers to the response that upgrades the connection.
- The `WithHeaderAndLimits` variants, such as
  `HandlePubSubWithHeaderAndLimits`, also take two limits. `storeLimit` caps
  the number of connections to the channel, and the handler returns
  `ErrStoreLimitExceeded` when the channel is full. A limit of 2 admits 2
  connections. The handler has already upgraded a refused connection, so
  it sends the client the close code 1013 (try again later) and closes the
  connection. `broadcastLimit` is the
  shortest interval allowed between two messages that a connection
  publishes. A connection that publishes sooner receives the close message
  `BroadcastLimitExceededCloseMessage` and is disconnected. Zero means no
  limit for either value, and zero is the default.

The server ignores messages from a connection that may only subscribe. It
does not authenticate requests, which is the caller's task.

### The client

`NewClient`, `NewClientWithBearerToken` and `NewClientWithHeader` create a
client for `path/id` on `host`, using `wss` when `isSecure` is true. The
bearer token variant sends an `Authorization: Bearer` header.

- `Start(ctx, messageFunc)` connects, calls `messageFunc` for each message
  that arrives, and sends a ping every `PingPeriod`. It returns when `ctx`
  is cancelled, when the connection fails, or when `messageFunc` returns an
  error. It does not reconnect, so a caller that needs a lasting
  connection calls `Start` again in a loop.
- `WriteMessage`, `WriteTextMessage`, `WriteJSON` and `WriteMessageSlice`
  send messages. `WriteMessageSlice` sends a list of byte slices as one
  text message, separated by newlines. `ReadMessage` reads one message.
- `Pub`, `PubWithBearerToken` and `PubWithHeader` connect, send one text
  message, send a close message, wait for `CloseGracePeriod` and
  disconnect.
- `AllowInsecureConnections` makes the client accept a server whose TLS
  certificate cannot be verified, such as one that is self-signed. It
  changes only that client's dialer.

The client's exported fields `WriteWait`, `PongWait`, `PingPeriod`,
`MaxMessageSize` and `CloseGracePeriod` have the same defaults as the
server, and a `CloseGracePeriod` of 100 ms. `Dialer` is the
`websocket.Dialer` that the client uses. Each new client has its own copy
of gorilla's `websocket.DefaultDialer`, so a change to one client's
`Dialer` does not affect other clients. A caller may replace it.

A write or a read on a client whose first connection attempt failed
returns `ErrNotConnected`.

When a connection is refused, the error is a `*DialError`, which holds the
HTTP status code (or 0 if no response arrived) and the value of the
`X-Reject-Reason` header, which the calmdocs sync server sets to classify
authentication failures, such as `jwt-expired`. `errors.Is(err,
pubsub.ErrUnauthorized)` is true when the status is 401.

## Testing

Run every test with the following command.

    go test ./...

The tests start their servers on free ports chosen by the system. The
following commands also pass.

    go test -race ./...
    go vet ./...

## Limitations

- **Messages are not stored.** A subscriber receives only the messages that
  arrive while it is connected.
- **A slow subscriber is disconnected.** Each connection has a queue of 256
  messages. When a message arrives for a connection whose queue is full,
  the server closes that connection.
- **A connection that publishes and subscribes receives its own
  messages.** The server sends each message to every subscriber on the
  channel, including its sender.
- **Every message is passed on as a text message.** A binary message
  arrives at subscribers as a text message with the same bytes.
- **Each call to `Pub` takes at least `CloseGracePeriod`.** It waits for
  that period, 100 ms by default, after it sends the close message.
- **Cross-origin browser connections are refused.** The server uses
  gorilla's default origin check, which refuses a request whose `Origin`
  header names a host other than the request's own.

## Licence

The library is released under the MIT licence. The terms are in
[LICENSE](LICENSE).
