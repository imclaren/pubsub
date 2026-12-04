package pubsub_test

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/gorilla/mux"
	"github.com/imclaren/pubsub"
)

func Example() {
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
	// Output: hello
}
