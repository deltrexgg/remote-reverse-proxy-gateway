package main

import (
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/joho/godotenv"
)

const (
	clientWaitTimeout = 10 * time.Second
	requestTimeout    = 30 * time.Second
	writeWait         = 5 * time.Second
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

var (
	clientMu    sync.RWMutex
	client      *websocket.Conn
	clientReady = make(chan struct{})

	writeMu sync.Mutex

	pendingMu sync.Mutex
	pending   = make(map[string]chan ProxyResponse)
)

type ProxyRequest struct {
	RequestID string              `json:"request_id"`
	Domain    string              `json:"domain"`
	Method    string              `json:"method"`
	Path      string              `json:"path"`
	Headers   map[string][]string `json:"headers"`
	Body      []byte              `json:"body"`
}

type ProxyResponse struct {
	RequestID string              `json:"request_id"`
	Status    int                 `json:"status"`
	Headers   map[string][]string `json:"headers"`
	Body      []byte              `json:"body"`
}

func setClient(conn *websocket.Conn) {
	clientMu.Lock()
	defer clientMu.Unlock()

	if client != nil {
		_ = client.Close()
	}

	client = conn
	clientReady = make(chan struct{})
	close(clientReady)
}

func clearClient(conn *websocket.Conn) {
	clientMu.Lock()
	defer clientMu.Unlock()

	if client == conn {
		client = nil
		clientReady = make(chan struct{})
	}
}

func getClient() *websocket.Conn {
	clientMu.RLock()
	defer clientMu.RUnlock()

	return client
}

func waitForClient(timeout time.Duration) *websocket.Conn {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()

	for {
		conn := getClient()

		if conn != nil {
			return conn
		}

		clientMu.RLock()
		ready := clientReady
		clientMu.RUnlock()

		select {
		case <-ready:
		case <-deadline.C:
			return nil
		}
	}
}

func failPendingRequests() {
	pendingMu.Lock()
	defer pendingMu.Unlock()

	for requestID, ch := range pending {
		delete(pending, requestID)

		ch <- ProxyResponse{
			RequestID: requestID,
			Status:    http.StatusBadGateway,
			Headers: map[string][]string{
				"Content-Type": {"text/plain; charset=utf-8"},
			},
			Body: []byte("Gateway connection lost"),
		}
	}
}

func sendRequest(conn *websocket.Conn, request ProxyRequest) error {
	writeMu.Lock()
	defer writeMu.Unlock()

	if err := conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
		return err
	}

	return conn.WriteJSON(request)
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	// authKey := r.Header.Get("auth_key")

	// log.Println("Auth Key : ",authKey)

	// if authKey == "" || authKey != os.Getenv("AUTH_KEY") {
	// 	http.Error(w, "Unauthorized", http.StatusUnauthorized)
	// 	return
	// }

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("WebSocket upgrade error:", err)
		return
	}

	setClient(conn)

	log.Println("Client connected")

	defer func() {
		clearClient(conn)
		_ = conn.Close()

		failPendingRequests()

		log.Println("Client disconnected")
	}()

	for {
		var response ProxyResponse

		if err := conn.SetReadDeadline(time.Now().Add(60 * time.Second)); err != nil {
			log.Println("Failed to set read deadline:", err)
			return
		}

		conn.SetPongHandler(func(string) error {
			return conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		})

		err := conn.ReadJSON(&response)

		if err != nil {
			log.Println("WebSocket read error:", err)
			return
		}

		pendingMu.Lock()

		responseChannel, exists := pending[response.RequestID]

		if exists {
			delete(pending, response.RequestID)
		}

		pendingMu.Unlock()

		if exists {
			responseChannel <- response
		} else {
			log.Println("No pending request for:", response.RequestID)
		}
	}
}

func httpHandler(w http.ResponseWriter, r *http.Request) {
	conn := waitForClient(clientWaitTimeout)

	if conn == nil {
		http.Error(
			w,
			"No gateway client connected",
			http.StatusServiceUnavailable,
		)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(
			w,
			"Failed to read request body",
			http.StatusBadRequest,
		)
		return
	}

	reqID := uuid.NewString()

	responseChannel := make(chan ProxyResponse, 1)

	pendingMu.Lock()
	pending[reqID] = responseChannel
	pendingMu.Unlock()

	request := ProxyRequest{
		RequestID: reqID,
		Domain:    r.Host,
		Method:    r.Method,
		Path:      r.URL.RequestURI(),
		Headers:   r.Header,
		Body:      body,
	}

	if err := sendRequest(conn, request); err != nil {
		pendingMu.Lock()
		delete(pending, reqID)
		pendingMu.Unlock()

		clearClient(conn)
		_ = conn.Close()

		http.Error(
			w,
			"Failed to send request to gateway client",
			http.StatusBadGateway,
		)
		return
	}

	log.Println("Request sent:", reqID)

	timer := time.NewTimer(requestTimeout)
	defer timer.Stop()

	select {
	case response := <-responseChannel:
		for key, values := range response.Headers {
			for _, value := range values {
				w.Header().Add(key, value)
			}
		}

		w.WriteHeader(response.Status)

		if _, err := w.Write(response.Body); err != nil {
			log.Println("Failed to write response:", err)
		}

	case <-timer.C:
		pendingMu.Lock()
		delete(pending, reqID)
		pendingMu.Unlock()

		http.Error(
			w,
			"Gateway timeout",
			http.StatusGatewayTimeout,
		)
	}
}

func main() {
	_ = godotenv.Load()

	if os.Getenv("AUTH_KEY") == "" {
		log.Fatal("AUTH_KEY is not configured")
	}

	port := os.Getenv("PORT")

	if port == "" {
		port = "8080"
	}

	http.HandleFunc("/web-socket-proxy", wsHandler)
	http.HandleFunc("/", httpHandler)

	log.Println("Server running on :" + port)

	log.Fatal(http.ListenAndServe(":"+port, nil))
}