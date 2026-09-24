package main

import (
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"text/template"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/joho/godotenv"
)

const (
	clientWaitTimeout = 10 * time.Second
	requestTimeout    = 2 * time.Minute
	writeWait         = 5 * time.Second
)

var badGatewayTemplate *template.Template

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

	if client != nil && client != conn {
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

func sendRequest(conn *websocket.Conn, request ProxyRequest) error {
	writeMu.Lock()
	defer writeMu.Unlock()

	if err := conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
		return err
	}

	return conn.WriteJSON(request)
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	authHeader := r.Header.Get("Authorization")

	if !strings.HasPrefix(authHeader, "Bearer ") {
    	http.Error(w, "Missing or invalid authorization header", http.StatusUnauthorized)
    	return
	}

	authKey := strings.TrimPrefix(authHeader, "Bearer ")

	if authKey != os.Getenv("AUTH_KEY") {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("WebSocket upgrade error:", err)
		return
	}

	setClient(conn)

	log.Println("Gateway client connected")

	defer func() {
		clearClient(conn)
		_ = conn.Close()

		// IMPORTANT:
		// Do NOT fail pending requests here.
		// They survive WebSocket reconnection.

		log.Println("Gateway client disconnected")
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

		if err := conn.ReadJSON(&response); err != nil {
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
		w.WriteHeader(http.StatusServiceUnavailable)

		if err := badGatewayTemplate.ExecuteTemplate(
			w,
			"bad_gateway.html",
			nil,
		); err != nil {
			log.Println("Failed to render bad gateway page:", err)
		}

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
		log.Println("Failed to send request:", err)

		// Remove only this request.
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

		log.Println("Gateway request timeout:", reqID)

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

	badGatewayTemplate = template.Must(
		template.ParseFiles("templates/bad_gateway.html"),
	)

	http.HandleFunc("/web-socket-proxy", wsHandler)
	http.HandleFunc("/", httpHandler)

	log.Println("Server running on :" + port)

	log.Fatal(http.ListenAndServe(":"+port, nil))
}