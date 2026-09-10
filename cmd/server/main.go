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
	//"gopkg.in/yaml.v3"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

var (
	clientMu sync.Mutex
	client   *websocket.Conn

	writeMu sync.Mutex

	pendingMu sync.Mutex
	pending   = make(map[string]chan ProxyResponse)

	config Configuration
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

type Configuration struct {
	AuthKey string `yaml:"auth_key"`
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	// authKey := r.Header.Get("auth_key")

	// if authKey != "js5d8t197nyco358c8qty4wkiythge5" {
	// 	http.Error(w, "Unauthorized", http.StatusUnauthorized)
	// 	return
	// }

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("Upgrade error:", err)
		return
	}

	clientMu.Lock()

	if client != nil {
		client.Close()
	}

	client = conn

	clientMu.Unlock()

	log.Println("Client connected")

	defer func() {
		clientMu.Lock()

		if client == conn {
			client = nil
		}

		clientMu.Unlock()

		conn.Close()

		log.Println("Client disconnected")
	}()

	for {
		var response ProxyResponse

		err := conn.ReadJSON(&response)
		if err != nil {
			log.Println("WebSocket read error:", err)
			return
		}

		log.Println("Response received:", response.RequestID)
		log.Println("Status:", response.Status)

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
	clientMu.Lock()
	conn := client
	clientMu.Unlock()

	if conn == nil {
		http.Error(
			w,
			"No client connected",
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

	writeMu.Lock()
	err = conn.WriteJSON(request)
	writeMu.Unlock()

	if err != nil {
		pendingMu.Lock()
		delete(pending, reqID)
		pendingMu.Unlock()

		http.Error(
			w,
			"Failed to send request",
			http.StatusBadGateway,
		)
		return
	}

	log.Println("Request sent:", reqID)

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

	case <-time.After(30 * time.Second):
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

	// f, err := os.ReadFile("server.yaml")
	// if err != nil {
	// 	log.Fatal(err)
	// }

	// if err := yaml.Unmarshal(f, &config); err != nil {
	// 	log.Fatal(err)
	// }

	port := os.Getenv("PORT")

	if port == "" {
		port = "8080"
	}

	http.HandleFunc("/web-socket-proxy", wsHandler)
	http.HandleFunc("/", httpHandler)

	log.Println("Server running on :" + port)

	log.Fatal(http.ListenAndServe(":"+port, nil))
}