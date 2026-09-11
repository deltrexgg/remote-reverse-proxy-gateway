package main

import (
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/joho/godotenv"
)

const (
	webSocketPath       = "/web-socket-proxy"
	connectionWait      = 10 * time.Second
	requestTimeout      = 30 * time.Second
	writeWait           = 10 * time.Second
	readWait            = 75 * time.Second
	maxSafeRetries      = 2
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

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

type pendingRequest struct {
	response chan proxyResult
	conn     *websocket.Conn
}

type proxyResult struct {
	response ProxyResponse
	err      error
}

var (
	clientMu sync.Mutex
	client   *websocket.Conn

	clientReady = make(chan struct{})

	writeMu sync.Mutex

	pendingMu sync.Mutex
	pending   = make(map[string]pendingRequest)
)

func isHopByHopHeader(header string) bool {
	switch strings.ToLower(header) {
	case "connection",
		"keep-alive",
		"proxy-authenticate",
		"proxy-authorization",
		"proxy-connection",
		"te",
		"trailer",
		"transfer-encoding",
		"upgrade":
		return true
	}

	return false
}

func cleanRequestHeaders(headers http.Header) map[string][]string {
	result := make(map[string][]string)

	for key, values := range headers {
		if isHopByHopHeader(key) {
			continue
		}

		result[key] = append([]string(nil), values...)
	}

	return result
}

func cleanResponseHeaders(headers http.Header) map[string][]string {
	result := make(map[string][]string)

	for key, values := range headers {
		if isHopByHopHeader(key) {
			continue
		}

		if strings.EqualFold(key, "Content-Length") {
			continue
		}

		result[key] = append([]string(nil), values...)
	}

	return result
}

func setClient(conn *websocket.Conn) {
	clientMu.Lock()

	oldClient := client

	client = conn
	clientReady = make(chan struct{})
	close(clientReady)

	clientMu.Unlock()

	if oldClient != nil && oldClient != conn {
		failPendingForConnection(
			oldClient,
			"WebSocket connection replaced",
		)

		_ = oldClient.Close()
	}
}

func clearClient(conn *websocket.Conn) {
	clientMu.Lock()

	if client == conn {
		client = nil
		clientReady = make(chan struct{})
	}

	clientMu.Unlock()

	failPendingForConnection(
		conn,
		"WebSocket connection closed",
	)
}

func getClient(timeout time.Duration) (*websocket.Conn, bool) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		clientMu.Lock()

		conn := client
		ready := clientReady

		clientMu.Unlock()

		if conn != nil {
			return conn, true
		}

		select {
		case <-ready:
		case <-timer.C:
			return nil, false
		}
	}
}

func addPending(
	requestID string,
	conn *websocket.Conn,
) chan proxyResult {
	ch := make(chan proxyResult, 1)

	pendingMu.Lock()

	pending[requestID] = pendingRequest{
		response: ch,
		conn:     conn,
	}

	pendingMu.Unlock()

	return ch
}

func removePending(requestID string) {
	pendingMu.Lock()
	delete(pending, requestID)
	pendingMu.Unlock()
}

func failPendingForConnection(
	conn *websocket.Conn,
	message string,
) {
	pendingMu.Lock()

	var requests []pendingRequest

	for requestID, request := range pending {
		if request.conn == conn {
			delete(pending, requestID)
			requests = append(requests, request)
		}
	}

	pendingMu.Unlock()

	for _, request := range requests {
		select {
		case request.response <- proxyResult{
			err: &proxyError{message},
		}:
		default:
		}
	}
}

type proxyError struct {
	message string
}

func (e *proxyError) Error() string {
	return e.message
}

func sendRequest(
	conn *websocket.Conn,
	request ProxyRequest,
) error {
	writeMu.Lock()
	defer writeMu.Unlock()

	if err := conn.SetWriteDeadline(
		time.Now().Add(writeWait),
	); err != nil {
		return err
	}

	return conn.WriteJSON(request)
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	authKey := r.Header.Get("auth_key")

	if authKey == "" || authKey != os.Getenv("AUTH_KEY") {
		http.Error(
			w,
			"Unauthorized",
			http.StatusUnauthorized,
		)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("Upgrade error:", err)
		return
	}

	conn.SetReadDeadline(time.Now().Add(readWait))

	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(
			time.Now().Add(readWait),
		)
	})

	setClient(conn)

	log.Println("Client connected")

	defer func() {
		clearClient(conn)

		_ = conn.Close()

		log.Println("Client disconnected")
	}()

	for {
		var response ProxyResponse

		if err := conn.SetReadDeadline(
			time.Now().Add(readWait),
		); err != nil {
			log.Println("Failed to set read deadline:", err)
			return
		}

		err := conn.ReadJSON(&response)

		if err != nil {
			log.Println("WebSocket read error:", err)
			return
		}

		pendingMu.Lock()

		request, exists := pending[response.RequestID]

		if exists {
			delete(pending, response.RequestID)
		}

		pendingMu.Unlock()

		if !exists {
			log.Println(
				"No pending request for:",
				response.RequestID,
			)
			continue
		}

		select {
		case request.response <- proxyResult{
			response: response,
		}:
		default:
			log.Println(
				"Response channel unavailable:",
				response.RequestID,
			)
		}
	}
}

func isSafeRetryMethod(method string) bool {
	switch strings.ToUpper(method) {
	case http.MethodGet,
		http.MethodHead,
		http.MethodOptions,
		http.MethodTrace:
		return true
	}

	return false
}

func executeProxyRequest(
	r *http.Request,
	body []byte,
	requestID string,
) (ProxyResponse, error) {
	request := ProxyRequest{
		RequestID: requestID,
		Domain:    r.Host,
		Method:    r.Method,
		Path:      r.URL.RequestURI(),
		Headers:   cleanRequestHeaders(r.Header),
		Body:      body,
	}

	attempts := 1

	if isSafeRetryMethod(r.Method) {
		attempts += maxSafeRetries
	}

	var lastErr error

	for attempt := 0; attempt < attempts; attempt++ {
		conn, ok := getClient(connectionWait)

		if !ok {
			lastErr = &proxyError{
				"Gateway client is not connected",
			}

			continue
		}

		responseChannel := addPending(
			requestID,
			conn,
		)

		err := sendRequest(
			conn,
			request,
		)

		if err != nil {
			removePending(requestID)

			lastErr = err

			if isSafeRetryMethod(r.Method) {
				_ = conn.Close()
				time.Sleep(100 * time.Millisecond)
				continue
			}

			return ProxyResponse{}, err
		}

		log.Println(
			"Request sent:",
			requestID,
			"attempt:",
			attempt+1,
		)

		timer := time.NewTimer(requestTimeout)

		select {
		case result := <-responseChannel:
			if timer.Stop() {
				<-timer.C
			}

			if result.err != nil {
				lastErr = result.err

				if isSafeRetryMethod(r.Method) {
					time.Sleep(100 * time.Millisecond)
					continue
				}

				return ProxyResponse{}, result.err
			}

			return result.response, nil

		case <-timer.C:
			removePending(requestID)

			lastErr = &proxyError{
				"Gateway request timeout",
			}

			if isSafeRetryMethod(r.Method) {
				continue
			}

			return ProxyResponse{}, lastErr
		}
	}

	return ProxyResponse{}, lastErr
}

func httpHandler(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)

	if err != nil {
		http.Error(
			w,
			"Failed to read request body",
			http.StatusBadRequest,
		)
		return
	}

	requestID := uuid.NewString()

	log.Println("----------------------------")
	log.Println("Incoming HTTP request")
	log.Println("Request ID:", requestID)
	log.Println("Host:", r.Host)
	log.Println("Method:", r.Method)
	log.Println("Path:", r.URL.RequestURI())

	response, err := executeProxyRequest(
		r,
		body,
		requestID,
	)

	if err != nil {
		log.Println(
			"Proxy request failed:",
			requestID,
			err,
		)

		status := http.StatusBadGateway

		if strings.Contains(
			strings.ToLower(err.Error()),
			"timeout",
		) {
			status = http.StatusGatewayTimeout
		}

		http.Error(
			w,
			err.Error(),
			status,
		)

		return
	}

	for key, values := range response.Headers {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}

	w.WriteHeader(response.Status)

	if _, err := w.Write(response.Body); err != nil {
		log.Println(
			"Failed to write response:",
			err,
		)
	}

	log.Println(
		"HTTP response completed:",
		requestID,
		response.Status,
	)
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

	http.HandleFunc(webSocketPath, wsHandler)
	http.HandleFunc("/", httpHandler)

	log.Println("Server running on :" + port)

	server := &http.Server{
		Addr:              ":" + port,
		ReadHeaderTimeout: 15 * time.Second,
		ReadTimeout:       0,
		WriteTimeout:      0,
		IdleTimeout:       120 * time.Second,
	}

	log.Fatal(server.ListenAndServe())
}