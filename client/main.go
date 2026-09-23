package main

import (
	"bytes"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"gopkg.in/yaml.v3"
)

const (
	webSocketPath = "/web-socket-proxy"

	pingInterval = 10 * time.Second
	pongWait     = 20 * time.Second
	writeWait    = 5 * time.Second

	connectTimeout = 10 * time.Second

	initialRetry = 1 * time.Second
	maxRetry     = 5 * time.Second

	httpRequestTimeout = 0

	responseRetryInterval = 500 * time.Millisecond
	responseRetryTimeout  = 2 * time.Minute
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

type AppRedirect struct {
	Domain      string `yaml:"domain"`
	RedirectUrl string `yaml:"redirect_url"`
}

type Configuration struct {
	SocketUrl   string        `yaml:"socket_url"`
	AuthKey     string        `yaml:"auth_key"`
	AppRedirect []AppRedirect `yaml:"app_redirect"`
}

var (
	writeMu sync.Mutex

	connMu      sync.RWMutex
	currentConn *websocket.Conn
)

func setCurrentConn(conn *websocket.Conn) {
	connMu.Lock()
	defer connMu.Unlock()

	currentConn = conn
}

func getCurrentConn() *websocket.Conn {
	connMu.RLock()
	defer connMu.RUnlock()

	return currentConn
}

func clearCurrentConn(conn *websocket.Conn) {
	connMu.Lock()
	defer connMu.Unlock()

	if currentConn == conn {
		currentConn = nil
	}
}

func sendResponse(conn *websocket.Conn, response ProxyResponse) error {
	writeMu.Lock()
	defer writeMu.Unlock()

	if err := conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
		return err
	}

	return conn.WriteJSON(response)
}

// This is the important part.
//
// If the WebSocket disconnects while the application is still
// generating the response, this waits for the WebSocket to reconnect
// and then sends the response through the NEW connection.
func sendResponseWithRetry(response ProxyResponse) error {
	deadline := time.Now().Add(responseRetryTimeout)

	for time.Now().Before(deadline) {
		conn := getCurrentConn()

		if conn == nil {
			time.Sleep(responseRetryInterval)
			continue
		}

		err := sendResponse(conn, response)

		if err == nil {
			return nil
		}

		log.Println("Response send failed:", err)

		clearCurrentConn(conn)
		_ = conn.Close()

		time.Sleep(responseRetryInterval)
	}

	return errors.New("timed out waiting for WebSocket reconnection")
}

func sendErrorResponse(
	requestID string,
	status int,
	message string,
) {
	response := ProxyResponse{
		RequestID: requestID,
		Status:    status,
		Headers: map[string][]string{
			"Content-Type": {"text/plain; charset=utf-8"},
		},
		Body: []byte(message),
	}

	if err := sendResponseWithRetry(response); err != nil {
		log.Println("Failed to send error response:", err)
	}
}

func findRedirect(c Configuration, domain string) string {
	for _, app := range c.AppRedirect {
		if app.Domain == domain {
			return app.RedirectUrl
		}
	}

	return ""
}

func handleRequest(
	request ProxyRequest,
	c Configuration,
	httpClient *http.Client,
) {
	log.Println("----------------------------")
	log.Println("Received request")
	log.Println("Request ID:", request.RequestID)
	log.Println("Domain:", request.Domain)
	log.Println("Method:", request.Method)
	log.Println("Path:", request.Path)

	redirectURL := findRedirect(c, request.Domain)

	if redirectURL == "" {
		log.Println("No redirect configured for:", request.Domain)

		sendErrorResponse(
			request.RequestID,
			http.StatusBadGateway,
			"No application configured for domain",
		)

		return
	}

	targetURL := strings.TrimRight(redirectURL, "/") + "/" +
		strings.TrimLeft(request.Path, "/")

	log.Println("Forwarding to:", targetURL)

	req, err := http.NewRequest(
		request.Method,
		targetURL,
		bytes.NewReader(request.Body),
	)

	if err != nil {
		log.Println("Failed to create request:", err)

		sendErrorResponse(
			request.RequestID,
			http.StatusBadGateway,
			err.Error(),
		)

		return
	}

	for key, values := range request.Headers {
		for _, value := range values {
			req.Header.Add(key, value)
		}
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		log.Println("Internal request error:", err)

		sendErrorResponse(
			request.RequestID,
			http.StatusBadGateway,
			err.Error(),
		)

		return
	}

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		log.Println("Failed to read response:", err)

		sendErrorResponse(
			request.RequestID,
			http.StatusBadGateway,
			err.Error(),
		)

		return
	}

	response := ProxyResponse{
		RequestID: request.RequestID,
		Status:    resp.StatusCode,
		Headers:   resp.Header,
		Body:      body,
	}

	if err := sendResponseWithRetry(response); err != nil {
		log.Println("Failed to send response:", err)
		return
	}

	log.Println("Response sent:", resp.StatusCode)
}

func connect(c Configuration) (*websocket.Conn, error) {
	dialer := websocket.Dialer{
		HandshakeTimeout: connectTimeout,
	}

	reqHeader := http.Header{}

	reqHeader.Set("Authorization", "Bearer "+c.AuthKey)

	url := "wss://" +
		strings.TrimRight(c.SocketUrl, "/") +
		webSocketPath

	log.Println("Connecting to:", url)

	conn, resp, err := dialer.Dial(url, reqHeader)

	if err != nil {
		if resp != nil {
			log.Println("HTTP status:", resp.Status)
		}

		return nil, err
	}

	return conn, nil
}

func configureConnection(conn *websocket.Conn) {
	conn.SetReadDeadline(time.Now().Add(pongWait))

	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(
			time.Now().Add(pongWait),
		)
	})
}

func pingLoop(conn *websocket.Conn, done chan struct{}) {
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:

			writeMu.Lock()

			err := conn.SetWriteDeadline(
				time.Now().Add(writeWait),
			)

			if err == nil {
				err = conn.WriteMessage(
					websocket.PingMessage,
					nil,
				)
			}

			writeMu.Unlock()

			if err != nil {
				log.Println("Ping failed:", err)

				_ = conn.Close()

				return
			}

		case <-done:
			return
		}
	}
}

func runConnection(
	conn *websocket.Conn,
	c Configuration,
	httpClient *http.Client,
) {
	configureConnection(conn)

	setCurrentConn(conn)

	done := make(chan struct{})

	go pingLoop(conn, done)

	defer func() {
		close(done)
		clearCurrentConn(conn)
		_ = conn.Close()
	}()

	for {
		var request ProxyRequest

		if err := conn.SetReadDeadline(
			time.Now().Add(pongWait),
		); err != nil {
			log.Println("Failed to set read deadline:", err)
			return
		}

		err := conn.ReadJSON(&request)

		if err != nil {
			log.Println("Connection closed:", err)
			return
		}

		// IMPORTANT:
		// Do NOT pass conn here.
		//
		// The request can take 40+ seconds.
		// If WebSocket reconnects during that time,
		// the response will use the NEW connection.
		go handleRequest(
			request,
			c,
			httpClient,
		)
	}
}

func main() {
	f, err := os.ReadFile("client.yaml")
	if err != nil {
		log.Fatal(err)
	}

	var c Configuration

	if err := yaml.Unmarshal(f, &c); err != nil {
		log.Fatal(err)
	}

	c.SocketUrl = strings.TrimSpace(c.SocketUrl)
	c.AuthKey = strings.TrimSpace(c.AuthKey)

	if c.SocketUrl == "" {
		log.Fatal("socket_url is empty")
	}

	if c.AuthKey == "" {
		log.Fatal("auth_key is empty")
	}

	if len(c.AppRedirect) == 0 {
		log.Fatal("app_redirect is empty")
	}

	log.Println("Configuration loaded")
	log.Println("Socket URL:", c.SocketUrl)
	log.Println("Configured applications:", len(c.AppRedirect))

	httpClient := &http.Client{
		Timeout: httpRequestTimeout,
	}

	retryDelay := initialRetry

	for {
		log.Println("----------------------------")
		log.Println("Connecting to Go App 1...")

		conn, err := connect(c)

		if err != nil {
			log.Println("Connection failed:", err)
			log.Println("Retrying in:", retryDelay)

			time.Sleep(retryDelay)

			retryDelay *= 2

			if retryDelay > maxRetry {
				retryDelay = maxRetry
			}

			continue
		}

		log.Println("Connected to Go App 1")

		retryDelay = initialRetry

		runConnection(
			conn,
			c,
			httpClient,
		)

		_ = conn.Close()

		log.Println("Disconnected from Go App 1")
		log.Println("Reconnecting in:", retryDelay)

		time.Sleep(retryDelay)
	}
}