package main

import (
	"bytes"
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
	webSocketPath      = "/web-socket-proxy"
	pingInterval       = 30 * time.Second
	pongWait           = 60 * time.Second
	writeWait          = 10 * time.Second
	connectTimeout     = 15 * time.Second
	initialRetry       = 2 * time.Second
	maxRetry           = 30 * time.Second
	httpRequestTimeout = 60 * time.Second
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

var writeMu sync.Mutex

func sendResponse(conn *websocket.Conn, response ProxyResponse) error {
	writeMu.Lock()
	defer writeMu.Unlock()

	if err := conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
		return err
	}

	return conn.WriteJSON(response)
}

func sendErrorResponse(
	conn *websocket.Conn,
	requestID string,
	status int,
	message string,
) {
	response := ProxyResponse{
		RequestID: requestID,
		Status:    status,
		Headers: map[string][]string{
			"Content-Type": {"text/plain"},
		},
		Body: []byte(message),
	}

	if err := sendResponse(conn, response); err != nil {
		log.Println("WebSocket write error:", err)
	}
}

func handleRequest(
	conn *websocket.Conn,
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

	var redirectURL string

	for _, app := range c.AppRedirect {
		if app.Domain == request.Domain {
			redirectURL = app.RedirectUrl
			break
		}
	}

	if redirectURL == "" {
		log.Println("No redirect configured for:", request.Domain)

		sendErrorResponse(
			conn,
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
			conn,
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
			conn,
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
			conn,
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

	if err := sendResponse(conn, response); err != nil {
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
	reqHeader.Set("auth_key", c.AuthKey)

	url := "wss://" + strings.TrimRight(c.SocketUrl, "/") + webSocketPath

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
		return conn.SetReadDeadline(time.Now().Add(pongWait))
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

	done := make(chan struct{})

	go pingLoop(conn, done)

	defer close(done)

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

		go handleRequest(
			conn,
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

	if c.SocketUrl == "" {
		log.Fatal("socket_url is empty")
	}

	log.Printf("Configuration: %+v\n", c)

	httpClient := &http.Client{
		Timeout: httpRequestTimeout,
	}

	retryDelay := initialRetry

	for {
		log.Println("Connecting to Go App 1...")

		conn, err := connect(c)

		if err != nil {
			log.Println("Connection failed:", err)
			log.Println("Retrying in", retryDelay)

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

		writeMu.Lock()
		conn.WriteControl(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(
				websocket.CloseNormalClosure,
				"",
			),
			time.Now().Add(writeWait),
		)
		writeMu.Unlock()

		conn.Close()

		log.Println("Disconnected from Go App 1")
		log.Println("Reconnecting in", retryDelay)

		time.Sleep(retryDelay)
	}
}