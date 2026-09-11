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
	webSocketPath  = "/web-socket-proxy"
	pingInterval    = 30 * time.Second
	pongWait        = 75 * time.Second
	writeWait       = 10 * time.Second
	connectTimeout  = 15 * time.Second
	initialRetry    = 2 * time.Second
	maxRetry        = 30 * time.Second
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

func copyRequestHeaders(
	dst *http.Request,
	src map[string][]string,
) {
	for key, values := range src {
		if isHopByHopHeader(key) {
			continue
		}

		for _, value := range values {
			dst.Header.Add(key, value)
		}
	}
}

func cleanResponseHeaders(
	headers http.Header,
) map[string][]string {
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

func sendResponse(
	conn *websocket.Conn,
	response ProxyResponse,
) error {
	writeMu.Lock()
	defer writeMu.Unlock()

	if err := conn.SetWriteDeadline(
		time.Now().Add(writeWait),
	); err != nil {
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
			"Content-Type": {"text/plain; charset=utf-8"},
		},
		Body: []byte(message),
	}

	if err := sendResponse(conn, response); err != nil {
		log.Println(
			"WebSocket write error:",
			err,
		)
	}
}

func findRedirectURL(
	domain string,
	config Configuration,
) string {
	for _, app := range config.AppRedirect {
		if strings.EqualFold(
			strings.TrimSpace(app.Domain),
			strings.TrimSpace(domain),
		) {
			return strings.TrimSpace(
				app.RedirectUrl,
			)
		}
	}

	return ""
}

func buildTargetURL(
	redirectURL string,
	path string,
) string {
	redirectURL = strings.TrimRight(
		redirectURL,
		"/",
	)

	path = "/" + strings.TrimLeft(
		path,
		"/",
	)

	return redirectURL + path
}

func handleRequest(
	conn *websocket.Conn,
	request ProxyRequest,
	config Configuration,
	httpClient *http.Client,
) {
	log.Println("----------------------------")
	log.Println("Received request")
	log.Println("Request ID:", request.RequestID)
	log.Println("Domain:", request.Domain)
	log.Println("Method:", request.Method)
	log.Println("Path:", request.Path)

	redirectURL := findRedirectURL(
		request.Domain,
		config,
	)

	if redirectURL == "" {
		log.Println(
			"No redirect configured for:",
			request.Domain,
		)

		sendErrorResponse(
			conn,
			request.RequestID,
			http.StatusBadGateway,
			"No application configured for domain",
		)

		return
	}

	targetURL := buildTargetURL(
		redirectURL,
		request.Path,
	)

	log.Println(
		"Forwarding to:",
		targetURL,
	)

	req, err := http.NewRequest(
		request.Method,
		targetURL,
		bytes.NewReader(request.Body),
	)

	if err != nil {
		log.Println(
			"Failed to create request:",
			err,
		)

		sendErrorResponse(
			conn,
			request.RequestID,
			http.StatusBadGateway,
			err.Error(),
		)

		return
	}

	copyRequestHeaders(
		req,
		request.Headers,
	)

	resp, err := httpClient.Do(req)

	if err != nil {
		log.Println(
			"Internal request error:",
			err,
		)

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
		log.Println(
			"Failed to read response:",
			err,
		)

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
		Headers: cleanResponseHeaders(
			resp.Header,
		),
		Body: body,
	}

	if err := sendResponse(
		conn,
		response,
	); err != nil {
		log.Println(
			"Failed to send response:",
			err,
		)

		return
	}

	log.Println(
		"Response sent:",
		request.RequestID,
		resp.StatusCode,
		len(body),
		"bytes",
	)
}

func connect(
	config Configuration,
) (*websocket.Conn, error) {
	dialer := websocket.Dialer{
		HandshakeTimeout: connectTimeout,
	}

	headers := http.Header{}

	headers.Set(
		"auth_key",
		config.AuthKey,
	)

	url := "wss://" +
		strings.TrimRight(
			config.SocketUrl,
			"/",
		) +
		webSocketPath

	log.Println(
		"Connecting to:",
		url,
	)

	conn, resp, err := dialer.Dial(
		url,
		headers,
	)

	if err != nil {
		if resp != nil {
			log.Println(
				"HTTP status:",
				resp.Status,
			)
		}

		return nil, err
	}

	return conn, nil
}

func configureConnection(
	conn *websocket.Conn,
) {
	_ = conn.SetReadDeadline(
		time.Now().Add(pongWait),
	)

	conn.SetPongHandler(
		func(string) error {
			return conn.SetReadDeadline(
				time.Now().Add(pongWait),
			)
		},
	)
}

func pingLoop(
	conn *websocket.Conn,
	done <-chan struct{},
) {
	ticker := time.NewTicker(
		pingInterval,
	)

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
				log.Println(
					"Ping failed:",
					err,
				)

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
	config Configuration,
	httpClient *http.Client,
) {
	configureConnection(conn)

	done := make(chan struct{})

	go pingLoop(
		conn,
		done,
	)

	defer func() {
		close(done)
		_ = conn.Close()
	}()

	for {
		var request ProxyRequest

		if err := conn.SetReadDeadline(
			time.Now().Add(pongWait),
		); err != nil {
			log.Println(
				"Failed to set read deadline:",
				err,
			)

			return
		}

		err := conn.ReadJSON(&request)

		if err != nil {
			log.Println(
				"Connection closed:",
				err,
			)

			return
		}

		go handleRequest(
			conn,
			request,
			config,
			httpClient,
		)
	}
}

func loadConfiguration() Configuration {
	f, err := os.ReadFile(
		"client.yaml",
	)

	if err != nil {
		log.Fatal(err)
	}

	var config Configuration

	if err := yaml.Unmarshal(
		f,
		&config,
	); err != nil {
		log.Fatal(err)
	}

	config.SocketUrl = strings.TrimSpace(
		config.SocketUrl,
	)

	config.AuthKey = strings.TrimSpace(
		config.AuthKey,
	)

	if config.SocketUrl == "" {
		log.Fatal(
			"socket_url is empty",
		)
	}

	if config.AuthKey == "" {
		log.Fatal(
			"auth_key is empty",
		)
	}

	if len(config.AppRedirect) == 0 {
		log.Fatal(
			"app_redirect is empty",
		)
	}

	return config
}

func main() {
	config := loadConfiguration()

	log.Println(
		"Loaded",
		len(config.AppRedirect),
		"application redirects",
	)

	httpClient := &http.Client{}

	retryDelay := initialRetry

	for {
		log.Println(
			"Connecting to Go App 1...",
		)

		conn, err := connect(config)

		if err != nil {
			log.Println(
				"Connection failed:",
				err,
			)

			log.Println(
				"Retrying in:",
				retryDelay,
			)

			time.Sleep(retryDelay)

			retryDelay *= 2

			if retryDelay > maxRetry {
				retryDelay = maxRetry
			}

			continue
		}

		log.Println(
			"Connected to Go App 1",
		)

		retryDelay = initialRetry

		runConnection(
			conn,
			config,
			httpClient,
		)

		log.Println(
			"Disconnected from Go App 1",
		)

		log.Println(
			"Reconnecting in:",
			retryDelay,
		)

		time.Sleep(retryDelay)
	}
}