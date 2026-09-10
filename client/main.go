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
	SocketUrl	string		  `yaml:"socket_url"`
	AuthKey		string		  `yaml:"auth_key"`
	AppRedirect []AppRedirect `yaml:"app_redirect"`
}

var writeMu sync.Mutex

func sendResponse(conn *websocket.Conn, response ProxyResponse) error {
	writeMu.Lock()
	defer writeMu.Unlock()

	return conn.WriteJSON(response)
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

		response := ProxyResponse{
			RequestID: request.RequestID,
			Status:    http.StatusBadGateway,
			Headers: map[string][]string{
				"Content-Type": {"text/plain"},
			},
			Body: []byte("No application configured for domain"),
		}

		if err := sendResponse(conn, response); err != nil {
			log.Println("WebSocket write error:", err)
		}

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

		response := ProxyResponse{
			RequestID: request.RequestID,
			Status:    http.StatusBadGateway,
			Headers: map[string][]string{
				"Content-Type": {"text/plain"},
			},
			Body: []byte(err.Error()),
		}

		if err := sendResponse(conn, response); err != nil {
			log.Println("WebSocket write error:", err)
		}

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

		response := ProxyResponse{
			RequestID: request.RequestID,
			Status:    http.StatusBadGateway,
			Headers: map[string][]string{
				"Content-Type": {"text/plain"},
			},
			Body: []byte(err.Error()),
		}

		if err := sendResponse(conn, response); err != nil {
			log.Println("WebSocket write error:", err)
		}

		return
	}

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		log.Println("Failed to read response:", err)

		response := ProxyResponse{
			RequestID: request.RequestID,
			Status:    http.StatusBadGateway,
			Headers: map[string][]string{
				"Content-Type": {"text/plain"},
			},
			Body: []byte(err.Error()),
		}

		if err := sendResponse(conn, response); err != nil {
			log.Println("WebSocket write error:", err)
		}

		return
	}

	response := ProxyResponse{
		RequestID: request.RequestID,
		Status:    resp.StatusCode,
		Headers:   resp.Header,
		Body:      body,
	}

	if err := sendResponse(conn, response); err != nil {
		log.Println("WebSocket write error:", err)
		return
	}

	log.Println("Response sent:", resp.StatusCode)
}

func connect(c Configuration) (*websocket.Conn, error) {
	reqHeader := http.Header{}
	reqHeader.Add("auth_key", c.AuthKey)

	conn, resp, err := websocket.DefaultDialer.Dial(
		"wss://"+c.SocketUrl+"/web-socket-proxy",
		reqHeader,
	)

	if err != nil {
		if resp != nil {
			log.Println("HTTP status:", resp.Status)
		}

		return nil, err
	}

	return conn, nil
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

	log.Printf("Configuration: %+v\n", c)

	httpClient := &http.Client{}

	for {
		log.Println("Connecting to Go App 1...")

		conn, err := connect(c)
		if err != nil {
			log.Println("Connection failed:", err)
			log.Println("Retrying in 5 seconds...")
			time.Sleep(5 * time.Second)
			continue
		}

		log.Println("Connected to Go App 1")

		for {
			var request ProxyRequest

			err := conn.ReadJSON(&request)
			if err != nil {
				log.Println("Connection closed:", err)
				conn.Close()
				break
			}

			go handleRequest(
				conn,
				request,
				c,
				httpClient,
			)
		}

		log.Println("Disconnected from Go App 1")
		log.Println("Reconnecting in 2 seconds...")

		time.Sleep(2 * time.Second)
	}
}