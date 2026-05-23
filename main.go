package main

import (
	"bytes"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

type RequestData struct {
	Headers map[string]string   `json:"headers"`
	Body    string              `json:"body"`
	Method  string              `json:"method"`
	Query   map[string][]string `json:"query"`
}

var (
	requestStore = make(map[string]*RequestData)
	storeMutex   sync.RWMutex
)

func main() {
	r := gin.Default()

	r.Any("/hook/:id", handleHook)
	r.GET("/api/requests/:id", getRequest)

	r.Run(":8080")
}

func handleHook(c *gin.Context) {
	id := c.Param("id")

	bodyBytes, err := c.GetRawData()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to read body"})
		return
	}
	c.Request.Body = io.NopCloser(bytes.NewBuffer(bodyBytes))

	headers := make(map[string]string)
	for key, values := range c.Request.Header {
		if len(values) > 0 {
			headers[key] = values[0]
		}
	}

	query := make(map[string][]string)
	for key, values := range c.Request.URL.Query() {
		query[key] = values
	}

	data := &RequestData{
		Headers: headers,
		Body:    string(bodyBytes),
		Method:  c.Request.Method,
		Query:   query,
	}

	storeMutex.Lock()
	requestStore[id] = data
	storeMutex.Unlock()

	c.JSON(http.StatusOK, gin.H{"status": "recorded", "id": id})
}

func getRequest(c *gin.Context) {
	id := c.Param("id")

	storeMutex.RLock()
	data, exists := requestStore[id]
	storeMutex.RUnlock()

	if !exists {
		c.JSON(http.StatusNotFound, gin.H{"error": "no request found for id: " + id})
		return
	}

	replay := c.Query("replay")
	if replay == "true" {
		targetURL := c.Query("target_url")
		if targetURL == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "target_url is required when replay=true"})
			return
		}

		result, err := replayRequest(data, targetURL)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "replay failed: " + err.Error()})
			return
		}

		c.JSON(http.StatusOK, gin.H{
			"original_request": data,
			"replay_result":    result,
		})
		return
	}

	c.JSON(http.StatusOK, data)
}

type ReplayResult struct {
	StatusCode int                 `json:"status_code"`
	Headers    map[string][]string `json:"headers"`
	Body       string              `json:"body"`
	DurationMs int64               `json:"duration_ms"`
}

func replayRequest(data *RequestData, targetURL string) (*ReplayResult, error) {
	parsedURL, err := url.Parse(targetURL)
	if err != nil {
		return nil, err
	}

	if len(data.Query) > 0 {
		q := parsedURL.Query()
		for key, values := range data.Query {
			for _, v := range values {
				q.Add(key, v)
			}
		}
		parsedURL.RawQuery = q.Encode()
	}

	req, err := http.NewRequest(data.Method, parsedURL.String(), strings.NewReader(data.Body))
	if err != nil {
		return nil, err
	}

	for key, value := range data.Headers {
		req.Header.Set(key, value)
	}

	client := &http.Client{
		Timeout: 30 * time.Second,
	}

	startTime := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	duration := time.Since(startTime)

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	respHeaders := make(map[string][]string)
	for key, values := range resp.Header {
		respHeaders[key] = values
	}

	return &ReplayResult{
		StatusCode: resp.StatusCode,
		Headers:    respHeaders,
		Body:       string(respBody),
		DurationMs: duration.Milliseconds(),
	}, nil
}
