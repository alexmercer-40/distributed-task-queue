package handlers

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"
)

type WebScrapePayload struct {
	URL string `json:"url"`
}

type WebScrapeResult struct {
	URL           string   `json:"url"`
	StatusCode    int      `json:"status_code"`
	Title         string   `json:"title"`
	ContentLength int      `json:"content_length"`
	WordCount     int      `json:"word_count"`
	LinkCount     int      `json:"link_count"`
	ContentHash   string   `json:"content_hash"`
	ResponseTime  string   `json:"response_time"`
	Headers       []string `json:"sample_headers"`
	ScrapedAt     string   `json:"scraped_at"`
}

type WebScrapeHandler struct{}

var (
	titleRegex = regexp.MustCompile(`(?i)<title[^>]*>(.*?)</title>`)
	linkRegex  = regexp.MustCompile(`(?i)<a\s+[^>]*href=`)
	tagRegex   = regexp.MustCompile(`<[^>]+>`)
)

func (h *WebScrapeHandler) Handle(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	var p WebScrapePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return nil, fmt.Errorf("invalid web_scrape payload: %w", err)
	}
	if p.URL == "" {
		return nil, fmt.Errorf("url is required")
	}

	log.Printf("WebScrape: fetching %s", p.URL)

	client := &http.Client{Timeout: 15 * time.Second}
	req, err := http.NewRequestWithContext(ctx, "GET", p.URL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("User-Agent", "TaskQueue-Scraper/1.0")

	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch failed: %w", err)
	}
	defer resp.Body.Close()
	elapsed := time.Since(start)

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20)) // 1MB limit
	if err != nil {
		return nil, fmt.Errorf("failed to read body: %w", err)
	}

	bodyStr := string(body)

	title := "N/A"
	if m := titleRegex.FindStringSubmatch(bodyStr); len(m) > 1 {
		title = strings.TrimSpace(m[1])
	}

	linkCount := len(linkRegex.FindAllString(bodyStr, -1))

	plainText := tagRegex.ReplaceAllString(bodyStr, " ")
	words := strings.Fields(plainText)

	hash := sha256.Sum256(body)

	headers := make([]string, 0, 5)
	for k := range resp.Header {
		if len(headers) >= 5 {
			break
		}
		headers = append(headers, fmt.Sprintf("%s: %s", k, resp.Header.Get(k)))
	}

	result := WebScrapeResult{
		URL:           p.URL,
		StatusCode:    resp.StatusCode,
		Title:         title,
		ContentLength: len(body),
		WordCount:     len(words),
		LinkCount:     linkCount,
		ContentHash:   fmt.Sprintf("%x", hash[:8]),
		ResponseTime:  elapsed.String(),
		Headers:       headers,
		ScrapedAt:     time.Now().Format(time.RFC3339),
	}

	log.Printf("WebScrape: %s — %d status, %d words, %d links, %s",
		p.URL, resp.StatusCode, len(words), linkCount, elapsed)
	return json.Marshal(result)
}

func (h *WebScrapeHandler) Validate(payload json.RawMessage) error {
	var p WebScrapePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("invalid payload: %w", err)
	}
	if p.URL == "" {
		return fmt.Errorf("url is required")
	}
	return nil
}
