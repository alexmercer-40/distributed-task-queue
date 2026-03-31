package handlers

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"
)

type ImageProcessPayload struct {
	URL    string `json:"url"`
	Action string `json:"action"` // "analyze", "thumbnail_meta"
}

type ImageProcessResult struct {
	URL          string `json:"url"`
	Action       string `json:"action"`
	ContentType  string `json:"content_type"`
	SizeBytes    int    `json:"size_bytes"`
	SizeHuman    string `json:"size_human"`
	SHA256       string `json:"sha256"`
	IsImage      bool   `json:"is_image"`
	Format       string `json:"format"`
	DownloadTime string `json:"download_time"`
	ProcessingMs int64  `json:"processing_ms"`
}

type ImageProcessHandler struct{}

func (h *ImageProcessHandler) Handle(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	var p ImageProcessPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return nil, fmt.Errorf("invalid image_process payload: %w", err)
	}
	if p.URL == "" {
		return nil, fmt.Errorf("url is required")
	}
	if p.Action == "" {
		p.Action = "analyze"
	}

	log.Printf("ImageProcess: %s — %s", p.Action, p.URL)
	start := time.Now()

	client := &http.Client{Timeout: 20 * time.Second}
	req, err := http.NewRequestWithContext(ctx, "GET", p.URL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	dlStart := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("download failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 10<<20)) // 10MB limit
	if err != nil {
		return nil, fmt.Errorf("failed to read image: %w", err)
	}
	dlTime := time.Since(dlStart)

	hash := sha256.Sum256(body)
	contentType := resp.Header.Get("Content-Type")
	isImage := strings.HasPrefix(contentType, "image/")

	format := "unknown"
	if isImage {
		format = detectFormat(body, contentType)
	}

	result := ImageProcessResult{
		URL:          p.URL,
		Action:       p.Action,
		ContentType:  contentType,
		SizeBytes:    len(body),
		SizeHuman:    humanSize(int64(len(body))),
		SHA256:       fmt.Sprintf("%x", hash),
		IsImage:      isImage,
		Format:       format,
		DownloadTime: dlTime.String(),
		ProcessingMs: time.Since(start).Milliseconds(),
	}

	log.Printf("ImageProcess: %s — %s, %s, format=%s, %dms",
		p.URL, result.SizeHuman, contentType, format, result.ProcessingMs)
	return json.Marshal(result)
}

func detectFormat(data []byte, contentType string) string {
	if len(data) < 4 {
		return "unknown"
	}
	switch {
	case data[0] == 0xFF && data[1] == 0xD8:
		return "JPEG"
	case data[0] == 0x89 && data[1] == 0x50 && data[2] == 0x4E && data[3] == 0x47:
		return "PNG"
	case data[0] == 0x47 && data[1] == 0x49 && data[2] == 0x46:
		return "GIF"
	case data[0] == 0x52 && data[1] == 0x49 && data[2] == 0x46 && data[3] == 0x46:
		return "WebP"
	case strings.Contains(contentType, "svg"):
		return "SVG"
	default:
		parts := strings.Split(contentType, "/")
		if len(parts) == 2 {
			return strings.ToUpper(parts[1])
		}
		return "unknown"
	}
}

func humanSize(bytes int64) string {
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%d B", bytes)
	}
	div, exp := int64(unit), 0
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(bytes)/float64(div), "KMGTPE"[exp])
}

func (h *ImageProcessHandler) Validate(payload json.RawMessage) error {
	var p ImageProcessPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("invalid payload: %w", err)
	}
	if p.URL == "" {
		return fmt.Errorf("url is required")
	}
	return nil
}
