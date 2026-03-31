package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"
)

type ReportGeneratePayload struct {
	Title    string                 `json:"title"`
	Type     string                 `json:"type"` // "sales", "inventory", "user_activity"
	Sections []ReportSection        `json:"sections,omitempty"`
	Params   map[string]interface{} `json:"params,omitempty"`
}

type ReportSection struct {
	Heading string      `json:"heading"`
	Data    interface{} `json:"data"`
}

type GeneratedReport struct {
	ReportID     string                 `json:"report_id"`
	Title        string                 `json:"title"`
	Type         string                 `json:"type"`
	GeneratedAt  string                 `json:"generated_at"`
	Sections     []ReportSection        `json:"sections"`
	Summary      map[string]interface{} `json:"summary"`
	FilePath     string                 `json:"file_path"`
	FileSizeBytes int                   `json:"file_size_bytes"`
	ProcessingMs int64                  `json:"processing_ms"`
}

type ReportGenerateHandler struct{}

func (h *ReportGenerateHandler) Handle(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	var p ReportGeneratePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return nil, fmt.Errorf("invalid report_generate payload: %w", err)
	}
	if p.Title == "" {
		p.Title = "Untitled Report"
	}
	if p.Type == "" {
		p.Type = "general"
	}

	log.Printf("ReportGenerate: creating %q (%s)", p.Title, p.Type)
	start := time.Now()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	reportID := fmt.Sprintf("RPT-%d", time.Now().UnixNano())
	now := time.Now()

	sections := p.Sections
	if len(sections) == 0 {
		sections = generateDefaultSections(p.Type)
	}

	summary := buildSummary(p.Type, sections)

	report := GeneratedReport{
		ReportID:    reportID,
		Title:       p.Title,
		Type:        p.Type,
		GeneratedAt: now.Format(time.RFC3339),
		Sections:    sections,
		Summary:     summary,
	}

	outDir := filepath.Join("output", "reports")
	if err := os.MkdirAll(outDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create output directory: %w", err)
	}

	filename := fmt.Sprintf("%s_%s_%s.json", p.Type, now.Format("20060102_150405"), reportID)
	filePath := filepath.Join(outDir, filename)

	reportJSON, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("failed to marshal report: %w", err)
	}

	if err := os.WriteFile(filePath, reportJSON, 0644); err != nil {
		return nil, fmt.Errorf("failed to write report file: %w", err)
	}

	report.FilePath = filePath
	report.FileSizeBytes = len(reportJSON)
	report.ProcessingMs = time.Since(start).Milliseconds()

	log.Printf("ReportGenerate: %q written to %s (%d bytes, %dms)",
		p.Title, filePath, len(reportJSON), report.ProcessingMs)
	return json.Marshal(report)
}

func generateDefaultSections(reportType string) []ReportSection {
	switch reportType {
	case "sales":
		return []ReportSection{
			{Heading: "Revenue Overview", Data: map[string]interface{}{
				"total_revenue": 125430.50, "transactions": 1847, "avg_order": 67.89,
				"top_products": []string{"Widget Pro", "Gadget Max", "Tool Lite"},
			}},
			{Heading: "Monthly Trend", Data: []map[string]interface{}{
				{"month": "Oct", "revenue": 38200}, {"month": "Nov", "revenue": 42100},
				{"month": "Dec", "revenue": 45130},
			}},
			{Heading: "Regional Breakdown", Data: map[string]interface{}{
				"North": 35210, "South": 28450, "East": 31200, "West": 30570,
			}},
		}
	case "inventory":
		return []ReportSection{
			{Heading: "Stock Levels", Data: map[string]interface{}{
				"total_items": 5420, "low_stock": 23, "out_of_stock": 5,
				"categories": map[string]int{"Electronics": 1200, "Clothing": 2100, "Home": 2120},
			}},
			{Heading: "Reorder Alerts", Data: []map[string]interface{}{
				{"item": "USB-C Cable", "current": 12, "reorder_point": 50},
				{"item": "LED Bulb Pack", "current": 8, "reorder_point": 30},
				{"item": "Phone Case X", "current": 3, "reorder_point": 25},
			}},
		}
	case "user_activity":
		return []ReportSection{
			{Heading: "Activity Summary", Data: map[string]interface{}{
				"active_users_24h": 3420, "new_signups": 156, "sessions": 8930,
				"avg_session_min": 12.4, "bounce_rate": 0.23,
			}},
			{Heading: "Top Pages", Data: []map[string]interface{}{
				{"page": "/dashboard", "views": 4200},
				{"page": "/products", "views": 3100},
				{"page": "/checkout", "views": 1800},
			}},
		}
	default:
		return []ReportSection{
			{Heading: "General Summary", Data: map[string]interface{}{
				"generated_by": "TaskQueue Report Engine",
				"report_type":  reportType,
				"note":         "Custom sections can be provided in the payload",
			}},
		}
	}
}

func buildSummary(reportType string, sections []ReportSection) map[string]interface{} {
	return map[string]interface{}{
		"report_type":   reportType,
		"total_sections": len(sections),
		"engine_version": "1.0.0",
		"format":         "JSON",
	}
}

func (h *ReportGenerateHandler) Validate(payload json.RawMessage) error {
	var p ReportGeneratePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("invalid payload: %w", err)
	}
	return nil
}
