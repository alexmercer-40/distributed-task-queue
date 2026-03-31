package handlers

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
)

// --- DataTransformHandler ---

func TestDataTransformStats(t *testing.T) {
	h := &DataTransformHandler{}
	payload := json.RawMessage(`{"data":[10,20,30,40,50],"operation":"stats"}`)

	result, err := h.Handle(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var stats StatsResult
	if err := json.Unmarshal(result, &stats); err != nil {
		t.Fatalf("failed to unmarshal result: %v", err)
	}

	if stats.Count != 5 {
		t.Errorf("expected count 5, got %d", stats.Count)
	}
	if stats.Mean != 30 {
		t.Errorf("expected mean 30, got %f", stats.Mean)
	}
	if stats.Min != 10 {
		t.Errorf("expected min 10, got %f", stats.Min)
	}
	if stats.Max != 50 {
		t.Errorf("expected max 50, got %f", stats.Max)
	}
	if stats.Sum != 150 {
		t.Errorf("expected sum 150, got %f", stats.Sum)
	}
	if stats.Median != 30 {
		t.Errorf("expected median 30, got %f", stats.Median)
	}

	expectedStdDev := math.Sqrt(200.0) // variance = 200
	if math.Abs(stats.StdDev-math.Round(expectedStdDev*100)/100) > 0.01 {
		t.Errorf("expected std dev ~%.2f, got %.2f", expectedStdDev, stats.StdDev)
	}
}

func TestDataTransformNormalize(t *testing.T) {
	h := &DataTransformHandler{}
	payload := json.RawMessage(`{"data":[0,50,100],"operation":"normalize"}`)

	result, err := h.Handle(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var nr NormalizeResult
	if err := json.Unmarshal(result, &nr); err != nil {
		t.Fatalf("failed to unmarshal: %v", err)
	}

	if nr.Normalized[0] != 0 {
		t.Errorf("expected first element normalized to 0, got %f", nr.Normalized[0])
	}
	if nr.Normalized[1] != 0.5 {
		t.Errorf("expected middle element normalized to 0.5, got %f", nr.Normalized[1])
	}
	if nr.Normalized[2] != 1 {
		t.Errorf("expected last element normalized to 1, got %f", nr.Normalized[2])
	}
}

func TestDataTransformHistogram(t *testing.T) {
	h := &DataTransformHandler{}
	payload := json.RawMessage(`{"data":[1,2,3,4,5,6,7,8,9,10],"operation":"histogram"}`)

	result, err := h.Handle(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var hr HistogramResult
	if err := json.Unmarshal(result, &hr); err != nil {
		t.Fatalf("failed to unmarshal: %v", err)
	}

	if hr.TotalCount != 10 {
		t.Errorf("expected total count 10, got %d", hr.TotalCount)
	}
	if len(hr.Buckets) == 0 {
		t.Error("expected at least one bucket")
	}

	totalInBuckets := 0
	for _, b := range hr.Buckets {
		totalInBuckets += b.Count
	}
	if totalInBuckets != 10 {
		t.Errorf("expected all 10 items in buckets, got %d", totalInBuckets)
	}
}

func TestDataTransformEmptyData(t *testing.T) {
	h := &DataTransformHandler{}
	payload := json.RawMessage(`{"data":[],"operation":"stats"}`)

	_, err := h.Handle(context.Background(), payload)
	if err == nil {
		t.Error("expected error for empty data array")
	}
}

func TestDataTransformUnknownOperation(t *testing.T) {
	h := &DataTransformHandler{}
	payload := json.RawMessage(`{"data":[1,2,3],"operation":"invalid"}`)

	_, err := h.Handle(context.Background(), payload)
	if err == nil {
		t.Error("expected error for unknown operation")
	}
}

// --- TextAnalyzeHandler ---

func TestTextAnalyzeBasic(t *testing.T) {
	h := &TextAnalyzeHandler{}
	payload := json.RawMessage(`{"text":"The quick brown fox jumps over the lazy dog. This is a test."}`)

	result, err := h.Handle(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var ta TextAnalyzeResult
	if err := json.Unmarshal(result, &ta); err != nil {
		t.Fatalf("failed to unmarshal: %v", err)
	}

	if ta.WordCount < 10 {
		t.Errorf("expected at least 10 words, got %d", ta.WordCount)
	}
	if ta.CharCount == 0 {
		t.Error("expected non-zero char count")
	}
	if ta.UniqueWords == 0 {
		t.Error("expected non-zero unique words")
	}
	if ta.SentenceCount < 1 {
		t.Errorf("expected at least 1 sentence, got %d", ta.SentenceCount)
	}
	if len(ta.TopWords) == 0 {
		t.Error("expected at least one top word")
	}
	if ta.ReadingLevel == "" {
		t.Error("expected a reading level")
	}
	if ta.ReadingTimeMin <= 0 {
		t.Error("expected positive reading time")
	}
}

func TestTextAnalyzeEmpty(t *testing.T) {
	h := &TextAnalyzeHandler{}
	payload := json.RawMessage(`{"text":""}`)

	_, err := h.Handle(context.Background(), payload)
	if err == nil {
		t.Error("expected error for empty text")
	}
}

func TestTextAnalyzeWordFrequency(t *testing.T) {
	h := &TextAnalyzeHandler{}
	payload := json.RawMessage(`{"text":"go go go python java go python"}`)

	result, err := h.Handle(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var ta TextAnalyzeResult
	json.Unmarshal(result, &ta)

	if len(ta.TopWords) == 0 {
		t.Fatal("expected top words")
	}
	if ta.TopWords[0].Word != "go" || ta.TopWords[0].Count != 4 {
		t.Errorf("expected top word 'go' with count 4, got %q with count %d",
			ta.TopWords[0].Word, ta.TopWords[0].Count)
	}
}

// --- ReportGenerateHandler ---

func TestReportGenerateCreatesFile(t *testing.T) {
	h := &ReportGenerateHandler{}
	payload := json.RawMessage(`{"title":"Test Report","type":"sales"}`)

	result, err := h.Handle(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var report GeneratedReport
	if err := json.Unmarshal(result, &report); err != nil {
		t.Fatalf("failed to unmarshal: %v", err)
	}

	if report.Title != "Test Report" {
		t.Errorf("expected title 'Test Report', got %q", report.Title)
	}
	if report.FilePath == "" {
		t.Error("expected file path in result")
	}
	if report.FileSizeBytes == 0 {
		t.Error("expected non-zero file size")
	}

	// Verify file exists on disk
	if _, err := os.Stat(report.FilePath); os.IsNotExist(err) {
		t.Errorf("expected report file at %s to exist", report.FilePath)
	}

	// Cleanup
	os.Remove(report.FilePath)
	os.Remove(filepath.Dir(report.FilePath))
}

func TestReportGenerateDefaultSections(t *testing.T) {
	types := []string{"sales", "inventory", "user_activity", "general"}
	for _, rt := range types {
		sections := generateDefaultSections(rt)
		if len(sections) == 0 {
			t.Errorf("expected sections for report type %q", rt)
		}
	}
}

// --- EmailHandler ---

func TestEmailHandlerWritesFile(t *testing.T) {
	h := &EmailHandler{}
	payload := json.RawMessage(`{"to":"test@example.com","subject":"Unit Test","body":"Hello from tests"}`)

	result, err := h.Handle(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var er EmailResult
	if err := json.Unmarshal(result, &er); err != nil {
		t.Fatalf("failed to unmarshal: %v", err)
	}

	if er.SentTo != "test@example.com" {
		t.Errorf("expected sent_to 'test@example.com', got %q", er.SentTo)
	}
	if er.FilePath == "" {
		t.Error("expected file path")
	}
	if er.MessageID == "" {
		t.Error("expected message ID")
	}

	// Verify file exists
	if _, err := os.Stat(er.FilePath); os.IsNotExist(err) {
		t.Errorf("expected email file at %s", er.FilePath)
	}

	// Cleanup
	os.Remove(er.FilePath)
	os.Remove(filepath.Dir(er.FilePath))
}

func TestEmailHandlerMissingFields(t *testing.T) {
	h := &EmailHandler{}

	_, err := h.Handle(context.Background(), json.RawMessage(`{"subject":"No To"}`))
	if err == nil {
		t.Error("expected error for missing 'to'")
	}

	_, err = h.Handle(context.Background(), json.RawMessage(`{"to":"a@b.com"}`))
	if err == nil {
		t.Error("expected error for missing 'subject'")
	}
}

// --- WebScrapeHandler validation ---

func TestWebScrapeValidation(t *testing.T) {
	h := &WebScrapeHandler{}
	if err := h.Validate(json.RawMessage(`{"url":"https://example.com"}`)); err != nil {
		t.Errorf("expected valid, got: %v", err)
	}
	if err := h.Validate(json.RawMessage(`{}`)); err == nil {
		t.Error("expected error for missing url")
	}
}

// --- ImageProcessHandler validation ---

func TestImageProcessValidation(t *testing.T) {
	h := &ImageProcessHandler{}
	if err := h.Validate(json.RawMessage(`{"url":"https://example.com/img.png"}`)); err != nil {
		t.Errorf("expected valid, got: %v", err)
	}
	if err := h.Validate(json.RawMessage(`{}`)); err == nil {
		t.Error("expected error for missing url")
	}
}

// --- Helper function tests ---

func TestDetectFormat(t *testing.T) {
	tests := []struct {
		name     string
		data     []byte
		ct       string
		expected string
	}{
		{"JPEG", []byte{0xFF, 0xD8, 0xFF, 0xE0}, "image/jpeg", "JPEG"},
		{"PNG", []byte{0x89, 0x50, 0x4E, 0x47}, "image/png", "PNG"},
		{"GIF", []byte{0x47, 0x49, 0x46, 0x38}, "image/gif", "GIF"},
		{"WebP", []byte{0x52, 0x49, 0x46, 0x46}, "image/webp", "WebP"},
		{"SVG", []byte{0x3C, 0x73, 0x76, 0x67}, "image/svg+xml", "SVG"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := detectFormat(tt.data, tt.ct)
			if got != tt.expected {
				t.Errorf("expected %q, got %q", tt.expected, got)
			}
		})
	}
}

func TestHumanSize(t *testing.T) {
	tests := []struct {
		bytes    int64
		expected string
	}{
		{500, "500 B"},
		{1024, "1.0 KB"},
		{1536, "1.5 KB"},
		{1048576, "1.0 MB"},
	}
	for _, tt := range tests {
		got := humanSize(tt.bytes)
		if got != tt.expected {
			t.Errorf("humanSize(%d) = %q, want %q", tt.bytes, got, tt.expected)
		}
	}
}

func TestPercentile(t *testing.T) {
	sorted := []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}

	p50 := percentile(sorted, 50)
	if p50 != 5.5 {
		t.Errorf("expected p50 = 5.5, got %f", p50)
	}

	p0 := percentile(sorted, 0)
	if p0 != 1 {
		t.Errorf("expected p0 = 1, got %f", p0)
	}

	p100 := percentile(sorted, 100)
	if p100 != 10 {
		t.Errorf("expected p100 = 10, got %f", p100)
	}
}

func TestComputeReadingLevel(t *testing.T) {
	tests := []struct {
		avgWord float64
		avgSent float64
		expect  string
	}{
		{3.0, 5.0, "Elementary"},
		{4.5, 12.0, "Intermediate"},
		{6.0, 20.0, "Academic"},
		{8.0, 30.0, "Academic"},
	}
	for _, tt := range tests {
		got := computeReadingLevel(tt.avgWord, tt.avgSent)
		if got != tt.expect {
			t.Errorf("computeReadingLevel(%.1f, %.1f) = %q, want %q",
				tt.avgWord, tt.avgSent, got, tt.expect)
		}
	}
}
