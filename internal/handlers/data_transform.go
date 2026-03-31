package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"sort"
	"strings"
	"time"
)

type DataTransformPayload struct {
	Data      []float64 `json:"data"`
	Operation string    `json:"operation"` // "stats", "normalize", "histogram"
}

type StatsResult struct {
	Operation    string    `json:"operation"`
	Count        int       `json:"count"`
	Sum          float64   `json:"sum"`
	Mean         float64   `json:"mean"`
	Median       float64   `json:"median"`
	Min          float64   `json:"min"`
	Max          float64   `json:"max"`
	StdDev       float64   `json:"std_dev"`
	Variance     float64   `json:"variance"`
	P25          float64   `json:"p25"`
	P75          float64   `json:"p75"`
	P90          float64   `json:"p90"`
	P99          float64   `json:"p99"`
	Sorted       []float64 `json:"sorted"`
	ProcessingMs int64     `json:"processing_ms"`
}

type NormalizeResult struct {
	Operation    string    `json:"operation"`
	Original     []float64 `json:"original"`
	Normalized   []float64 `json:"normalized"`
	MinVal       float64   `json:"min_val"`
	MaxVal       float64   `json:"max_val"`
	ProcessingMs int64     `json:"processing_ms"`
}

type HistogramResult struct {
	Operation    string         `json:"operation"`
	Buckets      []HistBucket   `json:"buckets"`
	TotalCount   int            `json:"total_count"`
	ProcessingMs int64          `json:"processing_ms"`
}

type HistBucket struct {
	RangeMin float64 `json:"range_min"`
	RangeMax float64 `json:"range_max"`
	Count    int     `json:"count"`
	Bar      string  `json:"bar"`
}

type DataTransformHandler struct{}

func (h *DataTransformHandler) Handle(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	var p DataTransformPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return nil, fmt.Errorf("invalid data_transform payload: %w", err)
	}
	if len(p.Data) == 0 {
		return nil, fmt.Errorf("data array cannot be empty")
	}
	if p.Operation == "" {
		p.Operation = "stats"
	}

	log.Printf("DataTransform: %s on %d data points", p.Operation, len(p.Data))
	start := time.Now()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	switch p.Operation {
	case "stats":
		return h.computeStats(p.Data, start)
	case "normalize":
		return h.normalize(p.Data, start)
	case "histogram":
		return h.histogram(p.Data, start)
	default:
		return nil, fmt.Errorf("unknown operation: %s (use stats, normalize, or histogram)", p.Operation)
	}
}

func (h *DataTransformHandler) computeStats(data []float64, start time.Time) (json.RawMessage, error) {
	sorted := make([]float64, len(data))
	copy(sorted, data)
	sort.Float64s(sorted)

	n := float64(len(data))
	sum := 0.0
	for _, v := range data {
		sum += v
	}
	mean := sum / n

	variance := 0.0
	for _, v := range data {
		diff := v - mean
		variance += diff * diff
	}
	variance /= n

	result := StatsResult{
		Operation:    "stats",
		Count:        len(data),
		Sum:          math.Round(sum*100) / 100,
		Mean:         math.Round(mean*100) / 100,
		Median:       percentile(sorted, 50),
		Min:          sorted[0],
		Max:          sorted[len(sorted)-1],
		StdDev:       math.Round(math.Sqrt(variance)*100) / 100,
		Variance:     math.Round(variance*100) / 100,
		P25:          percentile(sorted, 25),
		P75:          percentile(sorted, 75),
		P90:          percentile(sorted, 90),
		P99:          percentile(sorted, 99),
		Sorted:       sorted,
		ProcessingMs: time.Since(start).Milliseconds(),
	}

	log.Printf("DataTransform: stats complete — mean=%.2f, stddev=%.2f, %dms",
		result.Mean, result.StdDev, result.ProcessingMs)
	return json.Marshal(result)
}

func (h *DataTransformHandler) normalize(data []float64, start time.Time) (json.RawMessage, error) {
	minVal, maxVal := data[0], data[0]
	for _, v := range data {
		if v < minVal {
			minVal = v
		}
		if v > maxVal {
			maxVal = v
		}
	}

	normalized := make([]float64, len(data))
	rang := maxVal - minVal
	if rang == 0 {
		rang = 1
	}
	for i, v := range data {
		normalized[i] = math.Round(((v-minVal)/rang)*1000) / 1000
	}

	result := NormalizeResult{
		Operation:    "normalize",
		Original:     data,
		Normalized:   normalized,
		MinVal:       minVal,
		MaxVal:       maxVal,
		ProcessingMs: time.Since(start).Milliseconds(),
	}

	log.Printf("DataTransform: normalize complete — range [%.2f, %.2f], %dms",
		minVal, maxVal, result.ProcessingMs)
	return json.Marshal(result)
}

func (h *DataTransformHandler) histogram(data []float64, start time.Time) (json.RawMessage, error) {
	sorted := make([]float64, len(data))
	copy(sorted, data)
	sort.Float64s(sorted)

	numBuckets := 10
	if len(data) < 10 {
		numBuckets = len(data)
	}

	minVal, maxVal := sorted[0], sorted[len(sorted)-1]
	bucketWidth := (maxVal - minVal) / float64(numBuckets)
	if bucketWidth == 0 {
		bucketWidth = 1
	}

	buckets := make([]HistBucket, numBuckets)
	for i := range buckets {
		buckets[i].RangeMin = math.Round((minVal+float64(i)*bucketWidth)*100) / 100
		buckets[i].RangeMax = math.Round((minVal+float64(i+1)*bucketWidth)*100) / 100
	}

	maxCount := 0
	for _, v := range data {
		idx := int((v - minVal) / bucketWidth)
		if idx >= numBuckets {
			idx = numBuckets - 1
		}
		buckets[idx].Count++
		if buckets[idx].Count > maxCount {
			maxCount = buckets[idx].Count
		}
	}

	for i := range buckets {
		barLen := 0
		if maxCount > 0 {
			barLen = (buckets[i].Count * 20) / maxCount
		}
		buckets[i].Bar = strings.Repeat("█", barLen)
	}

	result := HistogramResult{
		Operation:    "histogram",
		Buckets:      buckets,
		TotalCount:   len(data),
		ProcessingMs: time.Since(start).Milliseconds(),
	}

	log.Printf("DataTransform: histogram complete — %d buckets, %dms", numBuckets, result.ProcessingMs)
	return json.Marshal(result)
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := (p / 100.0) * float64(len(sorted)-1)
	lower := int(math.Floor(idx))
	upper := int(math.Ceil(idx))
	if lower == upper || upper >= len(sorted) {
		return sorted[lower]
	}
	frac := idx - float64(lower)
	return math.Round((sorted[lower]*(1-frac)+sorted[upper]*frac)*100) / 100
}
