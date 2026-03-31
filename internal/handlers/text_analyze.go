package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"
)

type TextAnalyzePayload struct {
	Text string `json:"text"`
}

type WordFreq struct {
	Word  string `json:"word"`
	Count int    `json:"count"`
}

type TextAnalyzeResult struct {
	CharCount      int        `json:"char_count"`
	WordCount      int        `json:"word_count"`
	SentenceCount  int        `json:"sentence_count"`
	ParagraphCount int        `json:"paragraph_count"`
	AvgWordLength  float64    `json:"avg_word_length"`
	AvgSentenceLen float64    `json:"avg_sentence_length"`
	TopWords       []WordFreq `json:"top_words"`
	UniqueWords    int        `json:"unique_words"`
	Lexical        float64    `json:"lexical_diversity"`
	ReadingLevel   string     `json:"reading_level"`
	ReadingTimeMin float64    `json:"reading_time_minutes"`
	ProcessingMs   int64      `json:"processing_ms"`
}

type TextAnalyzeHandler struct{}

var sentenceEndRegex = regexp.MustCompile(`[.!?]+\s`)

func (h *TextAnalyzeHandler) Handle(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	var p TextAnalyzePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return nil, fmt.Errorf("invalid text_analyze payload: %w", err)
	}
	if strings.TrimSpace(p.Text) == "" {
		return nil, fmt.Errorf("text field cannot be empty")
	}

	log.Printf("TextAnalyze: analyzing %d characters of text", len(p.Text))
	start := time.Now()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	words := strings.Fields(p.Text)
	sentences := sentenceEndRegex.FindAllString(p.Text+" ", -1)
	if len(sentences) == 0 {
		sentences = []string{p.Text}
	}
	paragraphs := strings.Split(p.Text, "\n\n")
	nonEmptyParagraphs := 0
	for _, pg := range paragraphs {
		if strings.TrimSpace(pg) != "" {
			nonEmptyParagraphs++
		}
	}

	totalWordLen := 0
	freq := make(map[string]int)
	for _, w := range words {
		cleaned := strings.ToLower(strings.TrimFunc(w, func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsDigit(r)
		}))
		if cleaned != "" {
			freq[cleaned]++
			totalWordLen += len(cleaned)
		}
	}

	type kv struct {
		Word  string
		Count int
	}
	sorted := make([]kv, 0, len(freq))
	for w, c := range freq {
		sorted = append(sorted, kv{w, c})
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Count > sorted[j].Count })

	topN := 15
	if len(sorted) < topN {
		topN = len(sorted)
	}
	topWords := make([]WordFreq, topN)
	for i := 0; i < topN; i++ {
		topWords[i] = WordFreq{Word: sorted[i].Word, Count: sorted[i].Count}
	}

	avgWordLen := 0.0
	if len(words) > 0 {
		avgWordLen = float64(totalWordLen) / float64(len(words))
	}
	avgSentLen := 0.0
	if len(sentences) > 0 {
		avgSentLen = float64(len(words)) / float64(len(sentences))
	}

	lexicalDiv := 0.0
	if len(words) > 0 {
		lexicalDiv = float64(len(freq)) / float64(len(words))
	}

	readingLevel := computeReadingLevel(avgWordLen, avgSentLen)
	readingTime := float64(len(words)) / 238.0

	result := TextAnalyzeResult{
		CharCount:      len(p.Text),
		WordCount:      len(words),
		SentenceCount:  len(sentences),
		ParagraphCount: nonEmptyParagraphs,
		AvgWordLength:  math.Round(avgWordLen*100) / 100,
		AvgSentenceLen: math.Round(avgSentLen*100) / 100,
		TopWords:       topWords,
		UniqueWords:    len(freq),
		Lexical:        math.Round(lexicalDiv*1000) / 1000,
		ReadingLevel:   readingLevel,
		ReadingTimeMin: math.Round(readingTime*10) / 10,
		ProcessingMs:   time.Since(start).Milliseconds(),
	}

	log.Printf("TextAnalyze: %d words, %d sentences, %d unique words, level=%s, %dms",
		result.WordCount, result.SentenceCount, result.UniqueWords, result.ReadingLevel, result.ProcessingMs)
	return json.Marshal(result)
}

func computeReadingLevel(avgWordLen, avgSentLen float64) string {
	score := (avgWordLen * 1.5) + (avgSentLen * 0.4)
	switch {
	case score < 8:
		return "Elementary"
	case score < 12:
		return "Intermediate"
	case score < 16:
		return "Advanced"
	default:
		return "Academic"
	}
}

func (h *TextAnalyzeHandler) Validate(payload json.RawMessage) error {
	var p TextAnalyzePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("invalid payload: %w", err)
	}
	if strings.TrimSpace(p.Text) == "" {
		return fmt.Errorf("text field cannot be empty")
	}
	return nil
}
