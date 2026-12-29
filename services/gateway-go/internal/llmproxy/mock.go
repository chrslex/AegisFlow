package llmproxy

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const MockModel = "mock-risk-model-v1"

var errMockInjected = errors.New("mock provider: injected failure")

// MockProvider is a deterministic, offline provider for load tests and CI.
type MockProvider struct {
	latency     time.Duration
	failureRate float64
}

func NewMock(latency time.Duration, failureRate float64) *MockProvider {
	return &MockProvider{latency: latency, failureRate: failureRate}
}

func (m *MockProvider) Name() string { return "mock" }

// Embed builds a unit vector with the hashing trick: each word is hashed to a
// signed bucket. Identical prompts map to identical vectors and prompts that
// share most of their words land close together under cosine distance.
func (m *MockProvider) Embed(ctx context.Context, text string) ([]float32, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	vec := make([]float64, EmbeddingDim)
	words := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	for _, w := range words {
		h := fnv64a(w)
		idx := int(h % EmbeddingDim)
		if h>>63 == 0 {
			vec[idx]++
		} else {
			vec[idx]--
		}
	}

	var norm float64
	for _, v := range vec {
		norm += v * v
	}
	if norm == 0 {
		sum := sha256.Sum256([]byte(text))
		for i := range vec {
			vec[i] = float64(int64(binary.BigEndian.Uint16(sum[(i*2)%30:])) - 32768)
			norm += vec[i] * vec[i]
		}
	}
	norm = math.Sqrt(norm)
	out := make([]float32, EmbeddingDim)
	for i, v := range vec {
		out[i] = float32(v / norm)
	}
	return out, nil
}

func fnv64a(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

type mockSignal struct {
	flag   string
	weight float64
	words  []string
}

var mockSignals = []mockSignal{
	{"STRUCTURING_SUSPICION", 0.25, []string{"structuring", "split", "partial", "smurf", "multiple small"}},
	{"URGENCY_PRESSURE", 0.05, []string{"urgent", "immediately", "asap"}},
	{"OFFSHORE_ENTITY", 0.15, []string{"offshore", "shell company", "tax haven"}},
	{"VIRTUAL_ASSET_EXPOSURE", 0.15, []string{"crypto", "bitcoin", "usdt"}},
	{"SANCTIONS_EXPOSURE", 0.50, []string{"sanction", "embargo", "blacklist"}},
}

var (
	amountRe      = regexp.MustCompile(`(?i)amount\D{0,12}(\d[\d,]*(?:\.\d+)?)`)
	txCountRe     = regexp.MustCompile(`(?i)tx_count_24h:\s*(\d+)`)
	volumeUSDRe   = regexp.MustCompile(`(?i)volume_usd_24h:\s*(\d[\d,]*(?:\.\d+)?)`)
	transactionRe = regexp.MustCompile(`(?is)<transaction>(.*?)</transaction>`)
)

// narrativeOf returns the <transaction> block when the prompt has one, so that
// keywords inside regulatory rule text (which legitimately mention structuring,
// sanctions, ...) do not make every transaction look suspicious.
func narrativeOf(prompt string) string {
	if m := transactionRe.FindStringSubmatch(prompt); m != nil {
		return m[1]
	}
	return prompt
}

func (m *MockProvider) Complete(ctx context.Context, prompt string) (*Completion, error) {
	if m.latency > 0 {
		t := time.NewTimer(m.latency)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.failureRate > 0 && rand.Float64() < m.failureRate {
		return nil, errMockInjected
	}

	narrative := narrativeOf(prompt)
	lower := strings.ToLower(narrative)
	sum := sha256.Sum256([]byte(prompt))
	score := 0.05 + float64(binary.BigEndian.Uint16(sum[:2]))/65535.0*0.10

	flags := []string{}
	var reasons []string
	for _, s := range mockSignals {
		for _, w := range s.words {
			if strings.Contains(lower, w) {
				flags = append(flags, s.flag)
				score += s.weight
				reasons = append(reasons, fmt.Sprintf("remittance text matches %q", w))
				break
			}
		}
	}
	if match := amountRe.FindStringSubmatch(narrative); match != nil {
		if amt, err := strconv.ParseFloat(strings.ReplaceAll(match[1], ",", ""), 64); err == nil && amt >= 10000 {
			flags = append(flags, "HIGH_VALUE_CROSS_BORDER")
			score += 0.20
			reasons = append(reasons, fmt.Sprintf("amount %.2f exceeds reporting threshold", amt))
		}
	}

	if match := txCountRe.FindStringSubmatch(prompt); match != nil {
		if n, err := strconv.Atoi(match[1]); err == nil && n >= 5 {
			flags = append(flags, "HIGH_VELOCITY")
			score += 0.15
			reasons = append(reasons, fmt.Sprintf("%d transactions in the last 24h", n))
		}
	}
	if match := volumeUSDRe.FindStringSubmatch(prompt); match != nil {
		if v, err := strconv.ParseFloat(strings.ReplaceAll(match[1], ",", ""), 64); err == nil && v >= 50000 {
			flags = append(flags, "HIGH_VOLUME_24H")
			score += 0.15
			reasons = append(reasons, fmt.Sprintf("USD %.2f moved in the last 24h", v))
		}
	}

	score = math.Round(math.Min(score, 0.99)*1000) / 1000
	reasoning := "No elevated AML/KYC indicators detected."
	if len(reasons) > 0 {
		reasoning = "Elevated indicators: " + strings.Join(reasons, "; ") + "."
	}

	a := RiskAssessment{RiskScore: score, Flags: flags, Reasoning: reasoning}
	if err := a.Normalize(); err != nil {
		return nil, err
	}
	return &Completion{
		Output:     a,
		Model:      MockModel,
		TokensUsed: len(prompt)/4 + 64,
	}, nil
}
