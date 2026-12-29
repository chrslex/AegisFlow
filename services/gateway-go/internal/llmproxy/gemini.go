package llmproxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
)

const geminiSystemPrompt = `You are an AML/KYC compliance risk analyst for cross-border payments in Southeast Asia and Hong Kong.
Assess the transaction using the supplied regulatory rules, velocity metrics and remittance notes.
Respond only with JSON. risk_score is between 0.0 (no risk) and 1.0 (certain illicit activity).
flags are UPPER_SNAKE_CASE risk indicators. reasoning is a concise justification.`

type GeminiConfig struct {
	APIKey         string
	BaseURL        string
	Model          string
	EmbeddingModel string
}

type GeminiProvider struct {
	cfg    GeminiConfig
	client *http.Client
}

type APIError struct {
	Status int
	Body   string
}

func (e *APIError) Error() string { return fmt.Sprintf("gemini api status %d: %s", e.Status, e.Body) }

func NewGemini(cfg GeminiConfig) *GeminiProvider {
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 200
	tr.MaxIdleConnsPerHost = 100
	return &GeminiProvider{cfg: cfg, client: &http.Client{Transport: tr}}
}

func (g *GeminiProvider) Name() string { return "gemini" }

func (g *GeminiProvider) post(ctx context.Context, path string, body, out any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.cfg.BaseURL+path, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-goog-api-key", g.cfg.APIKey)

	resp, err := g.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode/100 != 2 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return &APIError{Status: resp.StatusCode, Body: strings.TrimSpace(string(snippet))}
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(out)
}

type part struct {
	Text string `json:"text"`
}

type content struct {
	Role  string `json:"role,omitempty"`
	Parts []part `json:"parts"`
}

func (g *GeminiProvider) Embed(ctx context.Context, text string) ([]float32, error) {
	req := map[string]any{
		"model":                "models/" + g.cfg.EmbeddingModel,
		"content":              content{Parts: []part{{Text: text}}},
		"outputDimensionality": EmbeddingDim,
	}
	var resp struct {
		Embedding struct {
			Values []float32 `json:"values"`
		} `json:"embedding"`
	}
	path := fmt.Sprintf("/models/%s:embedContent", g.cfg.EmbeddingModel)
	if err := g.post(ctx, path, req, &resp); err != nil {
		return nil, fmt.Errorf("gemini embed: %w", err)
	}
	vals := resp.Embedding.Values
	if len(vals) != EmbeddingDim {
		return nil, fmt.Errorf("gemini embed: got %d dimensions, want %d", len(vals), EmbeddingDim)
	}

	var norm float64
	for _, v := range vals {
		norm += float64(v) * float64(v)
	}
	if norm == 0 {
		return nil, errors.New("gemini embed: zero vector")
	}
	norm = math.Sqrt(norm)
	for i := range vals {
		vals[i] = float32(float64(vals[i]) / norm)
	}
	return vals, nil
}

var geminiResponseSchema = map[string]any{
	"type": "OBJECT",
	"properties": map[string]any{
		"risk_score":         map[string]any{"type": "NUMBER"},
		"flags":              map[string]any{"type": "ARRAY", "items": map[string]any{"type": "STRING"}},
		"reasoning":          map[string]any{"type": "STRING"},
		"recommended_action": map[string]any{"type": "STRING", "enum": []string{ActionAutoApprove, ActionHITL, ActionAutoReject}},
	},
	"required": []string{"risk_score", "flags", "reasoning", "recommended_action"},
}

func (g *GeminiProvider) Complete(ctx context.Context, prompt string) (*Completion, error) {
	req := map[string]any{
		"systemInstruction": content{Parts: []part{{Text: geminiSystemPrompt}}},
		"contents":          []content{{Role: "user", Parts: []part{{Text: prompt}}}},
		"generationConfig": map[string]any{
			"temperature":      0.1,
			"responseMimeType": "application/json",
			"responseSchema":   geminiResponseSchema,
		},
	}
	var resp struct {
		Candidates []struct {
			Content      content `json:"content"`
			FinishReason string  `json:"finishReason"`
		} `json:"candidates"`
		UsageMetadata struct {
			TotalTokenCount int `json:"totalTokenCount"`
		} `json:"usageMetadata"`
		PromptFeedback struct {
			BlockReason string `json:"blockReason"`
		} `json:"promptFeedback"`
	}
	path := fmt.Sprintf("/models/%s:generateContent", g.cfg.Model)
	if err := g.post(ctx, path, req, &resp); err != nil {
		return nil, fmt.Errorf("gemini generate: %w", err)
	}
	if len(resp.Candidates) == 0 {
		return nil, fmt.Errorf("gemini generate: no candidates (block reason %q)", resp.PromptFeedback.BlockReason)
	}
	cand := resp.Candidates[0]
	var sb strings.Builder
	for _, p := range cand.Content.Parts {
		sb.WriteString(p.Text)
	}
	if sb.Len() == 0 {
		return nil, fmt.Errorf("gemini generate: empty response (finish reason %q)", cand.FinishReason)
	}

	var a RiskAssessment
	if err := json.Unmarshal([]byte(sb.String()), &a); err != nil {
		return nil, fmt.Errorf("gemini generate: invalid JSON output: %w", err)
	}
	if err := a.Normalize(); err != nil {
		return nil, fmt.Errorf("gemini generate: %w", err)
	}
	return &Completion{Output: a, Model: g.cfg.Model, TokensUsed: resp.UsageMetadata.TotalTokenCount}, nil
}
