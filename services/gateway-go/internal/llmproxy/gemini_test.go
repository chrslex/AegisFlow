package llmproxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func newGeminiServer(t *testing.T, handler http.HandlerFunc) *GeminiProvider {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return NewGemini(GeminiConfig{APIKey: "test-key", BaseURL: srv.URL, Model: "gemini-2.5-flash", EmbeddingModel: "text-embedding-004"})
}

func TestGeminiEmbed(t *testing.T) {
	g := newGeminiServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/models/text-embedding-004:embedContent" {
			t.Errorf("path = %s", r.URL.Path)
		}
		if r.Header.Get("x-goog-api-key") != "test-key" {
			t.Error("missing api key header")
		}
		vals := make([]float32, EmbeddingDim)
		vals[0], vals[1] = 3, 4
		_ = json.NewEncoder(w).Encode(map[string]any{"embedding": map[string]any{"values": vals}})
	})
	v, err := g.Embed(context.Background(), "hello")
	if err != nil {
		t.Fatal(err)
	}
	if v[0] != 0.6 || v[1] != 0.8 {
		t.Fatalf("vector not normalized: %v %v", v[0], v[1])
	}
}

func TestGeminiEmbedWrongDimension(t *testing.T) {
	g := newGeminiServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"embedding":{"values":[0.1,0.2]}}`))
	})
	if _, err := g.Embed(context.Background(), "x"); err == nil {
		t.Fatal("want dimension error")
	}
}

func TestGeminiComplete(t *testing.T) {
	g := newGeminiServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/models/gemini-2.5-flash:generateContent" {
			t.Errorf("path = %s", r.URL.Path)
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["generationConfig"].(map[string]any)["responseMimeType"] != "application/json" {
			t.Error("structured JSON output not requested")
		}
		// LLM claims AUTO_APPROVED for a 0.72 score; the gateway must correct it.
		text := `{"risk_score":0.72,"flags":["STRUCTURING_SUSPICION"],"reasoning":"near threshold","recommended_action":"AUTO_APPROVED"}`
		_ = json.NewEncoder(w).Encode(map[string]any{
			"candidates":    []any{map[string]any{"content": map[string]any{"parts": []any{map[string]any{"text": text}}}}},
			"usageMetadata": map[string]any{"totalTokenCount": 321},
		})
	})
	c, err := g.Complete(context.Background(), "prompt")
	if err != nil {
		t.Fatal(err)
	}
	if c.Output.RecommendedAction != ActionHITL || c.TokensUsed != 321 || c.Model != "gemini-2.5-flash" {
		t.Fatalf("unexpected completion: %+v", c)
	}
}

func TestGeminiCompleteErrors(t *testing.T) {
	cases := map[string]http.HandlerFunc{
		"http 500": func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "backend down", http.StatusInternalServerError)
		},
		"no candidates": func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"candidates":[],"promptFeedback":{"blockReason":"SAFETY"}}`))
		},
		"invalid json text": func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"candidates":[{"content":{"parts":[{"text":"not json"}]}}]}`))
		},
		"score out of range": func(w http.ResponseWriter, r *http.Request) {
			text := strings.ReplaceAll(`{"risk_score":7,"flags":[],"reasoning":"x","recommended_action":"AUTO_REJECTED"}`, `"`, `\"`)
			_, _ = w.Write([]byte(`{"candidates":[{"content":{"parts":[{"text":"` + text + `"}]}}]}`))
		},
	}
	for name, h := range cases {
		t.Run(name, func(t *testing.T) {
			g := newGeminiServer(t, h)
			if _, err := g.Complete(context.Background(), "p"); err == nil {
				t.Fatal("want error")
			}
		})
	}
}
