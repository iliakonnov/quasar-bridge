// Package memory integrates per-speaker persistent memory backed by a Mem0 HTTP server.
package memory

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Config is the "memory" block of the bridge configuration.
type Config struct {
	Enabled       bool   `json:"enabled"`
	BaseURL       string `json:"base_url"`
	DefaultUserID string `json:"default_user_id"`
	SearchLimit   int    `json:"search_limit"`
	TimeoutMS     int    `json:"timeout_ms"`
	AutoRecall    *bool  `json:"auto_recall,omitempty"`
	AutoSave      *bool  `json:"auto_save,omitempty"`
}

func DefaultConfig() Config {
	return Config{
		Enabled:       false,
		DefaultUserID: "household",
		SearchLimit:   5,
		TimeoutMS:     3000,
	}
}

func (c Config) AutoRecallEnabled() bool {
	return c.AutoRecall == nil || *c.AutoRecall
}

func (c Config) AutoSaveEnabled() bool {
	return c.AutoSave == nil || *c.AutoSave
}

func (c Config) EffectiveDefaultUserID() string {
	if id := strings.TrimSpace(c.DefaultUserID); id != "" {
		return id
	}
	return "household"
}

func (c Config) Validate() error {
	if !c.Enabled {
		return nil
	}
	u, err := url.Parse(c.BaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return errors.New("memory.base_url must be an HTTP or HTTPS URL")
	}
	if c.SearchLimit < 1 || c.SearchLimit > 20 {
		return errors.New("memory.search_limit must be between 1 and 20")
	}
	if c.TimeoutMS < 200 || c.TimeoutMS > 30000 {
		return errors.New("memory.timeout_ms must be between 200 and 30000")
	}
	return nil
}

type userLookupKey struct{}

// WithUserLookup attaches a lazy per-request speaker PersonId resolver.
// MatchedUser may arrive on the wire after VoiceInput, so lookup is deferred
// until memory recall, tool execution, or memory save runs.
func WithUserLookup(ctx context.Context, lookup func() string) context.Context {
	return context.WithValue(ctx, userLookupKey{}, lookup)
}

// PersonID resolves the current speaker's PersonId from MatchedUser, or "" if unknown.
func PersonID(ctx context.Context) string {
	if lookup, ok := ctx.Value(userLookupKey{}).(func() string); ok && lookup != nil {
		return strings.TrimSpace(lookup())
	}
	return ""
}

// UserID resolves the current speaker's PersonId or returns fallback ("household" if empty).
func UserID(ctx context.Context, fallback string) string {
	if id := PersonID(ctx); id != "" {
		return id
	}
	if id := strings.TrimSpace(fallback); id != "" {
		return id
	}
	return "household"
}

// TagUserMessage embeds the speaker's PersonId into a user message when known.
func TagUserMessage(personID, text string) string {
	personID = strings.TrimSpace(personID)
	if personID == "" {
		return text
	}
	return "[speaker: " + personID + "] " + text
}

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type Item struct {
	ID     string  `json:"id"`
	Memory string  `json:"memory"`
	Score  float64 `json:"score,omitempty"`
}

type Client struct {
	baseURL string
	apiKey  string
	timeout time.Duration
	http    *http.Client
}

func New(cfg Config, apiKey string) *Client {
	timeout := time.Duration(cfg.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return &Client{
		baseURL: strings.TrimRight(cfg.BaseURL, "/"),
		apiKey:  strings.TrimSpace(apiKey),
		timeout: timeout,
		http:    &http.Client{},
	}
}

func (c *Client) Search(ctx context.Context, userID, query string, limit int) ([]Item, error) {
	if strings.TrimSpace(query) == "" {
		return nil, nil
	}
	if limit <= 0 {
		limit = 5
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	payload := map[string]any{
		"query":   query,
		"user_id": userID,
		"limit":   limit,
	}
	raw, err := c.do(ctx, http.MethodPost, "/search", payload)
	if err != nil {
		return nil, err
	}
	return parseItems(raw)
}

func (c *Client) Add(ctx context.Context, userID string, messages []Message) error {
	if len(messages) == 0 {
		return nil
	}
	payload := map[string]any{
		"messages": messages,
		"user_id":  userID,
	}
	_, err := c.do(ctx, http.MethodPost, "/memories", payload)
	return err
}

func (c *Client) List(ctx context.Context, userID string) ([]Item, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	raw, err := c.do(ctx, http.MethodGet, "/memories?user_id="+url.QueryEscape(userID), nil)
	if err != nil {
		return nil, err
	}
	return parseItems(raw)
}

func (c *Client) Delete(ctx context.Context, memoryID string) error {
	id := strings.TrimSpace(memoryID)
	if id == "" {
		return errors.New("memory_id is required")
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	_, err := c.do(ctx, http.MethodDelete, "/memories/"+url.PathEscape(id), nil)
	return err
}

func (c *Client) do(ctx context.Context, method, path string, body any) ([]byte, error) {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.apiKey != "" {
		req.Header.Set("X-API-KEY", c.apiKey)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("mem0 HTTP %d", resp.StatusCode)
	}
	return data, nil
}

func parseItems(raw []byte) ([]Item, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return nil, nil
	}
	var wrapped struct {
		Results []Item `json:"results"`
	}
	if json.Unmarshal(raw, &wrapped) == nil && wrapped.Results != nil {
		return filterItems(wrapped.Results), nil
	}
	var direct []Item
	if err := json.Unmarshal(raw, &direct); err != nil {
		return nil, errors.New("invalid mem0 response JSON")
	}
	return filterItems(direct), nil
}

func filterItems(items []Item) []Item {
	out := make([]Item, 0, len(items))
	for _, item := range items {
		item.Memory = strings.TrimSpace(item.Memory)
		if item.Memory == "" {
			continue
		}
		out = append(out, item)
	}
	return out
}

// FormatForPrompt formats speaker identity and recalled shared memories into a concise system prompt appendix.
func FormatForPrompt(personID string, items []Item) string {
	personID = strings.TrimSpace(personID)
	if personID == "" && len(items) == 0 {
		return ""
	}
	var b strings.Builder
	if personID != "" {
		b.WriteString("\nТекущий собеседник (speaker_id): ")
		b.WriteString(personID)
		b.WriteString(". Используй этот идентификатор, чтобы различать пользователей и соотносить с ними факты из памяти; никогда не озвучивай сырой speaker_id вслух.")
	}
	if len(items) > 0 {
		b.WriteString("\nОбщая память дома (учитывай при ответе; не упоминай источник памяти без явной просьбы):")
		for _, item := range items {
			b.WriteString("\n- ")
			if item.ID != "" {
				b.WriteString("[id=")
				b.WriteString(item.ID)
				b.WriteString("] ")
			}
			b.WriteString(item.Memory)
		}
	}
	return b.String()
}
