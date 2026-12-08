package eventsourced

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
)

// HTTPTransport talks to the same REST endpoints as the TypeScript engines:
// POST an array of OutboundEvent, GET ?since=N for a PullResponse.
type HTTPTransport struct {
	PushURL string
	PullURL string
	// Headers is called for every request, e.g. to refresh an auth token.
	Headers func(ctx context.Context) (map[string]string, error)
	Client  *http.Client
}

func (h HTTPTransport) client() *http.Client {
	if h.Client != nil {
		return h.Client
	}
	return http.DefaultClient
}

func (h HTTPTransport) headers(ctx context.Context) (map[string]string, error) {
	if h.Headers == nil {
		return nil, nil
	}
	return h.Headers(ctx)
}

func (h HTTPTransport) Push(ctx context.Context, events []OutboundEvent) (PushResponse, error) {
	var response PushResponse
	if h.PushURL == "" || len(events) == 0 {
		return response, nil
	}
	body, err := json.Marshal(events)
	if err != nil {
		return response, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, h.PushURL, bytes.NewReader(body))
	if err != nil {
		return response, err
	}
	request.Header.Set("Content-Type", "application/json")
	if err := applyHeaders(request, h.headers); err != nil {
		return response, err
	}
	return response, doJSON(h.client(), request, &response)
}

func (h HTTPTransport) Pull(ctx context.Context, since int64) (PullResponse, error) {
	var response PullResponse
	if h.PullURL == "" {
		return response, nil
	}
	separator := "?"
	if containsQuery(h.PullURL) {
		separator = "&"
	}
	endpoint := h.PullURL + separator + "since=" + url.QueryEscape(strconv.FormatInt(since, 10))
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return response, err
	}
	request.Header.Set("Accept", "application/json")
	if err := applyHeaders(request, h.headers); err != nil {
		return response, err
	}
	return response, doJSON(h.client(), request, &response)
}

func containsQuery(endpoint string) bool {
	for index, character := range endpoint {
		if character == '#' {
			return false
		}
		if character == '?' && index < len(endpoint)-1 {
			return true
		}
	}
	return false
}

func applyHeaders(request *http.Request, resolve func(context.Context) (map[string]string, error)) error {
	headers, err := resolve(request.Context())
	if err != nil {
		return err
	}
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	return nil
}

func doJSON(client *http.Client, request *http.Request, into any) error {
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 32<<20))
	if err != nil {
		return err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return &HTTPError{Status: response.StatusCode, Body: string(body)}
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	if err := decoder.Decode(into); err != nil {
		return fmt.Errorf("es: decode sync response: %w", err)
	}
	return nil
}
