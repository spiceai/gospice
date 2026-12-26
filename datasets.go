package gospice

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	neturl "net/url"
	"strings"
	"unicode/utf8"
)

type RefreshMode string

const (
	RefreshModeFull   RefreshMode = "full"
	RefreshModeAppend RefreshMode = "append"
)

type DatasetRefreshRequest struct {
	RefreshSQL *string      `json:"refresh_sql,omitempty"`
	Mode       *RefreshMode `json:"refresh_mode,omitempty"`
	MaxJitter  *string      `json:"refresh_jitter_max,omitempty"`
}

// RefreshDataset refreshes an accelerated dataset through
// POST /v1/datasets/{dataset}/acceleration/refresh.
//
// The name is sent as one escaped path segment, so it always names the dataset
// it spells. A name that could reach another route instead — empty, "." or
// "..", containing '/', '\' or '%', or not valid UTF-8 — returns an error
// before any request is sent.
func (c *SpiceClient) RefreshDataset(ctx context.Context, dataset string, opts *DatasetRefreshRequest) error {
	segment, err := datasetPathSegment(dataset)
	if err != nil {
		return err
	}

	var jsonData []byte
	if opts == nil {
		jsonData = []byte("{}")
	} else {
		jsonData, err = json.Marshal(opts)
		if err != nil {
			return fmt.Errorf("error marshaling DatasetRefreshRequest opts: %w", err)
		}
	}

	body := bytes.NewBuffer(jsonData)
	url := fmt.Sprintf("%s/v1/datasets/%s/acceleration/refresh", c.baseHttpUrl, segment)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, body)
	if err != nil {
		return fmt.Errorf("error creating request: %w", err)
	}

	ctx, span := c.traceHttpRequest(ctx, "RefreshDataset", req)
	defer span.End()
	req = req.WithContext(ctx)

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("user-agent", c.userAgent)
	// Only send the key when there is one — an empty X-API-Key reads as a
	// supplied-but-invalid credential to auth middleware, which is different
	// from omitting the header. Matches IsSpiceReady in client.go.
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("error executing request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("POST %s failed with status=%d: %s", url, resp.StatusCode, runtimeErrorMessage(resp))
	}

	return nil
}

// datasetPathSegment escapes a dataset name as a single URL path segment.
//
// The name is caller input that reaches the runtime inside the request path.
// Formatted in as-is, '/', '?' and '#' change the route and ".." is resolved
// away, so "orders/acceleration/refresh#" refreshed orders and returned nil.
// '/' and '\' are rejected rather than escaped because a proxy that decodes
// the path before routing turns %2F back into a separator, and '%' is rejected
// so a second decode cannot produce one. Matches spice-java's refreshDataset.
func datasetPathSegment(dataset string) (string, error) {
	if dataset == "" {
		return "", fmt.Errorf("dataset is required: pass the dataset's name")
	}
	if dataset == "." || dataset == ".." || strings.ContainsAny(dataset, "/\\%") {
		return "", fmt.Errorf("dataset name %q cannot be sent in a request path: it is \".\" or \"..\", or contains '/', '\\' or '%%'", dataset)
	}
	if !utf8.ValidString(dataset) {
		return "", fmt.Errorf("dataset name %q is not valid UTF-8", dataset)
	}
	return neturl.PathEscape(dataset), nil
}
