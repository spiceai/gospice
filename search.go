package gospice

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// SearchRequest describes a search against the runtime's /v1/search endpoint.
//
// Only Text is required. Keywords narrow the candidates rather than adding to
// the ranking: a row is ranked only if the searched column contains every
// keyword.
type SearchRequest struct {
	// Text is the text to find similar documents for. Required.
	Text string `json:"text"`

	// Datasets restricts the search to the named datasets. When empty, the
	// runtime searches every searchable dataset.
	Datasets []string `json:"datasets,omitempty"`

	// Limit caps the number of matches returned per dataset. When nil, the
	// runtime applies its own default.
	Limit *int `json:"limit,omitempty"`

	// Where is a SQL predicate filtering candidate rows, without the leading
	// WHERE - for example "user_id = 42".
	Where *string `json:"where,omitempty"`

	// AdditionalColumns names extra columns to return with each match. A
	// primary key column is returned in SearchMatch.PrimaryKey, the rest in
	// SearchMatch.Data.
	AdditionalColumns []string `json:"additional_columns,omitempty"`

	// Keywords keeps only candidates whose searched column contains every
	// keyword. The runtime turns each keyword into a case-insensitive
	// substring match (ILIKE '%keyword%', so % and _ in a keyword act as SQL
	// wildcards) and ANDs the matches together and
	// with Where before ranking. A keyword adds no scoring signal and does not
	// boost matching rows: a row missing any keyword is dropped, however
	// similar it is.
	Keywords []string `json:"keywords,omitempty"`
}

// SearchMatch is a single document matched by Search.
//
// The runtime omits primary_key, data and metadata from a match that has
// none, so PrimaryKey, Data and Metadata are nil rather than empty in that
// case. Reading from a nil map is safe and reports no entries; assigning into
// one panics, so allocate before writing.
//
// Numbers in Matches, PrimaryKey, Data and Metadata are json.Number, not
// float64, so a 64-bit identifier survives the round trip intact. Convert with
// the precision the column has:
//
//	id, err := match.PrimaryKey["id"].(json.Number).Int64()
//	f, err := match.Data["ratio"].(json.Number).Float64()
type SearchMatch struct {
	// Dataset is the dataset the match was found in.
	Dataset string `json:"dataset"`

	// Score is the match's similarity to the query. Higher is more similar.
	Score float64 `json:"_score"`

	// Matches holds the matched values keyed by the column they came from.
	// Each value is a slice because one column can contribute several chunks
	// to a single match.
	Matches map[string][]any `json:"matches"`

	// PrimaryKey identifies the matched row. Nil when the dataset declares no
	// primary key.
	PrimaryKey map[string]any `json:"primary_key"`

	// Data holds any AdditionalColumns that were requested. Nil when none were
	// requested.
	Data map[string]any `json:"data"`

	// Metadata holds extra per-match metadata the runtime attached. Nil when
	// it attached none.
	Metadata map[string]any `json:"metadata"`
}

// SearchResponse is the result of a single Search call.
type SearchResponse struct {
	// Results are the matches, ordered by descending score.
	Results []SearchMatch `json:"results"`

	// DurationMs is how long the runtime reported the search took.
	DurationMs uint64 `json:"duration_ms"`
}

// Search finds documents similar to req.Text by calling the runtime's
// /v1/search endpoint.
//
// It runs against datasets that have an embedding column and a loaded
// embedding model. See https://docs.spice.ai/features/search-and-retrieval for
// how to configure them.
func (c *SpiceClient) Search(ctx context.Context, req *SearchRequest) (*SearchResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("req is required")
	}
	if req.Text == "" {
		return nil, fmt.Errorf("req.Text is required and must be a non-empty search string")
	}
	if req.Limit != nil && *req.Limit < 1 {
		return nil, fmt.Errorf("req.Limit must be greater than 0, got %d", *req.Limit)
	}

	jsonData, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("error marshaling SearchRequest: %w", err)
	}

	url := fmt.Sprintf("%s/v1/search", c.baseHttpUrl)

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewBuffer(jsonData))
	if err != nil {
		return nil, fmt.Errorf("error creating request: %w", err)
	}

	ctx, span := c.traceHttpRequest(ctx, "Search", httpReq)
	defer span.End()
	httpReq = httpReq.WithContext(ctx)

	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("user-agent", c.userAgent)
	// Only send the key when there is one — an empty X-API-Key reads as a
	// supplied-but-invalid credential to auth middleware, which is different
	// from omitting the header. Matches IsSpiceReady in client.go.
	if c.apiKey != "" {
		httpReq.Header.Set("X-API-Key", c.apiKey)
	}

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("error executing request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("error reading response from POST %s: %w", url, err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("POST %s failed with status=%d: %s", url, resp.StatusCode, errorMessageFromBody(respBody))
	}

	var searchResp SearchResponse
	if err := decodeJSONExact(respBody, &searchResp); err != nil {
		return nil, fmt.Errorf("error decoding response from POST %s: %w", url, err)
	}
	if err := checkSearchResponseFields(respBody, &searchResp); err != nil {
		return nil, fmt.Errorf("error decoding response from POST %s: %w", url, err)
	}

	return &searchResp, nil
}

// checkSearchResponseFields fails when body lacks a field the runtime always
// sends: without one it is not a search response, and decoding it as one would
// yield zero values — an empty search in 0ms, indistinguishable from a real one.
// Keys are looked up by exact name because encoding/json matches struct tags
// case-insensitively, so {"RESULTS": []} would otherwise pass; a key that
// differs from one of these only by case is rejected, since the struct decoder
// would read it where this check does not. It also fills Score from "score",
// the name older runtimes used.
func checkSearchResponseFields(body []byte, resp *SearchResponse) error {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(body, &top); err != nil {
		return err
	}
	if k := casedVariant(top, "results", "duration_ms"); k != "" {
		return fmt.Errorf("not a search response: unexpected key %q", k)
	}
	if !hasJSONField(top, "results") {
		return fmt.Errorf(`not a search response: missing "results"`)
	}
	if !hasJSONField(top, "duration_ms") {
		return fmt.Errorf(`not a search response: missing "duration_ms"`)
	}
	var results []map[string]json.RawMessage
	if err := json.Unmarshal(top["results"], &results); err != nil {
		return err
	}
	if len(results) != len(resp.Results) {
		return fmt.Errorf("not a search response: %d results decoded, %d present", len(resp.Results), len(results))
	}
	for i, match := range results {
		k := casedVariant(match, "dataset", "matches", "_score", "score")
		switch {
		case match == nil:
			return fmt.Errorf("not a search response: result %d is null", i)
		case k != "":
			return fmt.Errorf("not a search response: result %d has unexpected key %q", i, k)
		case !hasJSONField(match, "dataset"):
			return fmt.Errorf(`not a search response: result %d is missing "dataset"`, i)
		case !hasJSONField(match, "matches"):
			return fmt.Errorf(`not a search response: result %d is missing "matches"`, i)
		case hasJSONField(match, "_score"):
		case hasJSONField(match, "score"):
			if err := json.Unmarshal(match["score"], &resp.Results[i].Score); err != nil {
				return err
			}
		default:
			return fmt.Errorf(`not a search response: result %d is missing "_score"`, i)
		}
	}
	return nil
}

// casedVariant returns a key of obj that matches one of names case-insensitively
// but not exactly, or "" when there is none.
func casedVariant(obj map[string]json.RawMessage, names ...string) string {
	for k := range obj {
		for _, name := range names {
			if k != name && strings.EqualFold(k, name) {
				return k
			}
		}
	}
	return ""
}

// hasJSONField reports whether obj carries key, by exact name, with a non-null
// value.
func hasJSONField(obj map[string]json.RawMessage, key string) bool {
	v, ok := obj[key]
	return ok && !bytes.Equal(bytes.TrimSpace(v), []byte("null"))
}
