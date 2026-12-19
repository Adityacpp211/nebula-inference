package client

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/adityasatwar321/nebula/packages/version"
)

// Exit codes documented in docs/api.md §5.
const (
	ExitOK        = 0
	ExitUser      = 2
	ExitAuth      = 3
	ExitNotFound  = 4
	ExitConflict  = 5
	ExitServerErr = 10
)

// APIError is a structured error returned by the NEBULA API.
type APIError struct {
	Status  int
	Code    string
	Type    string
	Message string
	Param   string
}

func (e *APIError) Error() string {
	var b strings.Builder
	if e.Code != "" {
		b.WriteString(e.Code)
	} else {
		fmt.Fprintf(&b, "http_%d", e.Status)
	}
	if e.Message != "" {
		b.WriteString(": ")
		b.WriteString(e.Message)
	}
	if e.Param != "" {
		fmt.Fprintf(&b, " (param: %s)", e.Param)
	}
	return b.String()
}

// ExitCode maps an error to the documented CLI exit code.
func ExitCode(err error) int {
	if err == nil {
		return ExitOK
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		switch apiErr.Status {
		case http.StatusBadRequest, http.StatusUnprocessableEntity:
			return ExitUser
		case http.StatusUnauthorized, http.StatusForbidden:
			return ExitAuth
		case http.StatusNotFound:
			return ExitNotFound
		case http.StatusConflict:
			return ExitConflict
		default:
			if apiErr.Status >= 500 {
				return ExitServerErr
			}
			return ExitUser
		}
	}
	var userErr *UserError
	if errors.As(err, &userErr) {
		return ExitUser
	}
	return ExitServerErr
}

// UserError represents invalid CLI arguments or missing local inputs.
type UserError struct {
	Message string
}

func (e *UserError) Error() string { return e.Message }

// Client is a thin HTTP client over the NEBULA control plane and gateway APIs.
type Client struct {
	BaseURL     string
	APIKey      string
	Org         string
	HTTP        *http.Client
	Stderr      io.Writer
	WarnOnSkew  bool
	skewWarned  bool
	UserAgent   string
}

// New constructs a Client with sane timeouts.
func New(baseURL, apiKey, org string, stderr io.Writer) *Client {
	if stderr == nil {
		stderr = os.Stderr
	}
	info := version.Get("nebula-cli")
	return &Client{
		BaseURL:    strings.TrimRight(baseURL, "/"),
		APIKey:     apiKey,
		Org:        org,
		HTTP:       &http.Client{Timeout: 30 * time.Second},
		Stderr:     stderr,
		WarnOnSkew: true,
		UserAgent:  info.Short(),
	}
}

func (c *Client) checkSkew(resp *http.Response) {
	if !c.WarnOnSkew || c.skewWarned || resp == nil {
		return
	}
	peer := resp.Header.Get("X-Nebula-Contract")
	if msg, mismatch := version.ContractSkew(peer); mismatch {
		c.skewWarned = true
		_, _ = fmt.Fprintf(c.Stderr, "warning: %s\n", msg)
	}
}

// DoJSON performs an HTTP request, optionally sending a JSON body and decoding
// the JSON response into out.
func (c *Client) DoJSON(ctx context.Context, method, path string, query url.Values, body any, out any) (http.Header, int, error) {
	u := c.BaseURL + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}

	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, 0, fmt.Errorf("encode request: %w", err)
		}
		r = bytes.NewReader(b)
	}

	req, err := http.NewRequestWithContext(ctx, method, u, r)
	if err != nil {
		return nil, 0, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.APIKey)
	}
	if c.Org != "" {
		req.Header.Set("X-Nebula-Org", c.Org)
	}
	if c.UserAgent != "" {
		req.Header.Set("User-Agent", c.UserAgent)
	}

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("request %s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	c.checkSkew(resp)

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.Header, resp.StatusCode, fmt.Errorf("read response: %w", err)
	}

	if resp.StatusCode >= 400 {
		return resp.Header, resp.StatusCode, parseAPIError(resp.StatusCode, respBody)
	}

	if out != nil && len(bytes.TrimSpace(respBody)) > 0 {
		if err := json.Unmarshal(respBody, out); err != nil {
			return resp.Header, resp.StatusCode, fmt.Errorf("decode response: %w", err)
		}
	}
	return resp.Header, resp.StatusCode, nil
}

// StreamSSE connects to an SSE endpoint and invokes onData for each `data:` payload.
func (c *Client) StreamSSE(ctx context.Context, path string, query url.Values, onData func(string) error) error {
	u := c.BaseURL + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	if c.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.APIKey)
	}
	if c.Org != "" {
		req.Header.Set("X-Nebula-Org", c.Org)
	}
	if c.UserAgent != "" {
		req.Header.Set("User-Agent", c.UserAgent)
	}

	// Streaming connections must not inherit a 30s client timeout.
	streamClient := &http.Client{Transport: c.HTTP.Transport}
	resp, err := streamClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	c.checkSkew(resp)

	if resp.StatusCode >= 400 {
		b, _ := io.ReadAll(resp.Body)
		return parseAPIError(resp.StatusCode, b)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		if strings.HasPrefix(line, "data:") {
			payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if payload == "[DONE]" {
				return nil
			}
			if err := onData(payload); err != nil {
				return err
			}
		}
	}
	return scanner.Err()
}

// ComputeSHA256 returns the lowercase hex SHA-256 digest and byte size of a file.
func ComputeSHA256(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// UploadFile performs a direct PUT upload to a presigned URL with progress reporting.
func (c *Client) UploadFile(ctx context.Context, uploadURL string, headers map[string]string, filePath string, showProgress bool) error {
	f, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	stat, err := f.Stat()
	if err != nil {
		return err
	}
	total := stat.Size()

	var body io.Reader = f
	if showProgress && total > 0 {
		body = &progressReader{r: f, total: total, w: c.Stderr}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, uploadURL, body)
	if err != nil {
		return err
	}
	req.ContentLength = total
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	uploadClient := &http.Client{Transport: c.HTTP.Transport}
	resp, err := uploadClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if showProgress && total > 0 {
		_, _ = fmt.Fprintln(c.Stderr)
	}
	if resp.StatusCode >= 400 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return &APIError{Status: resp.StatusCode, Code: "upload_failed", Message: strings.TrimSpace(string(b))}
	}
	return nil
}

type progressReader struct {
	r     io.Reader
	total int64
	read  int64
	last  time.Time
	w     io.Writer
}

func (p *progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	p.read += int64(n)
	now := time.Now()
	if err == io.EOF || now.Sub(p.last) > 200*time.Millisecond {
		p.last = now
		pct := float64(p.read) / float64(p.total) * 100
		_, _ = fmt.Fprintf(p.w, "\ruploading: %5.1f%% (%d / %d bytes)", pct, p.read, p.total)
	}
	return n, err
}

func parseAPIError(status int, body []byte) error {
	var env struct {
		Error struct {
			Type    string `json:"type"`
			Code    string `json:"code"`
			Message string `json:"message"`
			Param   string `json:"param"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &env); err == nil && (env.Error.Code != "" || env.Error.Message != "") {
		return &APIError{
			Status:  status,
			Type:    env.Error.Type,
			Code:    env.Error.Code,
			Message: env.Error.Message,
			Param:   env.Error.Param,
		}
	}
	msg := strings.TrimSpace(string(body))
	if len(msg) > 240 {
		msg = msg[:240] + "..."
	}
	return &APIError{Status: status, Message: msg}
}
