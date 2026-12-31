package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
)

// maxResponse bounds how much of one response the CLI reads, so a
// misconfigured URL pointing at a large file cannot exhaust memory.
const maxResponse = 32 << 20

// APIError is an error answer from the admin API. Run prints it and returns
// ExitError.
type APIError struct {
	Status  int    // the HTTP status
	Code    string // the code in the answer's body, such as "not_found"; empty when the body has none
	Message string // what went wrong: the message in the body, or the CLI's own words

	forward *forwardJSON // the list of a refusal to go back over what a run gave back
}

// Error is the status, the code and the message in one line.
func (e *APIError) Error() string {
	if e.Code == "" {
		return fmt.Sprintf("admin API: HTTP %d: %s", e.Status, e.Message)
	}
	return fmt.Sprintf("admin API: HTTP %d %s: %s", e.Status, e.Code, e.Message)
}

// api is the admin JSON API at one base URL, with the headers that
// authenticate the caller.
type api struct {
	base       string // scheme://host/path, no trailing slash
	headers    http.Header
	httpClient *http.Client
}

// newAPI parses base, which is where the app mounted admin.NewHandler
// (for example https://app.example.com/admin).
func newAPI(base string, headers http.Header, httpClient *http.Client) (*api, error) {
	if base == "" {
		return nil, errors.New("no admin URL: pass --url or set " + EnvURL)
	}
	u, err := url.Parse(base)
	if err != nil {
		return nil, errors.New("the admin URL does not parse: want http(s)://host/path")
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("admin URL %q: want http(s)://host/path", redact(u))
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("admin URL %q: give the mount point without a query or fragment", redact(u))
	}
	return &api{base: strings.TrimSuffix(base, "/"), headers: headers, httpClient: httpClient}, nil
}

// call sends one request. path is relative to the base, already
// escaped, and may carry a query string; body, when not nil, is sent as
// JSON. The raw response body is returned on a 2xx answer; any other
// answer is an *APIError.
func (a *api) call(ctx context.Context, method, path string, body any) ([]byte, error) {
	if err := checkSegments(path); err != nil {
		return nil, err
	}
	var content io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		content = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, a.base+"/"+strings.TrimPrefix(path, "/"), content)
	if err != nil {
		return nil, err
	}
	for k, vs := range a.headers {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	req.Header.Set("Accept", "application/json")
	if method != http.MethodGet {
		// The admin API refuses a write without this type (its CSRF
		// guard), so every write sends it, with an empty object when the
		// route takes no body.
		req.Header.Set("Content-Type", "application/json")
		if content == nil {
			req.Body = io.NopCloser(strings.NewReader("{}"))
			req.ContentLength = 2
		}
	}
	res, err := a.httpClient.Do(req)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			if u, perr := url.Parse(urlErr.URL); perr == nil {
				urlErr.URL = redact(u)
			}
		}
		return nil, err
	}
	// The body is read in full below; a close error after that changes nothing.
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(res.Body, maxResponse))
	if err != nil {
		return nil, err
	}
	if res.StatusCode/100 != 2 {
		e := &APIError{Status: res.StatusCode, Message: http.StatusText(res.StatusCode)}
		var errorBody struct {
			Error struct {
				Code, Message string
				Forward       *forwardJSON
			} `json:"error"`
		}
		if json.Unmarshal(b, &errorBody) == nil && errorBody.Error.Code != "" {
			e.Code, e.Message, e.forward = errorBody.Error.Code, errorBody.Error.Message, errorBody.Error.Forward
			if e.forward != nil { // its list is printed below it, whole
				e.Message = "a run only goes forward once something of it was given back"
			}
		}
		if res.StatusCode/100 == 3 {
			e.Message = "the admin API answered with a redirect, which the CLI does not follow (a login page? check --url and --token)"
		}
		return nil, e
	}
	if mediaType, _, err := mime.ParseMediaType(res.Header.Get("Content-Type")); err != nil || mediaType != "application/json" {
		return nil, errors.New("the admin API answered something that is not JSON (is --url the admin mount?)")
	}
	return b, nil
}

// noRedirects is a copy of httpClient that never follows a redirect: a redirect
// (to a login page, or to another host that should not get the caller's
// headers) is answered as an error, never read as a success.
func noRedirects(httpClient *http.Client) *http.Client {
	c := *httpClient
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &c
}

// redactURL is s without its user and password; a value that does not
// parse is not shown at all.
func redactURL(s string) string {
	u, err := url.Parse(s)
	if err != nil {
		return "(not shown)"
	}
	return redact(u)
}

// redact is u without its user, password, query and fragment, for error
// and help text: a token passed as ?token=X or #token=X must not be
// printed any more than one passed as user:password@.
func redact(u *url.URL) string {
	c := *u
	c.User = nil
	c.RawQuery, c.ForceQuery = "", false
	c.Fragment, c.RawFragment = "", ""
	return c.String()
}

// get calls GET path and decodes the answer into v, returning the raw
// body too for --json.
func (a *api) get(ctx context.Context, path string, v any) ([]byte, error) {
	return a.do(ctx, http.MethodGet, path, nil, v)
}

// do calls method path with body and decodes the answer into v.
func (a *api) do(ctx context.Context, method, path string, body, v any) ([]byte, error) {
	b, err := a.call(ctx, method, path, body)
	if err != nil {
		return nil, err
	}
	if v != nil {
		if err := json.Unmarshal(b, v); err != nil {
			return nil, fmt.Errorf("admin API answered something that is not its JSON (is --url the admin mount?): %w", err)
		}
	} else if !json.Valid(b) {
		// An answer only printed under --json is still checked: --json
		// prints JSON or nothing.
		return nil, errors.New("admin API answered something that is not JSON (is --url the admin mount?)")
	}
	return b, nil
}

// checkSegments refuses a path with a "." or ".." segment: a run id, flow
// or name given as "." or ".." would be resolved away by the URL and call
// another route (runs/.. is the run list, not a run).
func checkSegments(path string) error {
	p, _, _ := strings.Cut(path, "?")
	for _, seg := range strings.Split(p, "/") {
		if seg == "." || seg == ".." {
			return usagef("%q is not a run id, flow or name", seg)
		}
	}
	return nil
}
