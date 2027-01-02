// Package azblob implements the conditional store over Azure Blob Storage GPv2
// flat-namespace Block Blobs using the REST API (x-ms-version 2025-11-05).
package azblob

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

// APIVersion is the Azure Blob REST service version requested on every call.
const APIVersion = "2025-11-05"

// Config configures an Azure Blob Storage conditional store client.
type Config struct {
	Endpoint    string
	Account     string
	Container   string
	Prefix      string
	AccountKey  string // Base64 Shared Key; optional if BearerToken or Token is set.
	BearerToken string // Microsoft Entra ID bearer token.
	Token       *TokenSource
}

var (
	_ store.Store       = (*Client)(nil)
	_ store.Opener      = (*Client)(nil)
	_ store.RangeOpener = (*Client)(nil)
)

// Client implements store.Store over Azure Block Blobs via single-request Put Blob.
type Client struct {
	httpClient *http.Client
	endpoint   string
	account    string
	container  string
	prefix     string
	sharedKey  []byte
	token      string
	tokens     *TokenSource
	skewNS     atomic.Int64
	skewSeen   atomic.Bool
}

// New constructs an Azure Blob Storage adapter client.
func New(cfg Config) (*Client, error) {
	if cfg.Container == "" || (cfg.AccountKey == "" && cfg.BearerToken == "" && cfg.Token == nil) {
		return nil, errors.New("expected Azure container and Shared Key or bearer token")
	}
	if cfg.Token != nil && (cfg.AccountKey != "" || cfg.BearerToken != "") {
		return nil, errors.New("azure Token cannot be combined with Shared Key or bearer token")
	}
	if cfg.Endpoint == "" {
		if cfg.Account == "" {
			return nil, errors.New("expected Azure endpoint or storage account")
		}
		cfg.Endpoint = "https://" + cfg.Account + ".blob.core.windows.net"
	}
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "127.0.0.1" || u.Hostname() == "localhost"))) {
		return nil, errors.New("invalid Azure endpoint URL")
	}
	if cfg.AccountKey != "" && cfg.Account == "" {
		return nil, errors.New("azure storage account name is required with Shared Key")
	}
	var key []byte
	if cfg.AccountKey != "" {
		key, err = base64.StdEncoding.DecodeString(strings.TrimSpace(cfg.AccountKey))
		if err != nil {
			return nil, errors.New("azure storage key must be valid base64")
		}
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.IdleConnTimeout = 30 * time.Second
	tr.MaxIdleConns = 512
	tr.MaxIdleConnsPerHost = 256
	return &Client{
		httpClient: &http.Client{
			Transport: tr,
			Timeout:   10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		endpoint:  strings.TrimRight(cfg.Endpoint, "/"),
		account:   cfg.Account,
		container: cfg.Container,
		prefix:    cfg.Prefix,
		sharedKey: key,
		token:     cfg.BearerToken,
		tokens:    cfg.Token,
	}, nil
}

// ClockSkew returns passively observed local-minus-Azure HTTP Date skew.
func (c *Client) ClockSkew() (time.Duration, bool) {
	if !c.skewSeen.Load() {
		return 0, false
	}
	return time.Duration(c.skewNS.Load()), true
}

// ContentionPause returns the retry delay for Azure ETag conflicts.
func (c *Client) ContentionPause() time.Duration { return 50 * time.Millisecond }

var validQuotedETag = regexp.MustCompile(`^"[!#-~]+"$`)

func normalizeETag(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if !strings.HasPrefix(raw, `"`) {
		raw = `"` + raw + `"`
	}
	return raw
}

type azureError struct {
	Code    string `xml:"Code"`
	Message string `xml:"Message"`
}

func parseErrorCode(resp *http.Response) string {
	if code := resp.Header.Get("x-ms-error-code"); code != "" {
		return code
	}
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	var parsed azureError
	_ = xml.Unmarshal(data, &parsed)
	return parsed.Code
}

func (c *Client) recordSkew(resp *http.Response) {
	if resp == nil {
		return
	}
	if raw := resp.Header.Get("Date"); raw != "" {
		if serverTime, err := http.ParseTime(raw); err == nil {
			c.skewNS.Store(int64(time.Since(serverTime)))
			c.skewSeen.Store(true)
		}
	}
}

func (c *Client) blobURL(key string, query url.Values) string {
	u := c.endpoint + "/" + c.container
	if key != "" {
		u += "/" + c.prefix + key
	}
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	return u
}

// authorize signs req. It fails only if no valid token is available. Call it before
// do, so that this error is not mistaken for a lost reply.
func (c *Client) authorize(ctx context.Context, req *http.Request, contentLength int64) error {
	if c.tokens == nil {
		c.authorizeAt(req, contentLength, time.Now().UTC())
		return nil
	}
	token, err := c.tokens.get(ctx)
	if err != nil {
		return err
	}
	c.authorizeAt(req, contentLength, time.Now().UTC())
	req.Header.Set("Authorization", "Bearer "+token)
	return nil
}

func (c *Client) authorizeAt(req *http.Request, contentLength int64, now time.Time) {
	req.Header.Set("x-ms-date", now.UTC().Format(http.TimeFormat))
	req.Header.Set("x-ms-version", APIVersion)
	if len(c.sharedKey) == 0 {
		req.Header.Set("Authorization", "Bearer "+c.token)
		return
	}
	cl := ""
	if contentLength > 0 {
		cl = strconv.FormatInt(contentLength, 10)
	}
	var msHeaders []string
	for k, vals := range req.Header {
		lk := strings.ToLower(k)
		if strings.HasPrefix(lk, "x-ms-") {
			msHeaders = append(msHeaders, lk+":"+strings.Join(vals, ","))
		}
	}
	sort.Strings(msHeaders)
	escapedPath := req.URL.EscapedPath()
	if !strings.HasPrefix(escapedPath, "/") {
		escapedPath = "/" + escapedPath
	}
	canonResource := "/" + c.account + escapedPath
	q := req.URL.Query()
	lowerQ := make(map[string][]string, len(q))
	for k, vals := range q {
		lk := strings.ToLower(k)
		lowerQ[lk] = append(lowerQ[lk], vals...)
	}
	qKeys := make([]string, 0, len(lowerQ))
	for k := range lowerQ {
		qKeys = append(qKeys, k)
	}
	sort.Strings(qKeys)
	for _, k := range qKeys {
		vals := lowerQ[k]
		sort.Strings(vals)
		canonResource += "\n" + k + ":" + strings.Join(vals, ",")
	}
	stringToSign := strings.Join([]string{
		req.Method,
		req.Header.Get("Content-Encoding"),
		req.Header.Get("Content-Language"),
		cl,
		req.Header.Get("Content-MD5"),
		req.Header.Get("Content-Type"),
		"", // Date (using x-ms-date)
		req.Header.Get("If-Modified-Since"),
		req.Header.Get("If-Match"),
		req.Header.Get("If-None-Match"),
		req.Header.Get("If-Unmodified-Since"),
		req.Header.Get("Range"),
		strings.Join(msHeaders, "\n"),
		canonResource,
	}, "\n")
	mac := hmac.New(sha256.New, c.sharedKey)
	mac.Write([]byte(stringToSign))
	sig := base64.StdEncoding.EncodeToString(mac.Sum(nil))
	req.Header.Set("Authorization", "SharedKey "+c.account+":"+sig)
}

// do sends an authorized request.
func (c *Client) do(ctx context.Context, req *http.Request, long bool) (*http.Response, error) {
	client := c.httpClient
	if long {
		client = &http.Client{Transport: c.httpClient.Transport, CheckRedirect: c.httpClient.CheckRedirect, Timeout: 5 * time.Minute}
	}
	resp, err := client.Do(req.WithContext(ctx))
	c.recordSkew(resp)
	return resp, err
}

// throttled reports whether Azure asked for a slower request rate. It documents
// 503 ServerBusy and 500 OperationTimedOut, and either may hide an applied write.
func throttled(status int, code string) bool {
	return status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable ||
		status == http.StatusInternalServerError && code == "OperationTimedOut"
}

// retry sends an idempotent request without a body, again while Azure throttles.
// It closes the response and returns its error code unless the status is 2xx. A
// throttled response also returns ErrThrottled.
func (c *Client) retry(ctx context.Context, req *http.Request, long bool) (*http.Response, string, error) {
	for attempt := 0; ; attempt++ {
		if err := c.authorize(ctx, req, 0); err != nil {
			return nil, "", err
		}
		resp, err := c.do(ctx, req, long)
		if err != nil || resp.StatusCode/100 == 2 {
			return resp, "", err
		}
		code := parseErrorCode(resp)
		resp.Body.Close()
		if !throttled(resp.StatusCode, code) {
			return resp, code, nil
		}
		wait, ok := store.ThrottleWait(ctx, attempt)
		if !ok {
			return nil, "", fmt.Errorf("%w: azure %s %s: %d %s", store.ErrThrottled, req.Method, req.URL.Path, resp.StatusCode, code)
		}
		select {
		case <-ctx.Done():
			return nil, "", errors.Join(store.ErrThrottled, ctx.Err())
		case <-time.After(wait):
		}
	}
}

// Open streams a block blob; callers must close the body.
func (c *Client) Open(ctx context.Context, key string) (io.ReadCloser, string, error) {
	req, err := http.NewRequest(http.MethodGet, c.blobURL(key, nil), nil)
	if err != nil {
		return nil, "", err
	}
	resp, code, err := c.retry(ctx, req, store.IsSnapshot(key))
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode == http.StatusNotFound && (code == "" || code == "BlobNotFound") {
		return nil, "", store.ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, "", fmt.Errorf("azure GET %s: %d %s", key, resp.StatusCode, code)
	}
	version := normalizeETag(resp.Header.Get("ETag"))
	if !validQuotedETag.MatchString(version) {
		resp.Body.Close()
		return nil, "", errors.New("invalid Azure GET ETag")
	}
	return resp.Body, version, nil
}

// OpenRange streams a bounded byte range [offset, offset+length) using HTTP Range.
func (c *Client) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if offset < 0 || length <= 0 {
		return nil, errors.New("invalid byte range")
	}
	req, err := http.NewRequest(http.MethodGet, c.blobURL(key, nil), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))
	resp, code, err := c.retry(ctx, req, store.IsSnapshot(key))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound && (code == "" || code == "BlobNotFound") {
		return nil, store.ErrNotFound
	}
	if resp.StatusCode == http.StatusPartialContent {
		return limitedReadCloser{Reader: io.LimitReader(resp.Body, length), Closer: resp.Body}, nil
	}
	if resp.StatusCode == http.StatusOK && offset == 0 && resp.ContentLength == length {
		return limitedReadCloser{Reader: io.LimitReader(resp.Body, length), Closer: resp.Body}, nil
	}
	resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		return nil, store.ErrRangeUnsupported
	}
	return nil, fmt.Errorf("azure GET range %s: %d %s", key, resp.StatusCode, code)
}

type limitedReadCloser struct {
	io.Reader
	io.Closer
}

// Get reads a blob bounded by its key-kind limit.
func (c *Client) Get(ctx context.Context, key string) ([]byte, string, error) {
	r, version, err := c.Open(ctx, key)
	if err != nil {
		return nil, "", err
	}
	defer r.Close()
	body, err := io.ReadAll(io.LimitReader(r, store.MaxObjectBytes(key)+1))
	if int64(len(body)) > store.MaxObjectBytes(key) {
		return nil, "", errors.New("oversized Azure blob")
	}
	return body, version, err
}

// PutIfAbsent creates a block blob only when it does not exist.
func (c *Client) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	return c.put(ctx, key, bytes.NewReader(body), int64(len(body)), "", "*")
}

// PutIfMatch replaces a block blob only when its ETag equals version.
func (c *Client) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	if !validQuotedETag.MatchString(version) {
		return "", false, errors.New("invalid Azure If-Match ETag")
	}
	return c.put(ctx, key, bytes.NewReader(body), int64(len(body)), version, "")
}

// PutSnapshot uploads a create-only snapshot blob via a single Put Blob request.
func (c *Client) PutSnapshot(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	if !strings.HasPrefix(key, "data/do/") || !store.IsSnapshot(key) ||
		size <= 0 || size > store.MaxSnapshotBytes {
		return false, errors.New("invalid snapshot")
	}
	src, ok := body.(io.ReaderAt)
	if !ok {
		return false, errors.New("azure snapshot body must implement io.ReaderAt")
	}
	_, ok, err := c.sendPut(ctx, key, src, size, "", "*")
	return ok, err
}

func (c *Client) put(ctx context.Context, key string, body io.ReaderAt, size int64, match, absent string) (string, bool, error) {
	if size > store.MaxObjectBytes(key) {
		return "", false, errors.New("oversized Azure blob")
	}
	return c.sendPut(ctx, key, body, size, match, absent)
}

// sendPut gives every attempt its own reader over body. The transport closes a
// request body, and may still read it after an early response.
func (c *Client) sendPut(ctx context.Context, key string, body io.ReaderAt, size int64, match, absent string) (string, bool, error) {
	if len(c.prefix)+len(key) > 1024 {
		return "", false, errors.New("oversized Azure blob key")
	}
	long := store.IsSnapshot(key)
	for attempt := 0; ; attempt++ {
		req, err := http.NewRequest(http.MethodPut, c.blobURL(key, nil), nil)
		if err != nil {
			return "", false, err
		}
		if size > 0 {
			req.ContentLength = size
			req.GetBody = func() (io.ReadCloser, error) {
				return io.NopCloser(io.NewSectionReader(body, 0, size)), nil
			}
			req.Body, _ = req.GetBody()
		}
		req.Header.Set("x-ms-blob-type", "BlockBlob")
		if match != "" {
			req.Header.Set("If-Match", match)
		}
		if absent != "" {
			req.Header.Set("If-None-Match", absent)
		}
		if err := c.authorize(ctx, req, size); err != nil {
			return "", false, err
		}
		resp, err := c.do(ctx, req, long)
		if err != nil {
			return "", false, errors.Join(store.ErrOutcomeUnknown, err)
		}
		if resp.StatusCode == http.StatusCreated {
			version := normalizeETag(resp.Header.Get("ETag"))
			resp.Body.Close()
			if !validQuotedETag.MatchString(version) {
				return "", false, store.ErrOutcomeUnknown
			}
			return version, true, nil
		}
		code := parseErrorCode(resp)
		resp.Body.Close()
		if (absent != "" && resp.StatusCode == http.StatusConflict && code == "BlobAlreadyExists") ||
			(resp.StatusCode == http.StatusPreconditionFailed && code == "ConditionNotMet") {
			return "", false, nil
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
			wait := time.Second<<attempt + rand.N(250*time.Millisecond)
			select {
			case <-ctx.Done():
				return "", false, errors.Join(store.ErrThrottled, ctx.Err())
			case <-time.After(wait):
			}
			continue
		}
		err = fmt.Errorf("azure PUT %s: %d %s", key, resp.StatusCode, code)
		if throttled(resp.StatusCode, code) {
			err = errors.Join(store.ErrThrottled, err)
		}
		if resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode >= 500 {
			err = errors.Join(store.ErrOutcomeUnknown, err)
		}
		return "", false, err
	}
}

type listBlobsResult struct {
	Blobs []struct {
		Name       string `xml:"Name"`
		Properties struct {
			ContentLength int64  `xml:"Content-Length"`
			LastModified  string `xml:"Last-Modified"`
		} `xml:"Properties"`
	} `xml:"Blobs>Blob"`
	NextMarker string `xml:"NextMarker"`
}

// List collects all blobs under prefix.
func (c *Client) List(ctx context.Context, prefix string) ([]store.ObjectMeta, error) {
	var items []store.ObjectMeta
	err := c.Walk(ctx, prefix, func(item store.ObjectMeta) error {
		items = append(items, item)
		return nil
	})
	return items, err
}

// Walk streams flat List Blobs pages under prefix until NextMarker is empty.
func (c *Client) Walk(ctx context.Context, prefix string, visit func(store.ObjectMeta) error) error {
	full := c.prefix + prefix
	marker := ""
	for {
		q := url.Values{
			"restype":    {"container"},
			"comp":       {"list"},
			"prefix":     {full},
			"maxresults": {"1000"},
		}
		if marker != "" {
			q.Set("marker", marker)
		}
		req, err := http.NewRequest(http.MethodGet, c.blobURL("", q), nil)
		if err != nil {
			return err
		}
		resp, code, err := c.retry(ctx, req, false)
		if err != nil {
			return err
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return fmt.Errorf("azure LIST %s: %d %s", prefix, resp.StatusCode, code)
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
		resp.Body.Close()
		if err != nil {
			return err
		}
		var page listBlobsResult
		if err := xml.Unmarshal(data, &page); err != nil {
			return fmt.Errorf("invalid Azure list XML: %w", err)
		}
		for _, blob := range page.Blobs {
			if !strings.HasPrefix(blob.Name, full) {
				return errors.New("invalid Azure listing key")
			}
			mod, err := http.ParseTime(blob.Properties.LastModified)
			if err != nil {
				return fmt.Errorf("invalid Azure Last-Modified: %w", err)
			}
			if err := visit(store.ObjectMeta{
				Key: strings.TrimPrefix(blob.Name, c.prefix), Size: blob.Properties.ContentLength, LastModified: mod,
			}); err != nil {
				if errors.Is(err, store.ErrStopWalk) {
					return nil
				}
				return err
			}
		}
		if page.NextMarker == "" {
			return nil
		}
		if page.NextMarker == marker {
			return errors.New("looping Azure continuation marker")
		}
		marker = page.NextMarker
	}
}

// DeleteImmutable deletes an exact key that store.Deletable allows.
func (c *Client) DeleteImmutable(ctx context.Context, key string) error {
	if !store.Deletable(key) {
		return errors.New("not deletable immutable key")
	}
	req, err := http.NewRequest(http.MethodDelete, c.blobURL(key, nil), nil)
	if err != nil {
		return err
	}
	resp, code, err := c.retry(ctx, req, false)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusOK ||
		(resp.StatusCode == http.StatusNotFound && (code == "" || code == "BlobNotFound")) {
		return nil
	}
	return fmt.Errorf("azure DELETE %s: %d %s", key, resp.StatusCode, code)
}
