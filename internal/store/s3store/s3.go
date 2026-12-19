// Package s3store implements the conditional store over Amazon S3 Standard.
package s3store

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/viethoangcr/go-durable-objects/internal/store"
)

// Config configures an Amazon S3 conditional store client.
type Config struct {
	Endpoint           string
	Region             string
	Bucket             string
	Prefix             string
	AccessKeyID        string
	SecretAccessKey    string
	SessionToken       string
	VirtualHostedStyle bool
}

// Client implements store.Store over Amazon S3 with conditional PutObject.
type Client struct {
	s3       *s3.Client
	bucket   string
	prefix   string
	skewNS   atomic.Int64
	skewSeen atomic.Bool
}

type dateTransport struct {
	base http.RoundTripper
	seen func(time.Duration)
}

func (t dateTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if resp != nil {
		if raw := resp.Header.Get("Date"); raw != "" {
			if serverTime, perr := http.ParseTime(raw); perr == nil {
				t.seen(time.Since(serverTime))
			}
		}
	}
	return resp, err
}

// New constructs an S3 store client.
func New(cfg Config) (*Client, error) {
	if cfg.Bucket == "" || cfg.AccessKeyID == "" || cfg.SecretAccessKey == "" {
		return nil, errors.New("expected S3 bucket and credentials")
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	if cfg.Endpoint != "" {
		u, err := url.Parse(cfg.Endpoint)
		if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
			(u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "127.0.0.1" || u.Hostname() == "localhost"))) {
			return nil, errors.New("invalid S3 endpoint URL")
		}
	}
	c := &Client{bucket: cfg.Bucket, prefix: cfg.Prefix}
	base := http.DefaultTransport.(*http.Transport).Clone()
	base.IdleConnTimeout = 30 * time.Second
	base.MaxIdleConnsPerHost = 64
	opts := s3.Options{
		Region:       cfg.Region,
		UsePathStyle: !cfg.VirtualHostedStyle,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{
				AccessKeyID:     cfg.AccessKeyID,
				SecretAccessKey: cfg.SecretAccessKey,
				SessionToken:    cfg.SessionToken,
			}, nil
		}),
		HTTPClient: &http.Client{
			Transport: dateTransport{base: base, seen: func(d time.Duration) {
				c.skewNS.Store(int64(d))
				c.skewSeen.Store(true)
			}},
			Timeout: 10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		Retryer:                      aws.NopRetryer{},
		RequestChecksumCalculation:   aws.RequestChecksumCalculationWhenRequired,
		ContinueHeaderThresholdBytes: -1,
	}
	if cfg.Endpoint != "" {
		opts.BaseEndpoint = aws.String(cfg.Endpoint)
	}
	c.s3 = s3.New(opts)
	return c, nil
}

// ClockSkew returns the passively observed local-minus-S3 HTTP Date skew.
func (c *Client) ClockSkew() (time.Duration, bool) {
	if !c.skewSeen.Load() {
		return 0, false
	}
	return time.Duration(c.skewNS.Load()), true
}

// ContentionPause returns the retry delay for S3 conditional conflicts.
func (c *Client) ContentionPause() time.Duration { return 50 * time.Millisecond }

var etag = regexp.MustCompile(`^"[!#-~]+"$`)

func status(err error) int {
	var response interface{ HTTPStatusCode() int }
	if errors.As(err, &response) {
		return response.HTTPStatusCode()
	}
	return 0
}

func errorCode(err error) string {
	var api smithy.APIError
	if errors.As(err, &api) {
		return api.ErrorCode()
	}
	return ""
}

func request[T any](ctx context.Context, send func() (*T, error)) (*T, error) {
	for i := 0; ; i++ {
		out, err := send()
		if status(err) != http.StatusTooManyRequests && errorCode(err) != "SlowDown" {
			return out, err
		}
		if i == 2 {
			return nil, errors.Join(store.ErrThrottled, err)
		}
		select {
		case <-ctx.Done():
			return nil, errors.Join(store.ErrThrottled, ctx.Err())
		case <-time.After(250*time.Millisecond<<i + rand.N(100*time.Millisecond)):
		}
	}
}

func limit(key string) int64 {
	if strings.HasSuffix(key, ".ltx") || strings.HasSuffix(key, ".seg") {
		return store.MaxBatchBytes
	}
	if strings.HasSuffix(key, "/leader.json") {
		return 128 << 10
	}
	return 16 << 10
}

func objectTimeout(key string) func(*s3.Options) {
	return func(o *s3.Options) {
		if strings.Contains(key, "/snapshot/") && strings.HasSuffix(key, ".ltx") {
			client := o.HTTPClient.(*http.Client)
			o.HTTPClient = &http.Client{Transport: client.Transport, CheckRedirect: client.CheckRedirect, Timeout: 5 * time.Minute}
		}
	}
}

// Open streams an object; callers must close it and enforce byte limits.
func (c *Client) Open(ctx context.Context, key string) (io.ReadCloser, string, error) {
	out, err := request(ctx, func() (*s3.GetObjectOutput, error) {
		return c.s3.GetObject(ctx, &s3.GetObjectInput{Bucket: &c.bucket, Key: aws.String(c.prefix + key)}, objectTimeout(key))
	})
	if err != nil {
		// Never treat 403 AccessDenied as missing.
		if status(err) == http.StatusNotFound && errorCode(err) == "NoSuchKey" {
			return nil, "", store.ErrNotFound
		}
		return nil, "", err
	}
	version := aws.ToString(out.ETag)
	if !etag.MatchString(version) {
		out.Body.Close()
		return nil, "", errors.New("invalid S3 GET ETag")
	}
	return out.Body, version, nil
}

// Get reads an object bounded by its key-kind limit.
func (c *Client) Get(ctx context.Context, key string) ([]byte, string, error) {
	r, version, err := c.Open(ctx, key)
	if err != nil {
		return nil, "", err
	}
	defer r.Close()
	body, err := io.ReadAll(io.LimitReader(r, limit(key)+1))
	if int64(len(body)) > limit(key) {
		return nil, "", errors.New("oversized S3 object")
	}
	return body, version, err
}

// PutIfAbsent creates an object only when it does not already exist.
func (c *Client) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	return c.put(ctx, key, bytes.NewReader(body), int64(len(body)), nil, aws.String("*"))
}

// PutIfMatch replaces an object only when its ETag equals version.
func (c *Client) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	if !etag.MatchString(version) {
		return "", false, errors.New("invalid S3 If-Match ETag")
	}
	return c.put(ctx, key, bytes.NewReader(body), int64(len(body)), &version, nil)
}

// PutSnapshot streams a seekable create-only snapshot object.
func (c *Client) PutSnapshot(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	if !strings.HasPrefix(key, "data/do/") || !strings.Contains(key, "/snapshot/") || !strings.HasSuffix(key, ".ltx") ||
		size <= 0 || size > store.MaxSnapshotBytes {
		return false, errors.New("invalid snapshot")
	}
	_, ok, err := c.sendPut(ctx, key, body, size, nil, aws.String("*"))
	return ok, err
}

func (c *Client) put(ctx context.Context, key string, body io.ReadSeeker, size int64, match, absent *string) (string, bool, error) {
	if size > limit(key) {
		return "", false, errors.New("oversized S3 object")
	}
	return c.sendPut(ctx, key, body, size, match, absent)
}

func (c *Client) sendPut(ctx context.Context, key string, body io.ReadSeeker, size int64, match, absent *string) (string, bool, error) {
	if len(c.prefix)+len(key) > 1024 {
		return "", false, errors.New("oversized S3 key")
	}
	out, err := request(ctx, func() (*s3.PutObjectOutput, error) {
		if _, err := body.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
		return c.s3.PutObject(ctx, &s3.PutObjectInput{
			Bucket: &c.bucket, Key: aws.String(c.prefix + key), Body: body, ContentLength: &size,
			IfMatch: match, IfNoneMatch: absent,
		}, objectTimeout(key))
	})
	if err != nil {
		code := status(err)
		apiCode := errorCode(err)
		if code == http.StatusPreconditionFailed ||
			(code == http.StatusConflict && apiCode == "ConditionalRequestConflict") ||
			(match != nil && code == http.StatusNotFound && apiCode == "NoSuchKey") {
			return "", false, nil
		}
		if !errors.Is(err, store.ErrThrottled) && (code < 400 || code == 408 || code >= 500) {
			err = errors.Join(store.ErrOutcomeUnknown, err)
		}
		return "", false, err
	}
	version := aws.ToString(out.ETag)
	if !etag.MatchString(version) {
		return "", false, store.ErrOutcomeUnknown
	}
	return version, true, nil
}

// List collects all keys under prefix.
func (c *Client) List(ctx context.Context, prefix string) ([]store.ObjectMeta, error) {
	var items []store.ObjectMeta
	err := c.Walk(ctx, prefix, func(item store.ObjectMeta) error {
		items = append(items, item)
		return nil
	})
	return items, err
}

// Walk streams ListObjectsV2 pages under prefix, stopping cleanly on store.ErrStopWalk.
func (c *Client) Walk(ctx context.Context, prefix string, visit func(store.ObjectMeta) error) error {
	full := c.prefix + prefix
	in := s3.ListObjectsV2Input{Bucket: &c.bucket, Prefix: &full}
	for {
		out, err := request(ctx, func() (*s3.ListObjectsV2Output, error) {
			return c.s3.ListObjectsV2(ctx, &in)
		})
		if err != nil {
			return err
		}
		for _, entry := range out.Contents {
			key := aws.ToString(entry.Key)
			if !strings.HasPrefix(key, full) || entry.Size == nil || entry.LastModified == nil {
				return errors.New("invalid S3 listing")
			}
			if err := visit(store.ObjectMeta{
				Key: strings.TrimPrefix(key, c.prefix), Size: *entry.Size, LastModified: *entry.LastModified,
			}); err != nil {
				if errors.Is(err, store.ErrStopWalk) {
					return nil
				}
				return err
			}
		}
		if !aws.ToBool(out.IsTruncated) {
			return nil
		}
		token := aws.ToString(out.NextContinuationToken)
		if token == "" || token == aws.ToString(in.ContinuationToken) {
			return errors.New("invalid S3 continuation token")
		}
		in.ContinuationToken = &token
	}
}

// DeleteImmutable deletes an exact immutable actor data or hint key.
func (c *Client) DeleteImmutable(ctx context.Context, key string) error {
	_, hint := store.ParseHint(key)
	_, drain := store.ParseDrainNotice(key)
	if !hint && !drain && !strings.HasPrefix(key, "data/do/") {
		return errors.New("not deletable immutable key")
	}
	_, err := request(ctx, func() (*s3.DeleteObjectOutput, error) {
		return c.s3.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &c.bucket, Key: aws.String(c.prefix + key)})
	})
	return err
}
