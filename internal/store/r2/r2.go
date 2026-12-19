// Package r2 implements the conditional store over R2's signed S3 API.
package r2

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

type Client struct {
	s3       *s3.Client
	bucket   string
	prefix   string
	skewNS   atomic.Int64
	skewSeen atomic.Bool
	pause    time.Duration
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

func New(endpoint, bucket, prefix, access, secret string) (*Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "https" && !(u.Scheme == "http" && u.Hostname() == "127.0.0.1")) ||
		bucket == "" || access == "" || secret == "" {
		return nil, errors.New("expected HTTPS R2 endpoint, bucket and static credentials")
	}
	c := &Client{bucket: bucket, prefix: prefix, pause: 100 * time.Millisecond}
	base := http.DefaultTransport.(*http.Transport).Clone()
	base.IdleConnTimeout = 30 * time.Second
	base.MaxIdleConnsPerHost = 64
	api := s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint), Region: "auto", UsePathStyle: true,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: access, SecretAccessKey: secret}, nil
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
	})
	c.s3 = api
	return c, nil
}

// ClockSkew returns the passively observed local-minus-R2 HTTP Date skew.
func (c *Client) ClockSkew() (time.Duration, bool) {
	if !c.skewSeen.Load() {
		return 0, false
	}
	return time.Duration(c.skewNS.Load()), true
}

// ContentionPause returns the retry delay for R2 concurrent-CAS conflicts.
func (c *Client) ContentionPause() time.Duration { return c.pause }

// A single strong ETag, including its quotes. Never accept wildcard/list guards.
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

// R2 can throttle concurrent writes to one key. Only retry explicit rejections;
// settlement of a possibly committed request belongs to PutIfSettled.
func request[T any](ctx context.Context, send func() (*T, error)) (*T, error) {
	for i := 0; ; i++ {
		out, err := send()
		if status(err) != http.StatusTooManyRequests {
			return out, err
		}
		if i == 2 {
			return nil, errors.Join(store.ErrThrottled, err)
		}
		select {
		case <-ctx.Done():
			return nil, errors.Join(store.ErrThrottled, ctx.Err())
		case <-time.After(time.Second<<i + rand.N(250*time.Millisecond)):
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

// Open streams an object; the caller must close it and enforce the byte limit.
func (c *Client) Open(ctx context.Context, key string) (io.ReadCloser, string, error) {
	out, err := request(ctx, func() (*s3.GetObjectOutput, error) {
		return c.s3.GetObject(ctx, &s3.GetObjectInput{Bucket: &c.bucket, Key: aws.String(c.prefix + key)}, objectTimeout(key))
	})
	if err != nil {
		var api smithy.APIError
		if status(err) == 404 && errors.As(err, &api) && api.ErrorCode() == "NoSuchKey" {
			return nil, "", store.ErrNotFound
		}
		return nil, "", err
	}
	version := aws.ToString(out.ETag)
	if !etag.MatchString(version) {
		out.Body.Close()
		return nil, "", errors.New("invalid R2 GET ETag")
	}
	return out.Body, version, nil
}

func (c *Client) Get(ctx context.Context, key string) ([]byte, string, error) {
	r, version, err := c.Open(ctx, key)
	if err != nil {
		return nil, "", err
	}
	defer r.Close()
	body, err := io.ReadAll(io.LimitReader(r, limit(key)+1))
	if int64(len(body)) > limit(key) {
		return nil, "", errors.New("oversized R2 object")
	}
	return body, version, err
}

func (c *Client) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	return c.put(ctx, key, bytes.NewReader(body), int64(len(body)), nil, aws.String("*"))
}

func (c *Client) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	if !etag.MatchString(version) {
		return "", false, errors.New("invalid R2 If-Match ETag")
	}
	return c.put(ctx, key, bytes.NewReader(body), int64(len(body)), &version, nil)
}

// PutSnapshot streams a seekable, create-only object. The caller verifies
// the stored bytes before publishing any reference, even on a lost reply.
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
		return "", false, errors.New("oversized R2 object")
	}
	return c.sendPut(ctx, key, body, size, match, absent)
}

func (c *Client) sendPut(ctx context.Context, key string, body io.ReadSeeker, size int64, match, absent *string) (string, bool, error) {
	if len(c.prefix)+len(key) > 1024 {
		return "", false, errors.New("oversized R2 key or object")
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
			(code == http.StatusConflict && apiCode == "ConditionalRequestConflict" && (match != nil || absent != nil)) {
			return "", false, nil
		}
		if !errors.Is(err, store.ErrThrottled) && (code < 400 || code == 408 || code == http.StatusConflict || code >= 500) {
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

func (c *Client) List(ctx context.Context, prefix string) ([]store.ObjectMeta, error) {
	var items []store.ObjectMeta
	err := c.Walk(ctx, prefix, func(item store.ObjectMeta) error {
		items = append(items, item)
		return nil
	})
	return items, err
}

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
				return errors.New("invalid R2 listing")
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
			return errors.New("invalid R2 continuation token")
		}
		in.ContinuationToken = &token
	}
}

// DeleteImmutable is never a consensus primitive. Its caller must prove
// permanent unreachability; repeating a delayed DELETE must always be safe.
func (c *Client) DeleteImmutable(ctx context.Context, key string) error {
	_, hint := store.ParseHint(key)
	_, drain := store.ParseDrainNotice(key)
	if !hint && !drain && !strings.HasPrefix(key, "data/do/") {
		return errors.New("not actor data")
	}
	_, err := request(ctx, func() (*s3.DeleteObjectOutput, error) {
		return c.s3.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &c.bucket, Key: aws.String(c.prefix + key)})
	})
	return err
}
