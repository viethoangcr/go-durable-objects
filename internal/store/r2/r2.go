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
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/viethoangcr/go-durable-objects/internal/store"
)

type Client struct {
	s3     *s3.Client
	bucket string
	prefix string
}

func New(endpoint, bucket, prefix, access, secret string) (*Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "https" && !(u.Scheme == "http" && u.Hostname() == "127.0.0.1")) ||
		bucket == "" || access == "" || secret == "" {
		return nil, errors.New("expected HTTPS R2 endpoint, bucket and static credentials")
	}
	api := s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint), Region: "auto", UsePathStyle: true,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: access, SecretAccessKey: secret}, nil
		}),
		HTTPClient: &http.Client{
			Transport: http.DefaultTransport.(*http.Transport).Clone(),
			Timeout:   10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		Retryer:                      aws.NopRetryer{},
		RequestChecksumCalculation:   aws.RequestChecksumCalculationWhenRequired,
		ContinueHeaderThresholdBytes: -1,
	})
	return &Client{s3: api, bucket: bucket, prefix: prefix}, nil
}

// A single strong ETag, including its quotes. Never accept wildcard/list guards.
var etag = regexp.MustCompile(`^"[!#-~]+"$`)

func status(err error) int {
	var response interface{ HTTPStatusCode() int }
	if errors.As(err, &response) {
		return response.HTTPStatusCode()
	}
	return 0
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
	if strings.HasSuffix(key, ".ltx") {
		return store.MaxBatchBytes
	}
	return 16 << 10
}

// Open streams an object; the caller must close it and enforce the byte limit.
func (c *Client) Open(ctx context.Context, key string) (io.ReadCloser, string, error) {
	out, err := request(ctx, func() (*s3.GetObjectOutput, error) {
		return c.s3.GetObject(ctx, &s3.GetObjectInput{Bucket: &c.bucket, Key: aws.String(c.prefix + key)})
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
	return c.put(ctx, key, body, nil, aws.String("*"))
}

func (c *Client) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	if !etag.MatchString(version) {
		return "", false, errors.New("invalid R2 If-Match ETag")
	}
	return c.put(ctx, key, body, &version, nil)
}

func (c *Client) put(ctx context.Context, key string, body []byte, match, absent *string) (string, bool, error) {
	if len(c.prefix)+len(key) > 1024 || int64(len(body)) > limit(key) {
		return "", false, errors.New("oversized R2 key or object")
	}
	out, err := request(ctx, func() (*s3.PutObjectOutput, error) {
		return c.s3.PutObject(ctx, &s3.PutObjectInput{
			Bucket: &c.bucket, Key: aws.String(c.prefix + key), Body: bytes.NewReader(body),
			IfMatch: match, IfNoneMatch: absent,
		})
	})
	if err != nil {
		code := status(err)
		if code == http.StatusPreconditionFailed {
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

func (c *Client) List(ctx context.Context, prefix string) ([]store.ObjectMeta, error) {
	full := c.prefix + prefix
	in := s3.ListObjectsV2Input{Bucket: &c.bucket, Prefix: &full}
	var items []store.ObjectMeta
	for {
		out, err := request(ctx, func() (*s3.ListObjectsV2Output, error) {
			return c.s3.ListObjectsV2(ctx, &in)
		})
		if err != nil {
			return nil, err
		}
		for _, entry := range out.Contents {
			key := aws.ToString(entry.Key)
			if !strings.HasPrefix(key, full) || entry.Size == nil || entry.LastModified == nil {
				return nil, errors.New("invalid R2 listing")
			}
			items = append(items, store.ObjectMeta{
				Key: strings.TrimPrefix(key, c.prefix), Size: *entry.Size, LastModified: *entry.LastModified,
			})
		}
		if !aws.ToBool(out.IsTruncated) {
			return items, nil
		}
		token := aws.ToString(out.NextContinuationToken)
		if token == "" || token == aws.ToString(in.ContinuationToken) {
			return nil, errors.New("invalid R2 continuation token")
		}
		in.ContinuationToken = &token
	}
}
