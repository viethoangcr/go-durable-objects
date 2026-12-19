// Package r2 implements the conditional store over R2's signed S3 API.
package r2

import (
	"context"
	"errors"
	"net/url"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store/s3api"
)

// Client wraps the shared S3-API client with Cloudflare R2 defaults.
type Client struct {
	*s3api.Client
}

// New constructs a Cloudflare R2 conditional store client.
func New(endpoint, bucket, prefix, access, secret string) (*Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "https" && !(u.Scheme == "http" && u.Hostname() == "127.0.0.1")) ||
		bucket == "" || access == "" || secret == "" {
		return nil, errors.New("expected HTTPS R2 endpoint, bucket and static credentials")
	}
	return &Client{
		Client: s3api.New(s3api.Options{
			Provider:            "R2",
			Endpoint:            endpoint,
			Region:              "auto",
			Bucket:              bucket,
			Prefix:              prefix,
			AccessKeyID:         access,
			SecretAccessKey:     secret,
			UsePathStyle:        true,
			ContentionPause:     100 * time.Millisecond,
			Ambiguous409Unknown: true,
		}),
	}, nil
}

func request[T any](ctx context.Context, send func() (*T, error)) (*T, error) {
	return s3api.Request(ctx, send)
}
