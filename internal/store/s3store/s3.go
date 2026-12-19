// Package s3store implements the conditional store over Amazon S3 Standard.
package s3store

import (
	"errors"
	"net/url"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store/s3api"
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
	*s3api.Client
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
	return &Client{
		Client: s3api.New(s3api.Options{
			Provider:         "S3",
			Endpoint:         cfg.Endpoint,
			Region:           cfg.Region,
			Bucket:           cfg.Bucket,
			Prefix:           cfg.Prefix,
			AccessKeyID:      cfg.AccessKeyID,
			SecretAccessKey:  cfg.SecretAccessKey,
			SessionToken:     cfg.SessionToken,
			UsePathStyle:     !cfg.VirtualHostedStyle,
			ContentionPause:  50 * time.Millisecond,
			AllowPutMatch404: true,
		}),
	}, nil
}
