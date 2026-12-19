// Package factory constructs instrumented conditional store adapters for R2,
// Amazon S3 and Azure Blob Storage.
package factory

import (
	"fmt"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/azblob"
	"github.com/viethoangcr/go-durable-objects/internal/store/r2"
	"github.com/viethoangcr/go-durable-objects/internal/store/s3store"
)

// Options configures a conditional object-store adapter.
type Options struct {
	Scheme             string // r2 (default), s3, or az
	Endpoint           string
	Region             string
	Bucket             string
	Prefix             string
	Account            string
	AccessKeyID        string
	SecretAccessKey    string
	SessionToken       string
	BearerToken        string
	VirtualHostedStyle bool
}

// Open constructs a new instrumented Store for the configured provider scheme.
func Open(opts Options) (*store.InstrumentedStore, error) {
	scheme := opts.Scheme
	if scheme == "" {
		scheme = "r2"
	}
	switch scheme {
	case "r2":
		c, err := r2.New(opts.Endpoint, opts.Bucket, opts.Prefix, opts.AccessKeyID, opts.SecretAccessKey)
		if err != nil {
			return nil, err
		}
		return store.Instrumented("r2", c), nil
	case "s3":
		c, err := s3store.New(s3store.Config{
			Endpoint:           opts.Endpoint,
			Region:             opts.Region,
			Bucket:             opts.Bucket,
			Prefix:             opts.Prefix,
			AccessKeyID:        opts.AccessKeyID,
			SecretAccessKey:    opts.SecretAccessKey,
			SessionToken:       opts.SessionToken,
			VirtualHostedStyle: opts.VirtualHostedStyle,
		})
		if err != nil {
			return nil, err
		}
		return store.Instrumented("s3", c), nil
	case "az":
		c, err := azblob.New(azblob.Config{
			Endpoint:    opts.Endpoint,
			Account:     opts.Account,
			Container:   opts.Bucket,
			Prefix:      opts.Prefix,
			AccountKey:  opts.SecretAccessKey,
			BearerToken: opts.BearerToken,
		})
		if err != nil {
			return nil, err
		}
		return store.Instrumented("az", c), nil
	default:
		return nil, fmt.Errorf("unsupported storage scheme %q (expected r2, s3 or az)", scheme)
	}
}
