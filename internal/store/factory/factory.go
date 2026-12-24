// Package factory constructs instrumented conditional store adapters for R2,
// Amazon S3 and Azure Blob Storage.
package factory

import (
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/azblob"
	"github.com/viethoangcr/go-durable-objects/internal/store/r2"
	"github.com/viethoangcr/go-durable-objects/internal/store/s3store"
)

// OpenR2 constructs an instrumented Cloudflare R2 conditional store.
func OpenR2(endpoint, bucket, prefix, accessKeyID, secretAccessKey string) (*store.InstrumentedStore, error) {
	c, err := r2.New(endpoint, bucket, prefix, accessKeyID, secretAccessKey)
	if err != nil {
		return nil, err
	}
	return store.Instrumented("r2", c), nil
}

// OpenS3 constructs an instrumented Amazon S3 conditional store.
func OpenS3(cfg s3store.Config) (*store.InstrumentedStore, error) {
	c, err := s3store.New(cfg)
	if err != nil {
		return nil, err
	}
	return store.Instrumented("s3", c), nil
}

// OpenAzure constructs an instrumented Azure Blob Storage conditional store.
func OpenAzure(cfg azblob.Config) (*store.InstrumentedStore, error) {
	c, err := azblob.New(cfg)
	if err != nil {
		return nil, err
	}
	return store.Instrumented("az", c), nil
}
