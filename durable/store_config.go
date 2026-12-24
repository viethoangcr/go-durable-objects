package durable

import (
	"errors"
	"fmt"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/azblob"
	"github.com/viethoangcr/go-durable-objects/internal/store/factory"
	"github.com/viethoangcr/go-durable-objects/internal/store/s3store"
)

// StoreConfig selects and configures one durable object-storage backend.
// Concrete implementations are [R2Config], [S3Config], and [AzureBlobConfig].
// Pass concrete struct values (not nil pointers).
type StoreConfig interface {
	fmt.Stringer
	fmt.GoStringer
	storePrefix() string
	validateStore() error
	openStore() (*store.InstrumentedStore, error)
}

func redact(s *string) {
	if *s != "" {
		*s = "[REDACTED]"
	}
}

// R2Config configures a Cloudflare R2 object-storage backend.
type R2Config struct {
	Endpoint        string
	Bucket          string
	Prefix          string // Prefix includes the layout version and trailing slash.
	AccessKeyID     string
	SecretAccessKey string
}

// String formats c with all credentials redacted.
func (c R2Config) String() string {
	redact(&c.AccessKeyID)
	redact(&c.SecretAccessKey)
	type plain R2Config
	return fmt.Sprintf("R2Config%+v", plain(c))
}

// GoString implements [fmt.GoStringer] with the same redaction as String.
func (c R2Config) GoString() string { return c.String() }

func (c R2Config) storePrefix() string { return c.Prefix }

func (c R2Config) validateStore() error {
	if c.Bucket == "" {
		return errors.New("R2Config requires Bucket")
	}
	return nil
}

func (c R2Config) openStore() (*store.InstrumentedStore, error) {
	return factory.OpenR2(c.Endpoint, c.Bucket, c.Prefix, c.AccessKeyID, c.SecretAccessKey)
}

// S3Config configures an Amazon S3 (or S3-compatible) object-storage backend.
type S3Config struct {
	Endpoint           string
	Region             string
	Bucket             string
	Prefix             string // Prefix includes the layout version and trailing slash.
	AccessKeyID        string
	SecretAccessKey    string
	SessionToken       string
	VirtualHostedStyle bool
}

// String formats c with all credentials redacted.
func (c S3Config) String() string {
	redact(&c.AccessKeyID)
	redact(&c.SecretAccessKey)
	redact(&c.SessionToken)
	type plain S3Config
	return fmt.Sprintf("S3Config%+v", plain(c))
}

// GoString implements [fmt.GoStringer] with the same redaction as String.
func (c S3Config) GoString() string { return c.String() }

func (c S3Config) storePrefix() string { return c.Prefix }

func (c S3Config) validateStore() error {
	if c.Bucket == "" {
		return errors.New("S3Config requires Bucket")
	}
	return nil
}

func (c S3Config) openStore() (*store.InstrumentedStore, error) {
	return factory.OpenS3(s3store.Config{
		Endpoint:           c.Endpoint,
		Region:             c.Region,
		Bucket:             c.Bucket,
		Prefix:             c.Prefix,
		AccessKeyID:        c.AccessKeyID,
		SecretAccessKey:    c.SecretAccessKey,
		SessionToken:       c.SessionToken,
		VirtualHostedStyle: c.VirtualHostedStyle,
	})
}

// AzureBlobConfig configures an Azure Blob Storage object-storage backend.
type AzureBlobConfig struct {
	Endpoint    string
	Account     string
	Container   string
	Prefix      string // Prefix includes the layout version and trailing slash.
	AccountKey  string // Base64 Shared Key; optional if BearerToken is set.
	BearerToken string // Microsoft Entra ID bearer token.
}

// String formats c with all credentials redacted.
func (c AzureBlobConfig) String() string {
	redact(&c.AccountKey)
	redact(&c.BearerToken)
	type plain AzureBlobConfig
	return fmt.Sprintf("AzureBlobConfig%+v", plain(c))
}

// GoString implements [fmt.GoStringer] with the same redaction as String.
func (c AzureBlobConfig) GoString() string { return c.String() }

func (c AzureBlobConfig) storePrefix() string { return c.Prefix }

func (c AzureBlobConfig) validateStore() error {
	if c.Container == "" {
		return errors.New("AzureBlobConfig requires Container")
	}
	return nil
}

func (c AzureBlobConfig) openStore() (*store.InstrumentedStore, error) {
	return factory.OpenAzure(azblob.Config{
		Endpoint:    c.Endpoint,
		Account:     c.Account,
		Container:   c.Container,
		Prefix:      c.Prefix,
		AccountKey:  c.AccountKey,
		BearerToken: c.BearerToken,
	})
}
