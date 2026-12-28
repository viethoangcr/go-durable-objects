package durable

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/azblob"
	"github.com/viethoangcr/go-durable-objects/internal/store/factory"
	"github.com/viethoangcr/go-durable-objects/internal/store/s3store"
)

// StoreConfig selects and configures one durable object-storage backend.
// Concrete implementations are [R2Config], [S3Config], and [AzureBlobConfig].
// Pass concrete struct values; a nil pointer counts as a missing config.
// Formatting and JSON encoding redact credentials, so encoded configs cannot
// be decoded back into working ones.
type StoreConfig interface {
	fmt.Stringer
	fmt.GoStringer
	storePrefix() string
	validateStore() error
	// openStores returns two clients that share no connections: lease I/O must
	// not queue behind LTX traffic on the same transport.
	openStores() (data, control *store.InstrumentedStore, err error)
}

func openPair(open func() (*store.InstrumentedStore, error)) (data, control *store.InstrumentedStore, err error) {
	if data, err = open(); err != nil {
		return nil, nil, err
	}
	control, err = open()
	return data, control, err
}

func missingStore(c StoreConfig) bool {
	v := reflect.ValueOf(c)
	return !v.IsValid() || v.Kind() == reflect.Pointer && v.IsNil()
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
	type plain R2Config
	return fmt.Sprintf("R2Config%+v", plain(c.redacted()))
}

// GoString implements [fmt.GoStringer] with the same redaction as String.
func (c R2Config) GoString() string { return c.String() }

// MarshalJSON implements [json.Marshaler] with the same redaction as String.
func (c R2Config) MarshalJSON() ([]byte, error) {
	type plain R2Config
	return json.Marshal(plain(c.redacted()))
}

func (c R2Config) redacted() R2Config {
	redact(&c.AccessKeyID)
	redact(&c.SecretAccessKey)
	return c
}

func (c R2Config) storePrefix() string { return c.Prefix }

func (c R2Config) validateStore() error {
	if c.Bucket == "" {
		return errors.New("R2Config requires Bucket")
	}
	return nil
}

func (c R2Config) openStores() (data, control *store.InstrumentedStore, err error) {
	return openPair(func() (*store.InstrumentedStore, error) {
		return factory.OpenR2(c.Endpoint, c.Bucket, c.Prefix, c.AccessKeyID, c.SecretAccessKey)
	})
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
	type plain S3Config
	return fmt.Sprintf("S3Config%+v", plain(c.redacted()))
}

// GoString implements [fmt.GoStringer] with the same redaction as String.
func (c S3Config) GoString() string { return c.String() }

// MarshalJSON implements [json.Marshaler] with the same redaction as String.
func (c S3Config) MarshalJSON() ([]byte, error) {
	type plain S3Config
	return json.Marshal(plain(c.redacted()))
}

func (c S3Config) redacted() S3Config {
	redact(&c.AccessKeyID)
	redact(&c.SecretAccessKey)
	redact(&c.SessionToken)
	return c
}

func (c S3Config) storePrefix() string { return c.Prefix }

func (c S3Config) validateStore() error {
	if c.Bucket == "" {
		return errors.New("S3Config requires Bucket")
	}
	return nil
}

func (c S3Config) openStores() (data, control *store.InstrumentedStore, err error) {
	cfg := s3store.Config{
		Endpoint:           c.Endpoint,
		Region:             c.Region,
		Bucket:             c.Bucket,
		Prefix:             c.Prefix,
		AccessKeyID:        c.AccessKeyID,
		SecretAccessKey:    c.SecretAccessKey,
		SessionToken:       c.SessionToken,
		VirtualHostedStyle: c.VirtualHostedStyle,
	}
	return openPair(func() (*store.InstrumentedStore, error) { return factory.OpenS3(cfg) })
}

// AzureBlobConfig configures an Azure Blob Storage object-storage backend. Set
// AccountKey, BearerToken or Token.
type AzureBlobConfig struct {
	Endpoint    string
	Account     string
	Container   string
	Prefix      string // Prefix includes the layout version and trailing slash.
	AccountKey  string // Base64 Shared Key; optional if BearerToken or Token is set.
	BearerToken string // Microsoft Entra ID bearer token. It is never refreshed.

	// Token returns a Microsoft Entra ID token for Azure Storage and the time it
	// expires. It cannot be combined with AccountKey or BearerToken.
	//
	// Each [Publisher] caches the token and refreshes it in the background during
	// its last 5 minutes. It never calls Token concurrently, and requests do not
	// wait while the current token is valid. Token must return when ctx ends, 30
	// seconds after the call: until it returns, it is not called again.
	//
	// An error, a panic, an empty or malformed token, and a zero or past expiry
	// change nothing while the current token is valid. After that, requests fail
	// before they are sent. Errors are passed on and may be logged, so they must not
	// contain the token.
	Token func(ctx context.Context) (token string, expires time.Time, err error) `json:"-"`
}

// String formats c with all credentials redacted.
func (c AzureBlobConfig) String() string {
	type plain AzureBlobConfig
	return fmt.Sprintf("AzureBlobConfig%+v", plain(c.redacted()))
}

// GoString implements [fmt.GoStringer] with the same redaction as String.
func (c AzureBlobConfig) GoString() string { return c.String() }

// MarshalJSON implements [json.Marshaler] with the same redaction as String.
func (c AzureBlobConfig) MarshalJSON() ([]byte, error) {
	type plain AzureBlobConfig
	return json.Marshal(plain(c.redacted()))
}

func (c AzureBlobConfig) redacted() AzureBlobConfig {
	redact(&c.AccountKey)
	redact(&c.BearerToken)
	return c
}

func (c AzureBlobConfig) storePrefix() string { return c.Prefix }

func (c AzureBlobConfig) validateStore() error {
	if c.Container == "" {
		return errors.New("AzureBlobConfig requires Container")
	}
	return nil
}

func (c AzureBlobConfig) openStores() (data, control *store.InstrumentedStore, err error) {
	cfg := azblob.Config{
		Endpoint:    c.Endpoint,
		Account:     c.Account,
		Container:   c.Container,
		Prefix:      c.Prefix,
		AccountKey:  c.AccountKey,
		BearerToken: c.BearerToken,
		Token:       azblob.NewTokenSource(c.Token), // one cache for both clients
	}
	return openPair(func() (*store.InstrumentedStore, error) { return factory.OpenAzure(cfg) })
}
