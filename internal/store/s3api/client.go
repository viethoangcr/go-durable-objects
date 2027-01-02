// Package s3api implements the shared conditional object-store client over
// S3-compatible APIs (Cloudflare R2 and Amazon S3).
package s3api

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyauth "github.com/aws/smithy-go/auth"
	smithyendpoints "github.com/aws/smithy-go/endpoints"
	"github.com/viethoangcr/go-durable-objects/internal/store"
)

// Options configures a shared S3-API conditional store client.
type Options struct {
	Provider            string // "R2" or "S3" (used in error messages)
	Endpoint            string
	Region              string
	Bucket              string
	Prefix              string
	AccessKeyID         string
	SecretAccessKey     string
	SessionToken        string
	UsePathStyle        bool
	ContentionPause     time.Duration
	AllowPutMatch404    bool // S3 returns 404 NoSuchKey on guarded replace of missing key
	Ambiguous409Unknown bool // R2 concurrent 409 without ConditionalRequestConflict -> ErrOutcomeUnknown
}

var (
	_ store.Store                  = (*Client)(nil)
	_ store.Opener                 = (*Client)(nil)
	_ store.RangeOpener            = (*Client)(nil)
	_ store.VerifiedSnapshotPutter = (*Client)(nil)
)

// Client implements store.Store, store.Opener, ClockSkew, and ContentionPause over an S3-compatible API.
type Client struct {
	s3                  *s3.Client
	provider            string
	bucket              string
	prefix              string
	pause               time.Duration
	allowPutMatch404    bool
	ambiguous409Unknown bool
	skewNS              atomic.Int64
	skewSeen            atomic.Bool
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

// endpointCacheKey captures every EndpointParameters field that affects S3
// endpoint resolution (excluding per-object Key/Prefix/CopySource).
type endpointCacheKey struct {
	bucket, region, endpoint                                       string
	useFIPS, useDualStack, forcePathStyle, accelerate              bool
	useGlobal, useObjectLambda, disableAP, disableMRAP             bool
	useArnRegion, useS3ExpressControl, disableS3ExpressSessionAuth bool
}

// cachedEndpointResolver memoizes aws-sdk-go-v2 S3 EndpointResolverV2 lookups.
// For non-AWS regions such as Cloudflare R2's "auto", the default resolver
// otherwise recompiles 8 partition regexes twice per request (~100 KiB/call).
type cachedEndpointResolver struct {
	base  s3.EndpointResolverV2
	mu    sync.RWMutex
	cache map[endpointCacheKey]smithyendpoints.Endpoint
}

func newCachedEndpointResolver(base s3.EndpointResolverV2) *cachedEndpointResolver {
	return &cachedEndpointResolver{
		base:  base,
		cache: make(map[endpointCacheKey]smithyendpoints.Endpoint, 2),
	}
}

func (r *cachedEndpointResolver) ResolveEndpoint(ctx context.Context, params s3.EndpointParameters) (smithyendpoints.Endpoint, error) {
	key := endpointCacheKey{
		bucket:                      aws.ToString(params.Bucket),
		region:                      aws.ToString(params.Region),
		endpoint:                    aws.ToString(params.Endpoint),
		useFIPS:                     aws.ToBool(params.UseFIPS),
		useDualStack:                aws.ToBool(params.UseDualStack),
		forcePathStyle:              aws.ToBool(params.ForcePathStyle),
		accelerate:                  aws.ToBool(params.Accelerate),
		useGlobal:                   aws.ToBool(params.UseGlobalEndpoint),
		useObjectLambda:             aws.ToBool(params.UseObjectLambdaEndpoint),
		disableAP:                   aws.ToBool(params.DisableAccessPoints),
		disableMRAP:                 aws.ToBool(params.DisableMultiRegionAccessPoints),
		useArnRegion:                aws.ToBool(params.UseArnRegion),
		useS3ExpressControl:         aws.ToBool(params.UseS3ExpressControlEndpoint),
		disableS3ExpressSessionAuth: aws.ToBool(params.DisableS3ExpressSessionAuth),
	}
	r.mu.RLock()
	ep, ok := r.cache[key]
	r.mu.RUnlock()
	if ok {
		return cloneEndpoint(ep), nil
	}
	resolved, err := r.base.ResolveEndpoint(ctx, params)
	if err != nil {
		return smithyendpoints.Endpoint{}, err
	}
	r.mu.Lock()
	r.cache[key] = cloneEndpoint(resolved)
	r.mu.Unlock()
	return resolved, nil
}

// cloneEndpoint returns an isolated copy so callers (notably S3's
// endpointAuthResolver, which mutates AuthOptions in place) never race.
func cloneEndpoint(ep smithyendpoints.Endpoint) smithyendpoints.Endpoint {
	out := smithyendpoints.Endpoint{URI: ep.URI}
	if ep.URI.User != nil {
		u := *ep.URI.User
		out.URI.User = &u
	}
	if ep.Headers != nil {
		out.Headers = ep.Headers.Clone()
	}
	out.Properties.SetAll(&ep.Properties)
	if opts, ok := smithyauth.GetAuthOptions(&ep.Properties); ok {
		cloned := make([]*smithyauth.Option, len(opts))
		for i, o := range opts {
			if o == nil {
				continue
			}
			cp := &smithyauth.Option{SchemeID: o.SchemeID}
			cp.IdentityProperties.SetAll(&o.IdentityProperties)
			cp.SignerProperties.SetAll(&o.SignerProperties)
			cloned[i] = cp
		}
		smithyauth.SetAuthOptions(&out.Properties, cloned)
	}
	return out
}

// New constructs a shared S3-API conditional store client.
func New(opts Options) *Client {
	provider := opts.Provider
	if provider == "" {
		provider = "S3"
	}
	c := &Client{
		provider:            provider,
		bucket:              opts.Bucket,
		prefix:              opts.Prefix,
		pause:               opts.ContentionPause,
		allowPutMatch404:    opts.AllowPutMatch404,
		ambiguous409Unknown: opts.Ambiguous409Unknown,
	}
	base := http.DefaultTransport.(*http.Transport).Clone()
	base.IdleConnTimeout = 30 * time.Second
	base.MaxIdleConns = 512
	base.MaxIdleConnsPerHost = 256
	s3Opts := s3.Options{
		Region:             opts.Region,
		UsePathStyle:       opts.UsePathStyle,
		EndpointResolverV2: newCachedEndpointResolver(s3.NewDefaultEndpointResolverV2()),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{
				AccessKeyID:     opts.AccessKeyID,
				SecretAccessKey: opts.SecretAccessKey,
				SessionToken:    opts.SessionToken,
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
	if opts.Endpoint != "" {
		s3Opts.BaseEndpoint = aws.String(opts.Endpoint)
	}
	c.s3 = s3.New(s3Opts)
	return c
}

// ClockSkew returns passively observed local-minus-provider HTTP Date skew.
func (c *Client) ClockSkew() (time.Duration, bool) {
	if !c.skewSeen.Load() {
		return 0, false
	}
	return time.Duration(c.skewNS.Load()), true
}

// ContentionPause returns the provider-specific settle backoff for CAS conflicts.
func (c *Client) ContentionPause() time.Duration { return c.pause }

// A single strong ETag, including its quotes. Never accept wildcard/list guards.
var validETag = regexp.MustCompile(`^"[!#-~]+"$`)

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

// Request executes an S3 API call with bounded retry on throttling: HTTP 429,
// and HTTP 503 if the call is idempotent. A 503 may hide an applied write, so
// writes get it back as is and store.PutIfSettled handles their outcome.
func Request[T any](ctx context.Context, idempotent bool, send func() (*T, error)) (*T, error) {
	for i := 0; ; i++ {
		out, err := send()
		var wait time.Duration
		var retry bool
		switch code := status(err); {
		case code == http.StatusTooManyRequests:
			wait, retry = time.Second<<i+rand.N(250*time.Millisecond), i < 2
		case code == http.StatusServiceUnavailable && idempotent:
			wait, retry = store.ThrottleWait(ctx, i)
		default:
			return out, err
		}
		if !retry {
			return nil, errors.Join(store.ErrThrottled, err)
		}
		select {
		case <-ctx.Done():
			return nil, errors.Join(store.ErrThrottled, ctx.Err())
		case <-time.After(wait):
		}
	}
}

func objectTimeout(key string) func(*s3.Options) {
	return func(o *s3.Options) {
		if store.IsSnapshot(key) {
			client := o.HTTPClient.(*http.Client)
			o.HTTPClient = &http.Client{Transport: client.Transport, CheckRedirect: client.CheckRedirect, Timeout: 5 * time.Minute}
		}
	}
}

// Open streams an object; callers must close the reader and enforce byte limits.
func (c *Client) Open(ctx context.Context, key string) (io.ReadCloser, string, error) {
	out, err := Request(ctx, true, func() (*s3.GetObjectOutput, error) {
		return c.s3.GetObject(ctx, &s3.GetObjectInput{Bucket: &c.bucket, Key: aws.String(c.prefix + key)}, objectTimeout(key))
	})
	if err != nil {
		if status(err) == http.StatusNotFound && errorCode(err) == "NoSuchKey" {
			return nil, "", store.ErrNotFound
		}
		return nil, "", err
	}
	version := aws.ToString(out.ETag)
	if !validETag.MatchString(version) {
		out.Body.Close()
		return nil, "", errors.New("invalid " + c.provider + " GET ETag")
	}
	return out.Body, version, nil
}

// OpenRange streams a bounded byte range [offset, offset+length) using HTTP Range.
func (c *Client) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if offset < 0 || length <= 0 {
		return nil, errors.New("invalid byte range")
	}
	rng := fmt.Sprintf("bytes=%d-%d", offset, offset+length-1)
	out, err := Request(ctx, true, func() (*s3.GetObjectOutput, error) {
		return c.s3.GetObject(ctx, &s3.GetObjectInput{
			Bucket: &c.bucket,
			Key:    aws.String(c.prefix + key),
			Range:  &rng,
		}, objectTimeout(key))
	})
	if err != nil {
		if status(err) == http.StatusNotFound && errorCode(err) == "NoSuchKey" {
			return nil, store.ErrNotFound
		}
		return nil, err
	}
	if out.ContentRange == nil && (offset > 0 || (out.ContentLength != nil && *out.ContentLength != length)) {
		_ = out.Body.Close()
		return nil, store.ErrRangeUnsupported
	}
	return limitedReadCloser{Reader: io.LimitReader(out.Body, length), Closer: out.Body}, nil
}

type limitedReadCloser struct {
	io.Reader
	io.Closer
}

// Get reads an object bounded by its key-kind limit.
func (c *Client) Get(ctx context.Context, key string) ([]byte, string, error) {
	r, version, err := c.Open(ctx, key)
	if err != nil {
		return nil, "", err
	}
	defer r.Close()
	body, err := io.ReadAll(io.LimitReader(r, store.MaxObjectBytes(key)+1))
	if int64(len(body)) > store.MaxObjectBytes(key) {
		return nil, "", errors.New("oversized " + c.provider + " object")
	}
	return body, version, err
}

// PutIfAbsent creates an object only if it does not already exist.
func (c *Client) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	return c.put(ctx, key, bytes.NewReader(body), int64(len(body)), nil, aws.String("*"))
}

// PutIfMatch replaces an object only when its ETag equals version.
func (c *Client) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	if !validETag.MatchString(version) {
		return "", false, errors.New("invalid " + c.provider + " If-Match ETag")
	}
	return c.put(ctx, key, bytes.NewReader(body), int64(len(body)), aws.String(version), nil)
}

// PutSnapshotVerified uploads a snapshot with ChecksumSHA256 and verifies it
// via HeadObject(ChecksumMode=ENABLED). If the backend rejects checksum headers
// or omits the checksum on HEAD, it falls back cleanly with verified=false.
func (c *Client) PutSnapshotVerified(ctx context.Context, key string, body io.ReadSeeker, size int64, sha256Hex string) (bool, bool, error) {
	if !strings.HasPrefix(key, "data/do/") || !store.IsSnapshot(key) ||
		size <= 0 || size > store.MaxSnapshotBytes {
		return false, false, errors.New("invalid snapshot")
	}
	rawSum, err := hex.DecodeString(sha256Hex)
	if err != nil || len(rawSum) != 32 {
		applied, perr := c.PutSnapshot(ctx, key, body, size)
		return applied, false, perr
	}
	b64 := base64.StdEncoding.EncodeToString(rawSum)
	if len(c.prefix)+len(key) > 1024 {
		return false, false, errors.New("oversized " + c.provider + " key")
	}
	out, err := Request(ctx, false, func() (*s3.PutObjectOutput, error) {
		if _, err := body.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
		return c.s3.PutObject(ctx, &s3.PutObjectInput{
			Bucket:            &c.bucket,
			Key:               aws.String(c.prefix + key),
			Body:              body,
			ContentLength:     &size,
			IfNoneMatch:       aws.String("*"),
			ChecksumAlgorithm: types.ChecksumAlgorithmSha256,
			ChecksumSHA256:    &b64,
		}, objectTimeout(key))
	})
	if err != nil {
		code := status(err)
		apiCode := errorCode(err)
		if (code == http.StatusBadRequest || code == http.StatusNotImplemented) &&
			(apiCode == "InvalidRequest" || apiCode == "NotImplemented" || apiCode == "InvalidArgument" || apiCode == "XNotImplemented") {
			applied, perr := c.PutSnapshot(ctx, key, body, size)
			return applied, false, perr
		}
		if code == http.StatusPreconditionFailed ||
			(code == http.StatusConflict && apiCode == "ConditionalRequestConflict") {
			return false, false, nil
		}
		ambiguousConflict := c.ambiguous409Unknown && code == http.StatusConflict
		if !errors.Is(err, store.ErrThrottled) && (code < 400 || code == 408 || ambiguousConflict || code >= 500) {
			err = errors.Join(store.ErrOutcomeUnknown, err)
			if code == http.StatusServiceUnavailable {
				err = errors.Join(store.ErrThrottled, err)
			}
		}
		return false, false, err
	}
	if !validETag.MatchString(aws.ToString(out.ETag)) {
		return false, false, store.ErrOutcomeUnknown
	}
	if aws.ToString(out.ChecksumSHA256) != b64 {
		return true, false, nil
	}
	head, err := Request(ctx, true, func() (*s3.HeadObjectOutput, error) {
		return c.s3.HeadObject(ctx, &s3.HeadObjectInput{
			Bucket:       &c.bucket,
			Key:          aws.String(c.prefix + key),
			ChecksumMode: types.ChecksumModeEnabled,
		})
	})
	if err != nil {
		return true, false, nil
	}
	return true, aws.ToString(head.ChecksumSHA256) == b64, nil
}

// PutSnapshot uploads a create-only snapshot stream bounded by store.MaxSnapshotBytes.
func (c *Client) PutSnapshot(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	if !strings.HasPrefix(key, "data/do/") || !store.IsSnapshot(key) ||
		size <= 0 || size > store.MaxSnapshotBytes {
		return false, errors.New("invalid snapshot")
	}
	_, ok, err := c.sendPut(ctx, key, body, size, nil, aws.String("*"))
	return ok, err
}

func (c *Client) put(ctx context.Context, key string, body io.ReadSeeker, size int64, match, absent *string) (string, bool, error) {
	if size > store.MaxObjectBytes(key) {
		return "", false, errors.New("oversized " + c.provider + " object")
	}
	return c.sendPut(ctx, key, body, size, match, absent)
}

func (c *Client) sendPut(ctx context.Context, key string, body io.ReadSeeker, size int64, match, absent *string) (string, bool, error) {
	if len(c.prefix)+len(key) > 1024 {
		return "", false, errors.New("oversized " + c.provider + " key")
	}
	out, err := Request(ctx, false, func() (*s3.PutObjectOutput, error) {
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
			(code == http.StatusConflict && apiCode == "ConditionalRequestConflict" && (match != nil || absent != nil)) ||
			(c.allowPutMatch404 && match != nil && code == http.StatusNotFound && apiCode == "NoSuchKey") {
			return "", false, nil
		}
		ambiguousConflict := c.ambiguous409Unknown && code == http.StatusConflict
		if !errors.Is(err, store.ErrThrottled) && (code < 400 || code == 408 || ambiguousConflict || code >= 500) {
			err = errors.Join(store.ErrOutcomeUnknown, err)
			if code == http.StatusServiceUnavailable {
				err = errors.Join(store.ErrThrottled, err)
			}
		}
		return "", false, err
	}
	version := aws.ToString(out.ETag)
	if !validETag.MatchString(version) {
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
		out, err := Request(ctx, true, func() (*s3.ListObjectsV2Output, error) {
			return c.s3.ListObjectsV2(ctx, &in)
		})
		if err != nil {
			return err
		}
		for _, entry := range out.Contents {
			key := aws.ToString(entry.Key)
			if !strings.HasPrefix(key, full) || entry.Size == nil || entry.LastModified == nil {
				return errors.New("invalid " + c.provider + " listing")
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
			return errors.New("invalid " + c.provider + " continuation token")
		}
		in.ContinuationToken = &token
	}
}

// DeleteImmutable deletes an exact key that store.Deletable allows.
func (c *Client) DeleteImmutable(ctx context.Context, key string) error {
	if !store.Deletable(key) {
		return errors.New("not deletable immutable key")
	}
	_, err := Request(ctx, true, func() (*s3.DeleteObjectOutput, error) {
		return c.s3.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &c.bucket, Key: aws.String(c.prefix + key)})
	})
	return err
}
