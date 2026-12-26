package godotest

import (
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

// Bucket is an in-memory S3 endpoint for durable recovery tests. Serve it with
// httptest.NewServer and point a path-style durable.S3Config at the server's
// loopback URL; any bucket name and credentials work. Objects live as long as
// the Bucket, so a second publisher, or another process, can recover them.
//
// It implements only the conditional requests godo makes and checks no
// signatures. It says nothing about a real provider's behavior or latency.
type Bucket struct{ objects *storetest.Memory }

// NewBucket returns an empty bucket.
func NewBucket() *Bucket { return &Bucket{storetest.New(time.Now)} }

type listing struct {
	XMLName     xml.Name `xml:"ListBucketResult"`
	IsTruncated bool
	Contents    []listed
}

type listed struct {
	Key          string
	Size         int64
	LastModified time.Time
}

// ServeHTTP implements http.Handler. Wrap it to inject storage faults.
func (b *Bucket) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx, key := r.Context(), strings.TrimPrefix(r.URL.Path, "/")
	switch query := r.URL.Query(); {
	case r.Method == http.MethodGet && query.Get("list-type") == "2":
		bucket := strings.TrimSuffix(key, "/") + "/"
		items, err := b.objects.List(ctx, bucket+query.Get("prefix"))
		if err != nil {
			s3Error(w, http.StatusInternalServerError, "InternalError")
			return
		}
		var out listing
		for _, item := range items {
			out.Contents = append(out.Contents, listed{strings.TrimPrefix(item.Key, bucket), item.Size, item.LastModified.UTC()})
		}
		w.Header().Set("Content-Type", "application/xml")
		_ = xml.NewEncoder(w).Encode(out)
	case r.Method == http.MethodGet:
		body, version, err := b.objects.Get(ctx, key)
		if errors.Is(err, store.ErrNotFound) {
			s3Error(w, http.StatusNotFound, "NoSuchKey")
			return
		}
		if err != nil {
			s3Error(w, http.StatusInternalServerError, "InternalError")
			return
		}
		w.Header().Set("ETag", `"`+version+`"`)
		_, _ = w.Write(body)
	case r.Method == http.MethodPut:
		b.put(w, r, key)
	case r.Method == http.MethodDelete:
		if err := b.objects.DeleteImmutable(ctx, key); err != nil {
			s3Error(w, http.StatusInternalServerError, "InternalError")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		s3Error(w, http.StatusNotImplemented, "NotImplemented")
	}
}

func (b *Bucket) put(w http.ResponseWriter, r *http.Request, key string) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		s3Error(w, http.StatusBadRequest, "IncompleteBody")
		return
	}
	var version string
	var applied bool
	match := r.Header.Get("If-Match")
	switch {
	case match != "":
		version, applied, err = b.objects.PutIfMatch(r.Context(), key, body, strings.Trim(match, `"`))
	case r.Header.Get("If-None-Match") == "*":
		version, applied, err = b.objects.PutIfAbsent(r.Context(), key, body)
	default:
		s3Error(w, http.StatusNotImplemented, "NotImplemented")
		return
	}
	switch {
	case err != nil:
		s3Error(w, http.StatusInternalServerError, "InternalError")
	case !applied:
		s3Error(w, http.StatusPreconditionFailed, "PreconditionFailed")
	default:
		w.Header().Set("ETag", `"`+version+`"`)
	}
}

func s3Error(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, "<Error><Code>"+code+"</Code></Error>")
}
