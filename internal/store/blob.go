package store

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"io"
)

// VerifyBlob wraps a reader with bounded streaming verification. The caller
// must validate size and digest before opening the object.
func VerifyBlob(body io.ReadCloser, size int64, digest string) io.ReadCloser {
	return &blobReader{
		body: body, limited: io.LimitedReader{R: body, N: size + 1},
		hash: sha256.New(), size: size, digest: digest,
	}
}

type blobReader struct {
	body    io.ReadCloser
	limited io.LimitedReader
	hash    hash.Hash
	size    int64
	digest  string
	read    int64
	err     error
}

func (r *blobReader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	n, err := r.limited.Read(p)
	r.read += int64(n)
	if r.read > r.size || err == io.EOF && r.read != r.size {
		r.err = fmt.Errorf("blob size mismatch: got %d, want %d", r.read, r.size)
		return 0, r.err
	}
	_, _ = r.hash.Write(p[:n])
	if err == io.EOF {
		if got := hex.EncodeToString(r.hash.Sum(nil)); got != r.digest {
			r.err = fmt.Errorf("blob digest mismatch: got %s, want %s", got, r.digest)
			return 0, r.err
		}
		r.err = io.EOF
	}
	return n, err
}

func (r *blobReader) Close() error { return r.body.Close() }
