package pail

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sync"
)

const maxDeleteBatch = 1000

type deleteObjectsRequest struct {
	XMLName xml.Name             `xml:"http://s3.amazonaws.com/doc/2006-03-01/ Delete"`
	Quiet   bool                 `xml:"Quiet"`
	Objects []deleteObjectTarget `xml:"Object"`
}

type deleteObjectTarget struct {
	Key string `xml:"Key"`
}

type deleteObjectsResult struct {
	Errors []struct {
		Key     string `xml:"Key"`
		Code    string `xml:"Code"`
		Message string `xml:"Message"`
	} `xml:"Error"`
}

// DeleteMany deletes keys in batches of up to 1,000 using S3 DeleteObjects,
// returning any per-key failures reported by the server.
//
// If [DeleteOptions.FallbackSingleDelete] is true and the server reports
// [ErrUnsupported], DeleteMany falls back to concurrent single DeleteObject calls.
func (b *Bucket) DeleteMany(ctx context.Context, keys []string, opts *DeleteOptions) ([]DeleteError, error) {
	if b.name == "" {
		return nil, errors.New("s3: bucket name is required")
	}
	if len(keys) == 0 {
		return nil, nil
	}

	var allErrs []DeleteError
	for start := 0; start < len(keys); start += maxDeleteBatch {
		end := start + maxDeleteBatch
		if end > len(keys) {
			end = len(keys)
		}
		batch := keys[start:end]

		batchErrs, err := b.deleteBatch(ctx, batch)
		if err != nil {
			if opts != nil && opts.FallbackSingleDelete && errors.Is(err, ErrUnsupported) {
				fallbackErrs, fbErr := b.deleteSingleFallback(ctx, keys[start:], opts.Concurrency)
				allErrs = append(allErrs, fallbackErrs...)
				return allErrs, fbErr
			}
			return allErrs, err
		}
		allErrs = append(allErrs, batchErrs...)
	}
	return allErrs, nil
}

func (b *Bucket) deleteBatch(ctx context.Context, keys []string) ([]DeleteError, error) {
	reqBody := deleteObjectsRequest{
		Quiet:   true,
		Objects: make([]deleteObjectTarget, len(keys)),
	}
	for i, k := range keys {
		reqBody.Objects[i] = deleteObjectTarget{Key: k}
	}
	payload, err := xml.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("s3: encode DeleteObjects request: %w", err)
	}

	sumMD5 := md5.Sum(payload)
	headers := make(http.Header)
	headers.Set("Content-Type", "application/xml")
	headers.Set("Content-MD5", base64.StdEncoding.EncodeToString(sumMD5[:]))

	var payloadHash string
	if b.client.payloadSigning != PayloadUnsigned {
		payloadHash = sha256Hex(payload)
	}

	resp, err := b.client.do(ctx, requestSpec{
		method:        http.MethodPost,
		bucket:        b.name,
		query:         url.Values{"delete": {""}},
		headers:       headers,
		body:          bytes.NewReader(payload),
		contentLength: int64(len(payload)),
		payloadHash:   payloadHash,
		expectStatus:  []int{http.StatusOK},
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		drainBody(resp.Body)
		_ = resp.Body.Close()
	}()

	var res deleteObjectsResult
	if err := xml.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, fmt.Errorf("s3: decode DeleteObjects response: %w", err)
	}

	if len(res.Errors) == 0 {
		return nil, nil
	}
	out := make([]DeleteError, len(res.Errors))
	for i, e := range res.Errors {
		out[i] = DeleteError{
			Key:     e.Key,
			Code:    e.Code,
			Message: e.Message,
		}
	}
	return out, nil
}

func (b *Bucket) deleteSingleFallback(ctx context.Context, keys []string, concurrency int) ([]DeleteError, error) {
	if concurrency <= 0 {
		concurrency = 4
	}
	sem := make(chan struct{}, concurrency)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		delErrs  []DeleteError
		firstErr error
	)
	for _, k := range keys {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return delErrs, ctx.Err()
		}
		wg.Add(1)
		go func(key string) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := b.Delete(ctx, key); err != nil {
				mu.Lock()
				var s3Err *Error
				if errors.As(err, &s3Err) {
					delErrs = append(delErrs, DeleteError{
						Key:     key,
						Code:    s3Err.Code,
						Message: s3Err.Message,
					})
				} else if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			}
		}(k)
	}
	wg.Wait()
	return delErrs, firstErr
}
