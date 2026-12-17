package pail

import (
	"context"
	"encoding/xml"
	"fmt"
	"iter"
	"net/http"
	"net/url"
	"strconv"
)

type listObjectsV2Result struct {
	IsTruncated           bool   `xml:"IsTruncated"`
	EncodingType          string `xml:"EncodingType"`
	NextContinuationToken string `xml:"NextContinuationToken"`
	Contents              []struct {
		Key          string `xml:"Key"`
		LastModified string `xml:"LastModified"`
		ETag         string `xml:"ETag"`
		Size         int64  `xml:"Size"`
	} `xml:"Contents"`
	CommonPrefixes []struct {
		Prefix string `xml:"Prefix"`
	} `xml:"CommonPrefixes"`
}

// List returns an iterator over objects (and common prefixes when Delimiter is set)
// in lexical key order using ListObjectsV2 pagination.
func (b *Bucket) List(ctx context.Context, opts *ListOptions) iter.Seq2[ListEntry, error] {
	return func(yield func(ListEntry, error) bool) {
		if b.name == "" {
			yield(ListEntry{}, fmt.Errorf("s3: bucket name is required"))
			return
		}

		var prefix, delimiter, startAfter string
		var limit, pageSize int
		if opts != nil {
			prefix = opts.Prefix
			delimiter = opts.Delimiter
			startAfter = opts.StartAfter
			limit = opts.Limit
			pageSize = opts.PageSize
		}
		if pageSize <= 0 || pageSize > 1000 {
			pageSize = 1000
		}

		var token string
		yielded := 0

		for {
			maxKeys := pageSize
			if limit > 0 {
				rem := limit - yielded
				if rem <= 0 {
					return
				}
				if rem < maxKeys {
					maxKeys = rem
				}
			}

			q := url.Values{
				"list-type":     {"2"},
				"encoding-type": {"url"},
				"max-keys":      {strconv.Itoa(maxKeys)},
			}
			if prefix != "" {
				q.Set("prefix", prefix)
			}
			if delimiter != "" {
				q.Set("delimiter", delimiter)
			}
			if token != "" {
				q.Set("continuation-token", token)
			} else if startAfter != "" {
				q.Set("start-after", startAfter)
			}

			resp, err := b.client.do(ctx, requestSpec{
				method:       http.MethodGet,
				bucket:       b.name,
				query:        q,
				expectStatus: []int{http.StatusOK},
			})
			if err != nil {
				yield(ListEntry{}, err)
				return
			}

			var out listObjectsV2Result
			decErr := xml.NewDecoder(resp.Body).Decode(&out)
			drainBody(resp.Body)
			_ = resp.Body.Close()
			if decErr != nil {
				yield(ListEntry{}, fmt.Errorf("s3: decode ListObjectsV2 response: %w", decErr))
				return
			}

			urlEncoded := out.EncodingType == "url"
			entries, err := mergeListEntries(&out, urlEncoded)
			if err != nil {
				yield(ListEntry{}, err)
				return
			}

			for _, entry := range entries {
				if !yield(entry, nil) {
					return
				}
				yielded++
				if limit > 0 && yielded >= limit {
					return
				}
			}

			if !out.IsTruncated || out.NextContinuationToken == "" {
				return
			}
			token = out.NextContinuationToken
		}
	}
}

// mergeListEntries merges the lexically sorted Contents and CommonPrefixes
// arrays from a single ListObjectsV2 page into a single lexically sorted slice.
func mergeListEntries(out *listObjectsV2Result, urlEncoded bool) ([]ListEntry, error) {
	objects := make([]ListEntry, len(out.Contents))
	for i, c := range out.Contents {
		key, err := decodeS3String(c.Key, urlEncoded)
		if err != nil {
			return nil, fmt.Errorf("s3: decode listed key %q: %w", c.Key, err)
		}
		var modTime = parseS3TimeOrZero(c.LastModified)
		objects[i] = ListEntry{
			ObjectInfo: ObjectInfo{
				Key:          key,
				Size:         c.Size,
				ETag:         c.ETag,
				LastModified: modTime,
			},
		}
	}

	prefixes := make([]ListEntry, len(out.CommonPrefixes))
	for i, cp := range out.CommonPrefixes {
		p, err := decodeS3String(cp.Prefix, urlEncoded)
		if err != nil {
			return nil, fmt.Errorf("s3: decode common prefix %q: %w", cp.Prefix, err)
		}
		prefixes[i] = ListEntry{
			ObjectInfo: ObjectInfo{Key: p},
			IsPrefix:   true,
		}
	}

	if len(prefixes) == 0 {
		return objects, nil
	}
	if len(objects) == 0 {
		return prefixes, nil
	}

	merged := make([]ListEntry, 0, len(objects)+len(prefixes))
	i, j := 0, 0
	for i < len(objects) && j < len(prefixes) {
		if objects[i].Key <= prefixes[j].Key {
			merged = append(merged, objects[i])
			i++
		} else {
			merged = append(merged, prefixes[j])
			j++
		}
	}
	merged = append(merged, objects[i:]...)
	merged = append(merged, prefixes[j:]...)
	return merged, nil
}

func decodeS3String(s string, urlEncoded bool) (string, error) {
	if !urlEncoded {
		return s, nil
	}
	return url.QueryUnescape(s)
}
