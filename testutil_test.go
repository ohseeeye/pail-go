package pail

import (
	"bytes"
	"crypto/md5"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ohseeeye/pail-go/auth"
)

// handlerTransport executes an http.Handler in-process without opening TCP sockets.
type handlerTransport struct {
	h http.Handler
}

func (ht handlerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	r2 := req.Clone(req.Context())
	if r2.Body == nil {
		r2.Body = http.NoBody
	}
	ht.h.ServeHTTP(rec, r2)
	return rec.Result(), nil
}

type memObject struct {
	data        []byte
	contentType string
	etag        string
	modified    time.Time
	metadata    map[string]string
}

type fakeUpload struct {
	key         string
	id          string
	contentType string
	metadata    map[string]string
	initiated   time.Time
	parts       map[int]fakePart
}

type fakePart struct {
	data []byte
	etag string
}

// fakeS3 is a unified in-memory S3 HTTP handler used across unit tests.
type fakeS3 struct {
	mu                sync.Mutex
	buckets           map[string]map[string]*memObject
	uploads           map[string]map[string]*fakeUpload
	nextUploadSeq     int
	ignoreRange       bool
	requireAuth       string
	requireSHA        bool
	disableBatchDel   bool
	inlineCopyErr     bool
	inlineCompleteErr bool
	deleteKeysErr     map[string]string

	lastReqHdr       http.Header
	lastReqPath      string
	batchDeleteCalls atomic.Int32
	listPagesServed  atomic.Int32
	putObjectCalls   atomic.Int32
	uploadPartCalls  atomic.Int32
}

func newFakeS3() *fakeS3 {
	return &fakeS3{
		buckets:       make(map[string]map[string]*memObject),
		uploads:       make(map[string]map[string]*fakeUpload),
		deleteKeysErr: make(map[string]string),
	}
}

func newTestClient(t *testing.T, f *fakeS3, opts Options) *Client {
	t.Helper()
	if opts.Endpoint == "" {
		opts.Endpoint = "http://s3.local:9000"
	}
	if opts.Auth == nil {
		opts.Auth = auth.StaticSigV4("test-ak", "test-sk", "", "us-east-1")
	}
	opts.PathStyle = true
	opts.Transport = handlerTransport{h: f}
	c, err := New(&opts)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.lastReqHdr = r.Header.Clone()
	f.lastReqPath = r.URL.EscapedPath()

	if f.requireAuth != "" && !strings.HasPrefix(r.Header.Get("Authorization"), f.requireAuth) {
		writeXML(w, http.StatusForbidden, `<Error><Code>AccessDenied</Code><Message>denied</Message><RequestId>req-1</RequestId></Error>`)
		return
	}
	if f.requireSHA {
		if h := r.Header.Get("X-Amz-Content-Sha256"); h == "" || h == auth.UnsignedPayload {
			writeXML(w, http.StatusForbidden, `<Error><Code>AccessDenied</Code><Message>signed payload required</Message></Error>`)
			return
		}
	}

	if r.URL.Path == "/" && r.Method == http.MethodGet {
		var b strings.Builder
		b.WriteString(`<ListAllMyBucketsResult><Buckets>`)
		for name := range f.buckets {
			fmt.Fprintf(&b, `<Bucket><Name>%s</Name><CreationDate>2026-01-02T03:04:05Z</CreationDate></Bucket>`, name)
		}
		b.WriteString(`</Buckets></ListAllMyBucketsResult>`)
		writeXML(w, http.StatusOK, b.String())
		return
	}

	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	bucketName, key, hasKey := strings.Cut(trimmed, "/")
	q := r.URL.Query()

	if !hasKey || key == "" {
		f.handleBucket(w, r, bucketName, q)
		return
	}
	f.handleObject(w, r, bucketName, key, q)
}

func (f *fakeS3) handleBucket(w http.ResponseWriter, r *http.Request, bucketName string, q url.Values) {
	switch r.Method {
	case http.MethodPut:
		if _, exists := f.buckets[bucketName]; exists {
			writeXML(w, http.StatusConflict, `<Error><Code>BucketAlreadyOwnedByYou</Code><Message>exists</Message></Error>`)
			return
		}
		f.buckets[bucketName] = make(map[string]*memObject)
		f.uploads[bucketName] = make(map[string]*fakeUpload)
		w.WriteHeader(http.StatusOK)
		return
	case http.MethodHead:
		if _, exists := f.buckets[bucketName]; !exists {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		return
	case http.MethodDelete:
		objs, exists := f.buckets[bucketName]
		if !exists {
			writeXML(w, http.StatusNotFound, `<Error><Code>NoSuchBucket</Code><Message>missing</Message></Error>`)
			return
		}
		if len(objs) > 0 {
			writeXML(w, http.StatusConflict, `<Error><Code>BucketNotEmpty</Code><Message>not empty</Message></Error>`)
			return
		}
		delete(f.buckets, bucketName)
		delete(f.uploads, bucketName)
		w.WriteHeader(http.StatusNoContent)
		return
	}

	objs, exists := f.buckets[bucketName]
	if !exists {
		writeXML(w, http.StatusNotFound, `<Error><Code>NoSuchBucket</Code><Message>missing</Message></Error>`)
		return
	}

	if r.Method == http.MethodPost && q.Has("delete") {
		f.batchDeleteCalls.Add(1)
		if f.disableBatchDel {
			writeXML(w, http.StatusNotImplemented, `<Error><Code>NotImplemented</Code><Message>not supported</Message></Error>`)
			return
		}
		body, _ := io.ReadAll(r.Body)
		wantMD5 := md5.Sum(body)
		if r.Header.Get("Content-MD5") != base64.StdEncoding.EncodeToString(wantMD5[:]) {
			writeXML(w, http.StatusBadRequest, `<Error><Code>BadDigest</Code><Message>bad content-md5</Message></Error>`)
			return
		}
		var req deleteObjectsRequest
		if err := xml.Unmarshal(body, &req); err != nil {
			writeXML(w, http.StatusBadRequest, `<Error><Code>MalformedXML</Code><Message>bad xml</Message></Error>`)
			return
		}
		var resp strings.Builder
		resp.WriteString(`<DeleteResult>`)
		for _, target := range req.Objects {
			if code, fail := f.deleteKeysErr[target.Key]; fail {
				fmt.Fprintf(&resp, `<Error><Key>%s</Key><Code>%s</Code><Message>denied</Message></Error>`, xmlEscape(target.Key), code)
				continue
			}
			delete(objs, target.Key)
		}
		resp.WriteString(`</DeleteResult>`)
		writeXML(w, http.StatusOK, resp.String())
		return
	}

	if r.Method == http.MethodGet && q.Has("uploads") {
		f.handleListUploads(w, bucketName, q)
		return
	}

	if r.Method == http.MethodGet && q.Get("list-type") == "2" {
		f.handleListObjectsV2(w, objs, q)
		return
	}

	w.WriteHeader(http.StatusMethodNotAllowed)
}

func (f *fakeS3) handleListUploads(w http.ResponseWriter, bucketName string, q url.Values) {
	prefix := q.Get("prefix")
	keyMarker := q.Get("key-marker")
	uploadMarker := q.Get("upload-id-marker")
	maxUploads := 1000
	if m, err := strconv.Atoi(q.Get("max-uploads")); err == nil && m > 0 {
		maxUploads = m
	}
	var list []*fakeUpload
	for _, u := range f.uploads[bucketName] {
		if prefix != "" && !strings.HasPrefix(u.key, prefix) {
			continue
		}
		if keyMarker != "" && (u.key < keyMarker || (u.key == keyMarker && u.id <= uploadMarker)) {
			continue
		}
		list = append(list, u)
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].key == list[j].key {
			return list[i].id < list[j].id
		}
		return list[i].key < list[j].key
	})
	truncated := false
	var nextKey, nextID string
	if len(list) > maxUploads {
		truncated = true
		list = list[:maxUploads]
		nextKey = list[len(list)-1].key
		nextID = list[len(list)-1].id
	}
	var b strings.Builder
	b.WriteString(`<ListMultipartUploadsResult><EncodingType>url</EncodingType>`)
	fmt.Fprintf(&b, `<IsTruncated>%v</IsTruncated>`, truncated)
	if truncated {
		fmt.Fprintf(&b, `<NextKeyMarker>%s</NextKeyMarker><NextUploadIdMarker>%s</NextUploadIdMarker>`,
			url.QueryEscape(nextKey), nextID)
	}
	for _, u := range list {
		fmt.Fprintf(&b, `<Upload><Key>%s</Key><UploadId>%s</UploadId><Initiated>%s</Initiated></Upload>`,
			url.QueryEscape(u.key), u.id, u.initiated.UTC().Format(time.RFC3339))
	}
	b.WriteString(`</ListMultipartUploadsResult>`)
	writeXML(w, http.StatusOK, b.String())
}

func (f *fakeS3) handleListObjectsV2(w http.ResponseWriter, objs map[string]*memObject, q url.Values) {
	f.listPagesServed.Add(1)
	prefix := q.Get("prefix")
	delimiter := q.Get("delimiter")
	after := q.Get("start-after")
	if tok := q.Get("continuation-token"); tok != "" {
		after = tok
	}
	maxKeys := 1000
	if m, err := strconv.Atoi(q.Get("max-keys")); err == nil && m > 0 {
		maxKeys = m
	}

	keys := make([]string, 0, len(objs))
	for k := range objs {
		if prefix != "" && !strings.HasPrefix(k, prefix) {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)

	type item struct {
		key      string
		isPrefix bool
		obj      *memObject
	}
	seenPrefix := make(map[string]bool)
	var items []item
	for _, k := range keys {
		if delimiter != "" {
			rest := strings.TrimPrefix(k, prefix)
			if idx := strings.Index(rest, delimiter); idx >= 0 {
				cp := prefix + rest[:idx+len(delimiter)]
				if after != "" && cp <= after {
					continue
				}
				if !seenPrefix[cp] {
					seenPrefix[cp] = true
					items = append(items, item{key: cp, isPrefix: true})
				}
				continue
			}
		}
		if after != "" && k <= after {
			continue
		}
		items = append(items, item{key: k, obj: objs[k]})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].key < items[j].key })

	truncated := false
	var nextTok string
	if len(items) > maxKeys {
		truncated = true
		items = items[:maxKeys]
		nextTok = items[len(items)-1].key
	}

	var b strings.Builder
	b.WriteString(`<ListBucketResult><EncodingType>url</EncodingType>`)
	fmt.Fprintf(&b, `<IsTruncated>%v</IsTruncated>`, truncated)
	if truncated {
		fmt.Fprintf(&b, `<NextContinuationToken>%s</NextContinuationToken>`, xmlEscape(nextTok))
	}
	for _, it := range items {
		if !it.isPrefix {
			fmt.Fprintf(&b, `<Contents><Key>%s</Key><Size>%d</Size><ETag>%s</ETag><LastModified>%s</LastModified></Contents>`,
				url.QueryEscape(it.key), len(it.obj.data), xmlEscape(it.obj.etag), it.obj.modified.UTC().Format(time.RFC3339))
		}
	}
	for _, it := range items {
		if it.isPrefix {
			fmt.Fprintf(&b, `<CommonPrefixes><Prefix>%s</Prefix></CommonPrefixes>`, url.QueryEscape(it.key))
		}
	}
	b.WriteString(`</ListBucketResult>`)
	writeXML(w, http.StatusOK, b.String())
}

func (f *fakeS3) handleObject(w http.ResponseWriter, r *http.Request, bucketName, key string, q url.Values) {
	objs, ok := f.buckets[bucketName]
	if !ok {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		writeXML(w, http.StatusNotFound, `<Error><Code>NoSuchBucket</Code><Message>no bucket</Message></Error>`)
		return
	}

	if r.Method == http.MethodPost && q.Has("uploads") {
		f.nextUploadSeq++
		id := fmt.Sprintf("up-%04d", f.nextUploadSeq)
		f.uploads[bucketName][id] = &fakeUpload{
			key:         key,
			id:          id,
			contentType: r.Header.Get("Content-Type"),
			metadata:    extractMeta(r.Header),
			initiated:   time.Now().UTC(),
			parts:       make(map[int]fakePart),
		}
		writeXML(w, http.StatusOK, fmt.Sprintf(`<InitiateMultipartUploadResult><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, id))
		return
	}

	if uploadID := q.Get("uploadId"); uploadID != "" {
		f.handleMultipartObject(w, r, bucketName, key, uploadID, q, objs)
		return
	}

	if r.Method == http.MethodPut && r.Header.Get("X-Amz-Copy-Source") != "" {
		f.handleCopyObject(w, r, key, objs)
		return
	}

	switch r.Method {
	case http.MethodPut:
		f.putObjectCalls.Add(1)
		if r.Header.Get("If-None-Match") == "*" {
			if _, exists := objs[key]; exists {
				writeXML(w, http.StatusPreconditionFailed, `<Error><Code>PreconditionFailed</Code><Message>exists</Message></Error>`)
				return
			}
		}
		if want := r.Header.Get("If-Match"); want != "" {
			existing, exists := objs[key]
			if !exists || existing.etag != want {
				writeXML(w, http.StatusPreconditionFailed, `<Error><Code>PreconditionFailed</Code><Message>etag mismatch</Message></Error>`)
				return
			}
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if wantHash := r.Header.Get("X-Amz-Content-Sha256"); wantHash != "" && wantHash != auth.UnsignedPayload {
			if sha256Hex(data) != wantHash {
				writeXML(w, http.StatusBadRequest, `<Error><Code>XAmzContentSHA256Mismatch</Code><Message>hash mismatch</Message></Error>`)
				return
			}
		}
		etag := `"` + sha256Hex(data)[:16] + `"`
		objs[key] = &memObject{
			data:        data,
			contentType: r.Header.Get("Content-Type"),
			etag:        etag,
			modified:    time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC),
			metadata:    extractMeta(r.Header),
		}
		w.Header().Set("ETag", etag)
		w.WriteHeader(http.StatusOK)

	case http.MethodHead, http.MethodGet:
		obj, exists := objs[key]
		if !exists {
			if r.Method == http.MethodHead {
				w.Header().Set("X-Amz-Request-Id", "head-404")
				w.WriteHeader(http.StatusNotFound)
				return
			}
			writeXML(w, http.StatusNotFound, `<Error><Code>NoSuchKey</Code><Message>not found</Message><RequestId>get-404</RequestId></Error>`)
			return
		}
		if want := r.Header.Get("If-Match"); want != "" && obj.etag != want {
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		w.Header().Set("ETag", obj.etag)
		w.Header().Set("Last-Modified", obj.modified.UTC().Format(http.TimeFormat))
		if obj.contentType != "" {
			w.Header().Set("Content-Type", obj.contentType)
		}
		for k, v := range obj.metadata {
			w.Header().Set("X-Amz-Meta-"+k, v)
		}
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
			w.WriteHeader(http.StatusOK)
			return
		}
		if rng := r.Header.Get("Range"); rng != "" && !f.ignoreRange {
			f.serveRange(w, obj.data, rng)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(obj.data)

	case http.MethodDelete:
		delete(objs, key)
		w.WriteHeader(http.StatusNoContent)
	}
}

func (f *fakeS3) handleMultipartObject(w http.ResponseWriter, r *http.Request, bucketName, key, uploadID string, q url.Values, objs map[string]*memObject) {
	up, exists := f.uploads[bucketName][uploadID]
	if !exists || up.key != key {
		writeXML(w, http.StatusNotFound, `<Error><Code>NoSuchUpload</Code><Message>no upload</Message></Error>`)
		return
	}
	switch r.Method {
	case http.MethodPut:
		partNum, err := strconv.Atoi(q.Get("partNumber"))
		if err != nil || partNum < 1 {
			writeXML(w, http.StatusBadRequest, `<Error><Code>InvalidArgument</Code><Message>bad part</Message></Error>`)
			return
		}
		if copySrc := r.Header.Get("X-Amz-Copy-Source"); copySrc != "" {
			srcObj, ok := f.resolveCopySource(copySrc)
			if !ok {
				writeXML(w, http.StatusNotFound, `<Error><Code>NoSuchKey</Code><Message>missing src</Message></Error>`)
				return
			}
			if srcIfMatch := r.Header.Get("X-Amz-Copy-Source-If-Match"); srcIfMatch != "" && srcObj.etag != srcIfMatch {
				writeXML(w, http.StatusPreconditionFailed, `<Error><Code>PreconditionFailed</Code><Message>copy source etag mismatch</Message></Error>`)
				return
			}
			var chunk []byte
			if rawRange := r.Header.Get("X-Amz-Copy-Source-Range"); rawRange != "" {
				rng, _ := strings.CutPrefix(rawRange, "bytes=")
				sStr, eStr, _ := strings.Cut(rng, "-")
				s, _ := strconv.Atoi(sStr)
				e, _ := strconv.Atoi(eStr)
				chunk = slices.Clone(srcObj.data[s : e+1])
			} else {
				chunk = slices.Clone(srcObj.data)
			}
			etag := `"` + sha256Hex(chunk)[:16] + `"`
			up.parts[partNum] = fakePart{data: chunk, etag: etag}
			writeXML(w, http.StatusOK, fmt.Sprintf(`<CopyPartResult><ETag>%s</ETag></CopyPartResult>`, etag))
			return
		}
		f.uploadPartCalls.Add(1)
		data, _ := io.ReadAll(r.Body)
		etag := `"` + sha256Hex(data)[:16] + `"`
		up.parts[partNum] = fakePart{data: data, etag: etag}
		w.Header().Set("ETag", etag)
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		var nums []int
		for n := range up.parts {
			nums = append(nums, n)
		}
		sort.Ints(nums)
		var b strings.Builder
		b.WriteString(`<ListPartsResult><IsTruncated>false</IsTruncated>`)
		for _, n := range nums {
			p := up.parts[n]
			fmt.Fprintf(&b, `<Part><PartNumber>%d</PartNumber><Size>%d</Size><ETag>%s</ETag></Part>`, n, len(p.data), p.etag)
		}
		b.WriteString(`</ListPartsResult>`)
		writeXML(w, http.StatusOK, b.String())

	case http.MethodPost:
		if f.inlineCompleteErr {
			writeXML(w, http.StatusOK, `<Error><Code>InternalError</Code><Message>inline complete failure</Message></Error>`)
			return
		}
		existing, dstExists := objs[key]
		if r.Header.Get("If-None-Match") == "*" && dstExists {
			writeXML(w, http.StatusPreconditionFailed, `<Error><Code>PreconditionFailed</Code><Message>exists</Message></Error>`)
			return
		}
		if ifMatch := r.Header.Get("If-Match"); ifMatch != "" && (!dstExists || existing.etag != ifMatch) {
			writeXML(w, http.StatusPreconditionFailed, `<Error><Code>PreconditionFailed</Code><Message>etag mismatch</Message></Error>`)
			return
		}
		var req completeMultipartUploadRequest
		body, _ := io.ReadAll(r.Body)
		if err := xml.Unmarshal(body, &req); err != nil {
			writeXML(w, http.StatusBadRequest, `<Error><Code>MalformedXML</Code><Message>bad xml</Message></Error>`)
			return
		}
		var combined bytes.Buffer
		for _, p := range req.Parts {
			fp, ok := up.parts[p.PartNumber]
			if !ok || fp.etag != p.ETag {
				writeXML(w, http.StatusBadRequest, `<Error><Code>InvalidPart</Code><Message>part mismatch</Message></Error>`)
				return
			}
			combined.Write(fp.data)
		}
		data := combined.Bytes()
		etag := fmt.Sprintf(`"%s-%d"`, sha256Hex(data)[:16], len(req.Parts))
		objs[key] = &memObject{
			data:        data,
			contentType: up.contentType,
			etag:        etag,
			modified:    time.Now().UTC(),
			metadata:    up.metadata,
		}
		delete(f.uploads[bucketName], uploadID)
		writeXML(w, http.StatusOK, fmt.Sprintf(`<CompleteMultipartUploadResult><ETag>%s</ETag></CompleteMultipartUploadResult>`, etag))

	case http.MethodDelete:
		delete(f.uploads[bucketName], uploadID)
		w.WriteHeader(http.StatusNoContent)
	}
}

func (f *fakeS3) handleCopyObject(w http.ResponseWriter, r *http.Request, key string, objs map[string]*memObject) {
	if f.inlineCopyErr {
		writeXML(w, http.StatusOK, `<Error><Code>InternalError</Code><Message>inline copy failure</Message></Error>`)
		return
	}
	srcObj, ok := f.resolveCopySource(r.Header.Get("X-Amz-Copy-Source"))
	if !ok {
		writeXML(w, http.StatusNotFound, `<Error><Code>NoSuchKey</Code><Message>missing src</Message></Error>`)
		return
	}
	if srcIfMatch := r.Header.Get("X-Amz-Copy-Source-If-Match"); srcIfMatch != "" && srcObj.etag != srcIfMatch {
		writeXML(w, http.StatusPreconditionFailed, `<Error><Code>PreconditionFailed</Code><Message>copy source etag mismatch</Message></Error>`)
		return
	}
	existing, dstExists := objs[key]
	if r.Header.Get("If-None-Match") == "*" && dstExists {
		writeXML(w, http.StatusPreconditionFailed, `<Error><Code>PreconditionFailed</Code><Message>exists</Message></Error>`)
		return
	}
	if ifMatch := r.Header.Get("If-Match"); ifMatch != "" && (!dstExists || existing.etag != ifMatch) {
		writeXML(w, http.StatusPreconditionFailed, `<Error><Code>PreconditionFailed</Code><Message>etag mismatch</Message></Error>`)
		return
	}
	ct := srcObj.contentType
	meta := make(map[string]string)
	if r.Header.Get("X-Amz-Metadata-Directive") == "REPLACE" {
		ct = r.Header.Get("Content-Type")
		meta = extractMeta(r.Header)
	} else {
		for k, v := range srcObj.metadata {
			meta[k] = v
		}
	}
	copied := &memObject{
		data:        slices.Clone(srcObj.data),
		contentType: ct,
		etag:        srcObj.etag,
		modified:    time.Now().UTC(),
		metadata:    meta,
	}
	objs[key] = copied
	writeXML(w, http.StatusOK, fmt.Sprintf(`<CopyObjectResult><ETag>%s</ETag><LastModified>%s</LastModified></CopyObjectResult>`,
		copied.etag, copied.modified.Format(time.RFC3339)))
}

func (f *fakeS3) serveRange(w http.ResponseWriter, data []byte, rng string) {
	spec, ok := strings.CutPrefix(rng, "bytes=")
	if !ok {
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}
	startStr, endStr, ok := strings.Cut(spec, "-")
	if !ok {
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}
	start, err := strconv.Atoi(startStr)
	if err != nil || start < 0 || start >= len(data) {
		writeXML(w, http.StatusRequestedRangeNotSatisfiable, `<Error><Code>InvalidRange</Code><Message>bad range</Message></Error>`)
		return
	}
	end := len(data) - 1
	if endStr != "" {
		e, err := strconv.Atoi(endStr)
		if err != nil || e < start {
			writeXML(w, http.StatusRequestedRangeNotSatisfiable, `<Error><Code>InvalidRange</Code><Message>bad range</Message></Error>`)
			return
		}
		if e < end {
			end = e
		}
	}
	slice := data[start : end+1]
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
	w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
	w.WriteHeader(http.StatusPartialContent)
	_, _ = w.Write(slice)
}

func (f *fakeS3) resolveCopySource(raw string) (*memObject, bool) {
	trimmed := strings.TrimPrefix(raw, "/")
	srcBucket, encKey, ok := strings.Cut(trimmed, "/")
	if !ok {
		return nil, false
	}
	srcBucket, _ = url.PathUnescape(srcBucket)
	srcKey, _ := url.PathUnescape(encKey)
	objs, ok := f.buckets[srcBucket]
	if !ok {
		return nil, false
	}
	obj, ok := objs[srcKey]
	return obj, ok
}

func extractMeta(h http.Header) map[string]string {
	meta := make(map[string]string)
	for k, v := range h {
		if mk, ok := strings.CutPrefix(strings.ToLower(k), "x-amz-meta-"); ok && len(v) > 0 {
			meta[mk] = strings.Join(v, ",")
		}
	}
	return meta
}

func writeXML(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func xmlEscape(s string) string {
	var b bytes.Buffer
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}
