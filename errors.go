package pail

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
)

// Sentinel errors returned by [Client] and [Bucket] methods.
// Callers should check them with [errors.Is].
var (
	// ErrNotFound reports that the requested object does not exist.
	ErrNotFound = errors.New("s3: object not found")

	// ErrBucketNotFound reports that the target bucket does not exist.
	ErrBucketNotFound = errors.New("s3: bucket not found")

	// ErrUploadNotFound reports that the multipart upload ID does not exist.
	ErrUploadNotFound = errors.New("s3: multipart upload not found")

	// ErrBucketExists reports that the bucket already exists.
	ErrBucketExists = errors.New("s3: bucket already exists")

	// ErrBucketNotEmpty reports that the bucket cannot be deleted because it is not empty.
	ErrBucketNotEmpty = errors.New("s3: bucket not empty")

	// ErrPreconditionFailed reports that an If-Match or If-None-Match condition failed.
	ErrPreconditionFailed = errors.New("s3: precondition failed")

	// ErrAccessDenied reports an authentication or authorization failure.
	ErrAccessDenied = errors.New("s3: access denied")

	// ErrInvalidRange reports that a requested byte range cannot be satisfied.
	ErrInvalidRange = errors.New("s3: invalid byte range")

	// ErrPartTooSmall reports that a non-final multipart part is smaller than S3's minimum part size.
	ErrPartTooSmall = errors.New("s3: multipart part smaller than minimum size")

	// ErrUnsupported reports that the configured provider or authorizer does not support the operation.
	ErrUnsupported = errors.New("s3: operation unsupported")
)

// Error represents a structured error response returned by an S3 server.
// Use [errors.Is] with sentinel errors (such as [ErrNotFound]) or [errors.As]
// to inspect the wire-level S3 error code and request ID.
type Error struct {
	StatusCode int
	Code       string
	Message    string
	RequestID  string
	Resource   string
}

// Error implements the [error] interface.
func (e *Error) Error() string {
	switch {
	case e.Code != "" && e.Message != "":
		return fmt.Sprintf("s3: %s (%d): %s", e.Code, e.StatusCode, e.Message)
	case e.Code != "":
		return fmt.Sprintf("s3: %s (%d)", e.Code, e.StatusCode)
	case e.Message != "":
		return fmt.Sprintf("s3: status %d: %s", e.StatusCode, e.Message)
	default:
		return fmt.Sprintf("s3: status %d (%s)", e.StatusCode, http.StatusText(e.StatusCode))
	}
}

// Is allows [errors.Is] to match S3 wire errors against package sentinel errors.
func (e *Error) Is(target error) bool {
	switch target {
	case ErrNotFound:
		return e.Code == "NoSuchKey" || e.Code == "NotFound" ||
			(e.Code == "" && e.StatusCode == http.StatusNotFound)
	case ErrBucketNotFound:
		return e.Code == "NoSuchBucket"
	case ErrUploadNotFound:
		return e.Code == "NoSuchUpload"
	case ErrBucketExists:
		return e.Code == "BucketAlreadyExists" || e.Code == "BucketAlreadyOwnedByYou"
	case ErrBucketNotEmpty:
		return e.Code == "BucketNotEmpty"
	case ErrPreconditionFailed:
		return e.Code == "PreconditionFailed" ||
			e.StatusCode == http.StatusPreconditionFailed ||
			e.StatusCode == http.StatusConflict
	case ErrAccessDenied:
		return e.Code == "AccessDenied" ||
			e.Code == "SignatureDoesNotMatch" ||
			e.Code == "InvalidAccessKeyId" ||
			e.StatusCode == http.StatusUnauthorized ||
			e.StatusCode == http.StatusForbidden
	case ErrInvalidRange:
		return e.Code == "InvalidRange" ||
			e.StatusCode == http.StatusRequestedRangeNotSatisfiable
	case ErrPartTooSmall:
		return e.Code == "EntityTooSmall"
	case ErrUnsupported:
		return e.Code == "NotImplemented" || e.StatusCode == http.StatusNotImplemented
	default:
		return false
	}
}

type xmlErrorResponse struct {
	Code      string `xml:"Code"`
	Message   string `xml:"Message"`
	RequestID string `xml:"RequestId"`
	Resource  string `xml:"Resource"`
}

// parseErrorResponse reads an S3 error response body (when present) and closes it.
func parseErrorResponse(resp *http.Response, method string) error {
	defer resp.Body.Close()

	s3Err := &Error{
		StatusCode: resp.StatusCode,
		RequestID:  resp.Header.Get("X-Amz-Request-Id"),
	}
	if method == http.MethodHead {
		return s3Err
	}

	const maxErrorBody = 64 << 10
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	if err != nil || len(body) == 0 {
		return s3Err
	}

	var xerr xmlErrorResponse
	if xml.Unmarshal(body, &xerr) == nil && (xerr.Code != "" || xerr.Message != "") {
		s3Err.Code = xerr.Code
		s3Err.Message = xerr.Message
		if xerr.RequestID != "" {
			s3Err.RequestID = xerr.RequestID
		}
		s3Err.Resource = xerr.Resource
	}
	return s3Err
}
