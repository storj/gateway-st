// Copyright (C) 2025 Storj Labs, Inc.
// See LICENSE for copying information.
// This file incorporates code from MinIO Cloud Storage and includes changes made by Storj Labs, Inc.

/*
 * MinIO Cloud Storage, (C) 2015, 2016, 2017, 2018 MinIO, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package api

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/amwolff/awsig"
	"github.com/gorilla/mux"
	miniogo "github.com/minio/minio-go/v7"

	"storj.io/gateway/api/apierr"
	"storj.io/gateway/api/objectlayer"
	"storj.io/minio/cmd"
	"storj.io/minio/cmd/crypto"
	xhttp "storj.io/minio/cmd/http"
	"storj.io/minio/cmd/logger"
	objectlock "storj.io/minio/pkg/bucket/object/lock"
	"storj.io/minio/pkg/bucket/versioning"
	"storj.io/minio/pkg/event"
	"storj.io/minio/pkg/tags"
)

const (
	defaultOwnerID      = "7b25a206cc747e61355f1af9395c2e1dc93664b7b64838ca859b245e20dead3c"
	defaultStorageClass = "STANDARD"
	iso8601Milli        = "2006-01-02T15:04:05.000Z"
)

type mimeType string

const (
	mimeNone mimeType = ""
	mimeXML  mimeType = "application/xml"
)

// trackedBody is a request body that records whether the handler read all of it.
type trackedBody struct {
	io.ReadCloser
	contentLength int64
	n             int64
	eof           bool
}

func (b *trackedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.n += int64(n)
	if errors.Is(err, io.EOF) {
		b.eof = true
	}
	return n, err
}

// unread returns whether the request has a body that wasn't read entirely. Without a known content
// length, only reaching the end counts.
func (b *trackedBody) unread() bool {
	return !b.eof && (b.contentLength < 0 || b.n < b.contentLength)
}

// closeUnreadWriter closes the connection after a request whose body the handler didn't read
// entirely. Like S3, it does so instead of reading and discarding the rest of the body, which also
// keeps its remaining bytes from being read as the start of the next request.
type closeUnreadWriter struct {
	http.ResponseWriter
	body        *trackedBody
	wroteHeader bool
}

func (w *closeUnreadWriter) WriteHeader(statusCode int) {
	if !w.wroteHeader {
		w.wroteHeader = true
		if w.body.unread() {
			w.Header().Set(xhttp.Connection, "close")
		}
	}
	w.ResponseWriter.WriteHeader(statusCode)
}

func (w *closeUnreadWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}

// Flush implements http.Flusher, which the keep-alive of CompleteMultipartUpload needs.
func (w *closeUnreadWriter) Flush() {
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (w *closeUnreadWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (api *API) writeResponse(w http.ResponseWriter, r *http.Request, statusCode int, response []byte, mType mimeType) {
	setCommonHeaders(w)
	if mType != mimeNone {
		w.Header().Set(xhttp.ContentType, string(mType))
	}
	w.Header().Set(xhttp.ContentLength, strconv.Itoa(len(response)))
	w.WriteHeader(statusCode)
	if response != nil {
		_, err := w.Write(response)
		if err != nil {
			api.log.Error(r, "error writing response", err)
		}
		_ = http.NewResponseController(w).Flush()
	}
}

func setCommonHeaders(w http.ResponseWriter) {
	w.Header().Set(xhttp.AcceptRanges, "bytes")
	crypto.RemoveSensitiveHeaders(w.Header())
}

func encodeResponse(response any) ([]byte, error) {
	bytesBuffer := bytes.NewBufferString(xml.Header)
	if err := xml.NewEncoder(bytesBuffer).Encode(response); err != nil {
		return nil, err
	}
	return bytesBuffer.Bytes(), nil
}

func (api *API) writeRedirectSeeOther(w http.ResponseWriter, r *http.Request, location string) {
	w.Header().Set(xhttp.Location, location)
	api.writeResponse(w, r, http.StatusSeeOther, nil, mimeNone)
}

func (api *API) writeSuccessResponseHeadersOnly(w http.ResponseWriter, r *http.Request) {
	api.writeResponse(w, r, http.StatusOK, nil, mimeNone)
}

func (api *API) writeSuccessResponseXML(w http.ResponseWriter, r *http.Request, response []byte) {
	api.writeResponse(w, r, http.StatusOK, response, mimeXML)
}

func (api *API) writeSuccessNoContent(w http.ResponseWriter, r *http.Request) {
	api.writeResponse(w, r, http.StatusNoContent, nil, mimeNone)
}

// WriteErrorResponse writes the S3 error response for err, as the handlers do. err may be an
// apierr.Response to send any code and status, such as a SlowDown with 429 Too Many Requests.
func (api *API) WriteErrorResponse(w http.ResponseWriter, r *http.Request, err error) {
	api.writeErrorResponse(w, r, err)
}

func (api *API) writeErrorResponse(w http.ResponseWriter, r *http.Request, err error) {
	api.writeErrorResponseWithFallback(w, r, err, nil)
}

func (api *API) writeErrorResponseWithFallback(w http.ResponseWriter, r *http.Request, err error, fallbackErr error) {
	resp := api.errorResponse(r, err, fallbackErr)
	api.setRetryAfter(w, resp)

	// A body that failed verification may not be framed as its headers say: a body longer than its
	// Content-Length leaves bytes that would be read as the start of the next request on the
	// connection, so the connection is closed instead of reused. S3 also closes it after an
	// invalid Content-MD5 and storage class.
	if slices.Contains([]string{"BadDigest", "XAmzContentSHA256Mismatch", "InvalidDigest", "InvalidStorageClass"}, resp.Code) {
		w.Header().Set(xhttp.Connection, "close")
	}

	// Responses to HEAD requests must not have a body.
	if r.Method == http.MethodHead {
		api.writeResponse(w, r, resp.HTTPStatusCode, nil, mimeNone)
		return
	}

	encodedResp, xmlErr := encodeResponse(newErrorResponse(w, r, resp))
	if xmlErr != nil {
		api.log.Error(r, "error encoding XML error response", xmlErr)
		api.writeResponse(w, r, http.StatusInternalServerError, nil, mimeNone)
		return
	}

	api.writeResponse(w, r, resp.HTTPStatusCode, encodedResp, mimeXML)
}

// errorResponse returns the response to r for err, or for fallbackErr if err has none, and records
// its code in r's ReqInfo.
func (api *API) errorResponse(r *http.Request, err, fallbackErr error) (resp apierr.Response) {
	defer func() { logger.GetReqInfo(r.Context()).SetTags(ErrorCodeTag, resp.Code) }()

	// Like minio's handlers, whatever failed when the client went away is reported as that.
	if errors.Is(r.Context().Err(), context.Canceled) {
		return minioAPIErrorResponse(cmd.ErrClientDisconnected)
	}

	resp, matched := errToResponse(err)
	if !matched && fallbackErr != nil {
		resp, matched = errToResponse(fallbackErr)
	}
	if !matched {
		api.log.Error(r, "unexpected error", err)
		// It's safe to ignore the second return value (whether a corresponding response exists)
		// because apierr.Code constants and their responses are generated together. A defined
		// apierr.Code constant is guaranteed to have a defined response.
		resp, _ = apierr.CodeInternal.ToResponse()
	}
	return resp
}

// setRetryAfter tells the client when to retry the request if resp is a SlowDown error.
func (api *API) setRetryAfter(w http.ResponseWriter, resp apierr.Response) {
	if resp.Code != "SlowDown" || api.config.SlowDownRetryAfter <= 0 {
		return
	}
	seconds := int64(math.Ceil(api.config.SlowDownRetryAfter.Seconds()))
	w.Header().Set(xhttp.RetryAfter, strconv.FormatInt(seconds, 10))
}

// minioAPIErrorResponse returns the response of a minio API error code.
func minioAPIErrorResponse(code cmd.APIErrorCode) apierr.Response {
	apiErr := cmd.GetAPIError(code)
	return apierr.Response{Code: apiErr.Code, Description: apiErr.Description, HTTPStatusCode: apiErr.HTTPStatusCode}
}

// errorXML is the XML body of an S3 error response.
type errorXML struct {
	XMLName    xml.Name `xml:"Error"`
	Code       string
	Message    string
	BucketName string `xml:",omitempty"`
	Key        string `xml:",omitempty"`
	Resource   string
	RequestID  string `xml:"RequestId"`

	ArgumentName  string `xml:",omitempty"`
	ArgumentValue string `xml:",omitempty"`

	Condition        string `xml:",omitempty"`
	ActualObjectSize string `xml:",omitempty"`
	RangeRequested   string `xml:",omitempty"`
	Size             string `xml:",omitempty"`
	MaxSizeAllowed   string `xml:",omitempty"`
}

func newErrorResponse(w http.ResponseWriter, r *http.Request, resp apierr.Response) errorXML {
	vars := mux.Vars(r)
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		objectKey = ""
	}
	return errorXML{
		Code:       resp.Code,
		Message:    resp.Description,
		BucketName: vars["bucket"],
		Key:        objectKey,
		Resource:   getResource(r),
		RequestID:  w.Header().Get(xhttp.AmzRequestID),

		ArgumentName:  resp.ArgumentName,
		ArgumentValue: resp.ArgumentValue,

		Condition:        resp.Condition,
		ActualObjectSize: resp.ActualObjectSize,
		RangeRequested:   resp.RangeRequested,
		Size:             resp.Size,
		MaxSizeAllowed:   resp.MaxSizeAllowed,
	}
}

func (api *API) writeErrorResponseHeadersOnly(r *http.Request, w http.ResponseWriter, err error) {
	resp := api.errorResponse(r, err, nil)
	api.setRetryAfter(w, resp)
	api.writeResponse(w, r, resp.HTTPStatusCode, nil, mimeNone)
}

// withCondition names condition as the failed precondition of a PreconditionFailed error.
func withCondition(err error, condition string) error {
	if resp, ok := errToResponse(err); ok && resp.Code == "PreconditionFailed" {
		resp.Condition = condition
		return resp
	}
	return err
}

// withIfNoneMatchCondition names If-None-Match as the condition of a PreconditionFailed error if
// the request has that header. The object layer may fail a precondition for another reason.
func withIfNoneMatchCondition(err error, r *http.Request) error {
	if len(r.Header.Values(xhttp.IfNoneMatch)) == 0 {
		return err
	}
	return withCondition(err, xhttp.IfNoneMatch)
}

// checksumErrorResponse returns the response to the object layer's checksum errors, which have
// S3's messages.
func checksumErrorResponse(err error) (apierr.Response, bool) {
	var (
		partAlgorithm objectlayer.PartChecksumAlgorithmMismatch
		missingPart   objectlayer.MissingPartChecksum
		typeMismatch  objectlayer.ChecksumTypeMismatch
		partMismatch  objectlayer.PartChecksumMismatch
		mismatch      objectlayer.ChecksumMismatch
	)
	var code, description string
	switch {
	case errors.As(err, &partAlgorithm):
		code, description = "InvalidRequest", partAlgorithm.Error()
	case errors.As(err, &missingPart):
		code, description = "InvalidRequest", missingPart.Error()
	case errors.As(err, &typeMismatch):
		code, description = "InvalidRequest", typeMismatch.Error()
	case errors.As(err, &partMismatch):
		code, description = "BadDigest", partMismatch.Error()
	case errors.As(err, &mismatch):
		code, description = "BadDigest", mismatch.Error()
	default:
		return apierr.Response{}, false
	}
	return apierr.Response{Code: code, Description: description, HTTPStatusCode: http.StatusBadRequest}, true
}

func errToResponse(err error) (resp apierr.Response, matched bool) {
	if errors.As(err, &resp) {
		return resp, true
	}

	if provider := apierr.ResponseProvider(nil); errors.As(err, &provider) {
		return provider.ToResponse(), true
	}

	if resp, ok := checksumErrorResponse(err); ok {
		return resp, true
	}

	if miniogoResp := (miniogo.ErrorResponse{}); errors.As(err, &miniogoResp) {
		return apierr.Response{
			Code:           miniogoResp.Code,
			Description:    miniogoResp.Message,
			HTTPStatusCode: miniogoResp.StatusCode,
		}, true
	}

	if provider := cmd.APIErrorProvider(nil); errors.As(err, &provider) {
		apiErr := provider.ToAPIError()
		return apierr.Response{
			Code:           apiErr.Code,
			Description:    apiErr.Description,
			HTTPStatusCode: apiErr.HTTPStatusCode,
		}, true
	}

	if code := apierr.Code(0); errors.As(err, &code) {
		var ok bool
		resp, ok = code.ToResponse()
		if ok {
			return resp, true
		}
		return apierr.Response{}, false
	}

	if code, ok := awsigErrToCode(err); ok {
		if code == apierr.CodeBadDigest {
			if mismatch, ok := getChecksumMismatchFromError(err); ok {
				switch {
				case mismatch.Algorithm == awsig.AlgorithmMD5:
					code = apierr.CodeContentMD5Mismatch
				case mismatch.Algorithm == awsig.AlgorithmSHA256 && mismatch.IsContentSHA256:
					code = apierr.CodeContentSHA256Mismatch
				default:
					return apierr.Response{
						Code:           "BadDigest",
						Description:    "The " + strings.ToUpper(mismatch.Algorithm.String()) + " you specified did not match the calculated checksum.",
						HTTPStatusCode: http.StatusBadRequest,
					}, true
				}
			}
		}

		resp, ok = code.ToResponse()
		if ok {
			return resp, true
		}
		return apierr.Response{}, false
	}

	if tagsErr := tags.Error(nil); errors.As(err, &tagsErr) {
		return apierr.Response{
			Code:           tagsErr.Code(),
			Description:    tagsErr.Error(),
			HTTPStatusCode: http.StatusBadRequest,
		}, true
	}

	if versioningErr := (versioning.Error{}); errors.As(err, &versioningErr) {
		return apierr.Response{
			Code:           "IllegalVersioningConfigurationException",
			Description:    "Versioning configuration specified in the request is invalid. (" + versioningErr.Error() + ")",
			HTTPStatusCode: http.StatusBadRequest,
		}, true
	}

	// miniogw.ConvertError makes every io.ErrUnexpectedEOF IncompleteBody, but only a truncated
	// request body is the client's fault.
	if e := (objectlayer.IncompleteBody{}); errors.As(err, &e) && e.Err != nil && !errors.As(e.Err, new(incompleteBodyError)) {
		return apierr.Response{}, false
	}

	// MinIO's MalformedXML message differs from S3's.
	if errors.Is(err, objectlock.ErrMalformedXML) || errors.Is(err, objectlock.ErrMalformedBucketObjectConfig) {
		return apierr.CodeMalformedXML.ToResponse()
	}

	// MinIO's messages for these object lock errors differ from S3's.
	switch {
	case errors.Is(err, objectlock.ErrInvalidRetentionPeriod):
		return apierr.CodeDefaultRetentionPeriodNotPositive.ToResponse()
	case errors.Is(err, objectlock.ErrRetentionPeriodTooLarge):
		return apierr.CodeDefaultRetentionPeriodTooLarge.ToResponse()
	case errors.Is(err, objectlock.ErrPastObjectLockRetainDate):
		return apierr.CodeRetainUntilDateInPast.ToResponse()
	}

	// MinIO's NoSuchUpload message differs from S3's.
	if errors.As(err, new(objectlayer.InvalidUploadID)) {
		return apierr.CodeNoSuchUpload.ToResponse()
	}

	if code, ok := minioErrToAPIErrorCode(err); ok {
		resp := minioAPIErrorResponse(code)
		// Keep the object layer's explanation where the generic message would lose it.
		if e := (objectlayer.NotImplemented{}); errors.As(err, &e) && e.Message != "" {
			resp.Description = e.Message
		} else if e := (objectlayer.InvalidArgument{}); errors.As(err, &e) && e.Err != nil {
			resp.Description = e.Err.Error()
		} else if e := (objectlayer.ObjectNameTooLong{}); errors.As(err, &e) {
			resp.Size = strconv.Itoa(len(e.Object))
			resp.MaxSizeAllowed = strconv.Itoa(objectlayer.MaxObjectKeyLength)
		}
		return resp, true
	}

	if errors.As(err, new(incompleteBodyError)) {
		return minioAPIErrorResponse(cmd.ErrIncompleteBody), true
	}

	// miniogw returns these unchanged when a satellite or storage node request is canceled or
	// times out, which minio's handlers report as a timeout.
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return minioAPIErrorResponse(cmd.ErrOperationTimedOut), true
	}

	// io.EOF isn't mapped here, because the object layer can return it too. Handlers that decode an
	// empty XML body get MalformedXML from writeErrorResponseWithFallback.
	if errors.As(err, new(*xml.SyntaxError)) || errors.As(err, new(xml.UnmarshalError)) {
		return apierr.CodeMalformedXML.ToResponse()
	}

	return apierr.Response{}, false
}

// minioErrToAPIErrorCode maps the object layer, object lock and event notification
// configuration errors to MinIO API error codes.
func minioErrToAPIErrorCode(err error) (cmd.APIErrorCode, bool) {
	switch {
	case errors.As(err, new(objectlayer.BucketNameInvalid)):
		return cmd.ErrInvalidBucketName, true
	case errors.As(err, new(objectlayer.BucketNotFound)):
		return cmd.ErrNoSuchBucket, true
	case errors.As(err, new(objectlayer.BucketNotEmpty)):
		return cmd.ErrBucketNotEmpty, true
	case errors.As(err, new(objectlayer.BucketAlreadyExists)):
		return cmd.ErrBucketAlreadyExists, true
	case errors.As(err, new(objectlayer.BucketTaggingNotFound)):
		return cmd.ErrBucketTaggingNotFound, true
	case errors.As(err, new(objectlayer.BucketObjectLockConfigNotFound)):
		return cmd.ErrObjectLockConfigurationNotFound, true
	case errors.As(err, new(objectlayer.ObjectNotFound)):
		return cmd.ErrNoSuchKey, true
	case errors.As(err, new(objectlayer.VersionNotFound)):
		return cmd.ErrNoSuchVersion, true
	case errors.As(err, new(objectlayer.ObjectNameInvalid)):
		// MinIO uses XMinioInvalidObjectName, which isn't an S3 code.
		return cmd.ErrInvalidArgument, true
	case errors.As(err, new(objectlayer.ObjectNameTooLong)):
		return cmd.ErrKeyTooLongError, true
	case errors.As(err, new(objectlayer.ObjectTooLarge)):
		return cmd.ErrEntityTooLarge, true
	case errors.As(err, new(objectlayer.ObjectTooSmall)), errors.As(err, new(objectlayer.PartTooSmall)):
		return cmd.ErrEntityTooSmall, true
	case errors.As(err, new(objectlayer.PrefixAccessDenied)):
		return cmd.ErrAccessDenied, true
	case errors.As(err, new(objectlayer.MethodNotAllowed)):
		return cmd.ErrMethodNotAllowed, true
	case errors.As(err, new(objectlayer.IncompleteBody)):
		return cmd.ErrIncompleteBody, true
	case errors.As(err, new(objectlayer.NotImplemented)):
		return cmd.ErrNotImplemented, true
	case errors.As(err, new(objectlayer.OperationTimedOut)):
		return cmd.ErrOperationTimedOut, true
	case errors.As(err, new(objectlayer.InvalidUploadID)):
		return cmd.ErrNoSuchUpload, true
	case errors.As(err, new(objectlayer.InvalidPart)):
		return cmd.ErrInvalidPart, true
	case errors.As(err, new(objectlayer.InvalidRange)):
		return cmd.ErrInvalidRange, true
	case errors.As(err, new(objectlayer.InvalidArgument)):
		return cmd.ErrInvalidArgument, true
	case errors.Is(err, objectlock.ErrInvalidRetentionDate):
		return cmd.ErrInvalidRetentionDate, true
	case errors.Is(err, objectlock.ErrPastObjectLockRetainDate):
		return cmd.ErrPastObjectLockRetainDate, true
	case errors.Is(err, objectlock.ErrUnknownWORMModeDirective):
		return cmd.ErrUnknownWORMModeDirective, true
	case errors.Is(err, objectlock.ErrObjectLockInvalidHeaders):
		return cmd.ErrObjectLockInvalidHeaders, true
	case errors.Is(err, objectlock.ErrInvalidRetentionPeriod):
		return cmd.ErrInvalidRetentionPeriod, true
	case errors.Is(err, objectlock.ErrRetentionPeriodTooLarge):
		return cmd.ErrRetentionPeriodTooLarge, true
	}

	switch {
	case errorAs[*event.ErrInvalidEventName](err):
		return cmd.ErrEventNotification, true
	case errorAs[*event.ErrInvalidARN](err), errorAs[*event.ErrARNNotFound](err):
		return cmd.ErrARNNotification, true
	case errorAs[*event.ErrUnknownRegion](err):
		return cmd.ErrRegionNotification, true
	case errorAs[*event.ErrInvalidFilterName](err):
		return cmd.ErrFilterNameInvalid, true
	case errorAs[*event.ErrFilterNamePrefix](err):
		return cmd.ErrFilterNamePrefix, true
	case errorAs[*event.ErrFilterNameSuffix](err):
		return cmd.ErrFilterNameSuffix, true
	case errorAs[*event.ErrInvalidFilterValue](err):
		return cmd.ErrFilterValueInvalid, true
	case errorAs[*event.ErrDuplicateEventName](err):
		return cmd.ErrOverlappingConfigs, true
	case errorAs[*event.ErrDuplicateQueueConfiguration](err), errorAs[*event.ErrDuplicateTopicConfiguration](err):
		return cmd.ErrOverlappingFilterNotification, true
	case errorAs[*event.ErrUnsupportedConfiguration](err):
		return cmd.ErrUnsupportedNotification, true
	}

	return 0, false
}

// errorAs reports whether err wraps an error of type T.
func errorAs[T error](err error) bool {
	var target T
	return errors.As(err, &target)
}

func generateListObjectsResponse(bucketName string, params listObjectsParams, listInfo objectlayer.ListObjectsInfo) listObjectsResponse {
	// S3 encodes Prefix too, although botocore doesn't decode it in ListObjects responses.
	data := listObjectsResponse{
		Name:           bucketName,
		Contents:       make([]listObject, 0, len(listInfo.Objects)),
		EncodingType:   params.encodingType,
		Prefix:         s3EncodeName(params.prefix, params.encodingType),
		Marker:         s3EncodeName(params.marker, params.encodingType),
		Delimiter:      s3EncodeName(params.delimiter, params.encodingType),
		MaxKeys:        params.maxKeys,
		IsTruncated:    listInfo.IsTruncated,
		CommonPrefixes: make([]cmd.CommonPrefix, 0, len(listInfo.Prefixes)),
	}

	// Like S3, NextMarker is only sent with a delimiter. Without one, the last key is the marker.
	if params.delimiter != "" {
		data.NextMarker = s3EncodeName(listInfo.NextMarker, params.encodingType)
	}

	for _, object := range listInfo.Objects {
		if object.Name == "" {
			continue
		}

		content := listObject{
			Key:          s3EncodeName(object.Name, params.encodingType),
			LastModified: object.ModTime.UTC().Format(iso8601Milli),
			Size:         object.Size,
			Owner: cmd.Owner{
				ID: defaultOwnerID,
			},
		}
		content.ChecksumAlgorithm, content.ChecksumType = listChecksum(object.Checksum)

		if object.ETag != "" {
			content.ETag = "\"" + object.ETag + "\""
		}

		if object.StorageClass != "" {
			content.StorageClass = object.StorageClass
		} else {
			content.StorageClass = defaultStorageClass
		}

		data.Contents = append(data.Contents, content)
	}

	for _, prefix := range listInfo.Prefixes {
		data.CommonPrefixes = append(data.CommonPrefixes, cmd.CommonPrefix{
			Prefix: s3EncodeName(prefix, params.encodingType),
		})
	}

	return data
}

func generateListObjectsV2Response(bucketName string, params listObjectsV2Params, listInfo objectlayer.ListObjectsV2Info) listObjectsV2Response {
	data := listObjectsV2Response{
		Name:                  bucketName,
		Contents:              make([]listObjectsV2Object, 0, len(listInfo.Objects)),
		EncodingType:          params.encodingType,
		StartAfter:            s3EncodeName(params.startAfter, params.encodingType),
		Delimiter:             s3EncodeName(params.delimiter, params.encodingType),
		Prefix:                s3EncodeName(params.prefix, params.encodingType),
		MaxKeys:               params.maxKeys,
		ContinuationToken:     base64.StdEncoding.EncodeToString([]byte(params.token)),
		NextContinuationToken: base64.StdEncoding.EncodeToString([]byte(listInfo.NextContinuationToken)),
		IsTruncated:           listInfo.IsTruncated,
		CommonPrefixes:        make([]cmd.CommonPrefix, 0, len(listInfo.Prefixes)),
	}

	for _, object := range listInfo.Objects {
		if object.Name == "" {
			continue
		}

		content := listObjectsV2Object{
			Key:          s3EncodeName(object.Name, params.encodingType),
			LastModified: object.ModTime.UTC().Format(iso8601Milli),
			Size:         object.Size,
		}
		content.ChecksumAlgorithm, content.ChecksumType = listChecksum(object.Checksum)

		if params.fetchOwner {
			content.Owner = &cmd.Owner{
				ID: defaultOwnerID,
			}
		}

		if object.ETag != "" {
			content.ETag = "\"" + object.ETag + "\""
		}

		if object.StorageClass != "" {
			content.StorageClass = object.StorageClass
		} else {
			content.StorageClass = defaultStorageClass
		}

		data.Contents = append(data.Contents, content)
	}

	for _, prefix := range listInfo.Prefixes {
		data.CommonPrefixes = append(data.CommonPrefixes, cmd.CommonPrefix{
			Prefix: s3EncodeName(prefix, params.encodingType),
		})
	}

	data.KeyCount = len(data.Contents) + len(data.CommonPrefixes)

	return data
}

func generateListVersionsResponse(bucketName string, params listObjectVersionsParams, listInfo objectlayer.ListObjectVersionsInfo) listVersionsResponse {
	data := listVersionsResponse{
		Name:                bucketName,
		Versions:            make([]objectVersion, 0, len(listInfo.Objects)),
		EncodingType:        params.encodingType,
		Prefix:              s3EncodeName(params.prefix, params.encodingType),
		KeyMarker:           s3EncodeName(params.marker, params.encodingType),
		Delimiter:           s3EncodeName(params.delimiter, params.encodingType),
		MaxKeys:             params.maxKeys,
		NextKeyMarker:       s3EncodeName(listInfo.NextMarker, params.encodingType),
		NextVersionIDMarker: listInfo.NextVersionIDMarker,
		VersionIDMarker:     params.versionIDMarker,
		IsTruncated:         listInfo.IsTruncated,
		CommonPrefixes:      make([]cmd.CommonPrefix, 0, len(listInfo.Prefixes)),
	}

	for _, object := range listInfo.Objects {
		if object.Name == "" {
			continue
		}

		content := cmd.ObjectVersion{
			Object: cmd.Object{
				Key:          s3EncodeName(object.Name, params.encodingType),
				LastModified: object.ModTime.UTC().Format(iso8601Milli),
				Size:         object.Size,
				Owner: cmd.Owner{
					ID: defaultOwnerID,
				},
			},
			VersionID:      object.VersionID,
			IsLatest:       object.IsLatest,
			IsDeleteMarker: object.DeleteMarker,
		}

		if object.ETag != "" {
			content.ETag = "\"" + object.ETag + "\""
		}

		if object.StorageClass != "" {
			content.StorageClass = object.StorageClass
		} else {
			content.StorageClass = defaultStorageClass
		}

		if content.VersionID == "" {
			content.VersionID = nullVersionID
		}

		version := objectVersion{ObjectVersion: content}
		version.ChecksumAlgorithm, version.ChecksumType = listChecksum(object.Checksum)
		data.Versions = append(data.Versions, version)
	}

	for _, prefix := range listInfo.Prefixes {
		data.CommonPrefixes = append(data.CommonPrefixes, cmd.CommonPrefix{
			Prefix: s3EncodeName(prefix, params.encodingType),
		})
	}

	return data
}

// listChecksum returns the ChecksumAlgorithm and ChecksumType elements of an object or upload in
// a listing, which are empty if it has no checksum or, like S3, a default one.
func listChecksum(checksum objectlayer.Checksum) (string, string) {
	if checksum.Algorithm == objectlayer.ChecksumAlgorithmNone || checksum.Default {
		return "", ""
	}
	return checksum.Algorithm.String(), checksumType(checksum)
}

func generateListMultipartUploadsResponse(bucket string, listInfo objectlayer.ListMultipartsInfo, encodingType string) listMultipartUploadsResponse {
	listMultipartUploadsResponse := listMultipartUploadsResponse{
		Bucket:             bucket,
		Delimiter:          s3EncodeName(listInfo.Delimiter, encodingType),
		IsTruncated:        listInfo.IsTruncated,
		EncodingType:       encodingType,
		Prefix:             s3EncodeName(listInfo.Prefix, encodingType),
		KeyMarker:          s3EncodeName(listInfo.KeyMarker, encodingType),
		NextKeyMarker:      s3EncodeName(listInfo.NextKeyMarker, encodingType),
		MaxUploads:         listInfo.MaxUploads,
		NextUploadIDMarker: listInfo.NextUploadIDMarker,
		UploadIDMarker:     listInfo.UploadIDMarker,
		CommonPrefixes:     make([]cmd.CommonPrefix, len(listInfo.CommonPrefixes)),
		Uploads:            make([]listUpload, len(listInfo.Uploads)),
	}

	for index, commonPrefix := range listInfo.CommonPrefixes {
		listMultipartUploadsResponse.CommonPrefixes[index] = cmd.CommonPrefix{
			Prefix: s3EncodeName(commonPrefix, encodingType),
		}
	}

	for index, upload := range listInfo.Uploads {
		listMultipartUploadsResponse.Uploads[index] = listUpload{
			UploadID: upload.UploadID,
			Key:      s3EncodeName(upload.Object, encodingType),
			Initiator: cmd.Initiator{
				ID: defaultOwnerID,
			},
			Owner: cmd.Owner{
				ID: defaultOwnerID,
			},
			StorageClass: defaultStorageClass,
			Initiated:    upload.Initiated.UTC().Format(iso8601Milli),
		}
		listMultipartUploadsResponse.Uploads[index].ChecksumAlgorithm, listMultipartUploadsResponse.Uploads[index].ChecksumType = listChecksum(upload.Checksum)
	}

	return listMultipartUploadsResponse
}

// generateListPartsResponse returns the response to ListParts. Unlike the other listings, ListParts
// has no encoding-type parameter, so the key is never encoded.
func generateListPartsResponse(partsInfo objectlayer.ListPartsInfo) listPartsResponse {
	resp := listPartsResponse{
		Bucket:   partsInfo.Bucket,
		Key:      partsInfo.Object,
		UploadID: partsInfo.UploadID,
		Initiator: cmd.Initiator{
			ID: defaultOwnerID,
		},
		Owner: cmd.Owner{
			ID: defaultOwnerID,
		},
		StorageClass:         defaultStorageClass,
		PartNumberMarker:     partsInfo.PartNumberMarker,
		NextPartNumberMarker: partsInfo.NextPartNumberMarker,
		MaxParts:             partsInfo.MaxParts,
		IsTruncated:          partsInfo.IsTruncated,
		Parts:                make([]listPart, 0, len(partsInfo.Parts)),
	}
	resp.ChecksumAlgorithm, resp.ChecksumType = listChecksum(partsInfo.Checksum)

	for _, part := range partsInfo.Parts {
		respPart := listPart{
			PartNumber:     part.PartNumber,
			LastModified:   part.LastModified.UTC().Format(iso8601Milli),
			Size:           part.Size,
			checksumValues: newChecksumValues(part.Checksum),
		}
		if part.ETag != "" {
			respPart.ETag = `"` + part.ETag + `"`
		}
		resp.Parts = append(resp.Parts, respPart)
	}

	return resp
}

func generateListBucketsResponse(bucketInfos []objectlayer.BucketInfo, prefix, continuationToken string) listBucketsResponse {
	resp := listBucketsResponse{
		Owner: cmd.Owner{
			ID: defaultOwnerID,
		},
		ContinuationToken: continuationToken,
		Prefix:            prefix,
	}
	resp.Buckets.Buckets = make([]cmd.Bucket, 0, len(bucketInfos))

	for _, bucketInfo := range bucketInfos {
		resp.Buckets.Buckets = append(resp.Buckets.Buckets, cmd.Bucket{
			Name:         bucketInfo.Name,
			CreationDate: bucketInfo.Created.UTC().Format(iso8601Milli),
		})
	}

	return resp
}

func generateListBucketsWithAttributionResponse(buckets []objectlayer.BucketWithAttributionInfo) listBucketsWithAttributionResponse {
	resp := listBucketsWithAttributionResponse{
		Owner: cmd.Owner{
			ID: defaultOwnerID,
		},
	}
	resp.Buckets.Buckets = make([]bucketWithAttribution, 0, len(buckets))

	for _, b := range buckets {
		resp.Buckets.Buckets = append(resp.Buckets.Buckets, bucketWithAttribution{
			Name:         b.Name,
			CreationDate: b.Created.UTC().Format(iso8601Milli),
			Attribution:  b.Attribution,
		})
	}

	return resp
}

func generateListLicensesResponse(licenses []objectlayer.License) listLicensesResponse {
	var resp listLicensesResponse
	for _, l := range licenses {
		resp.Licenses.Licenses = append(resp.Licenses.Licenses, license{
			Type:      l.Type,
			ExpiresAt: l.ExpiresAt.UTC().Format(time.RFC3339),
			Key:       string(l.Key),
		})
	}
	return resp
}

func generateCopyObjectPartResponse(partInfo objectlayer.PartInfo) copyObjectPartResponse {
	return copyObjectPartResponse{
		ETag:           "\"" + partInfo.ETag + "\"",
		LastModified:   partInfo.LastModified.UTC().Format(iso8601Milli),
		checksumValues: newChecksumValues(partInfo.Checksum),
	}
}

// objectMetadataHeaders are the stored metadata keys, other than user-defined metadata, that
// are returned as object response headers. Other keys, including internal ones, are not
// returned.
var objectMetadataHeaders = []string{
	xhttp.CacheControl,
	xhttp.ContentDisposition,
	xhttp.ContentLanguage,
	xhttp.ContentEncoding,
	xhttp.Expires,
	xhttp.AmzStorageClass,
}

// formatRetainUntilHeader formats the stored retain until date of an object for the
// x-amz-object-lock-retain-until-date header like S3: in milliseconds, which are left out if they are
// zero. A value that isn't a date is returned as it is.
func formatRetainUntilHeader(stored string) string {
	date, err := time.Parse(time.RFC3339Nano, stored)
	if err != nil {
		return stored
	}
	date = roundUpRetainUntil(date).UTC()
	formatted := date.Format("2006-01-02T15:04:05")
	if millis := date.Nanosecond() / int(time.Millisecond); millis != 0 {
		formatted += fmt.Sprintf(".%03d", millis)
	}
	return formatted + "Z"
}

// objectLockMetadataPrefix is the prefix of the object lock metadata keys that the object layer
// returns in lower case.
const objectLockMetadataPrefix = "x-amz-object-lock-"

// setObjectHeaders sets the response headers describing an object, or the portion of it
// selected by rangeSpec or partNumber, for GetObject and HeadObject responses. Content-Range is
// set only for partial content, and partial reports whether it was set.
func setObjectHeaders(w http.ResponseWriter, objInfo objectlayer.ObjectInfo, rangeSpec *objectlayer.HTTPRangeSpec, partNumber int) (partial bool, err error) {
	setCommonHeaders(w)

	h := w.Header()
	if validModTime(objInfo.ModTime) {
		h.Set(xhttp.LastModified, objInfo.ModTime.UTC().Format(http.TimeFormat))
	}

	if objInfo.ETag != "" {
		h[xhttp.ETag] = []string{`"` + objInfo.ETag + `"`}
	}
	// Without a Content-Type, net/http would sniff one from the data, so browsers could render an
	// object as HTML. The default is the one PutObject stores.
	contentType := objInfo.ContentType
	if contentType == "" {
		contentType = "binary/octet-stream"
	}
	h.Set(xhttp.ContentType, contentType)
	if objInfo.ContentEncoding != "" {
		h.Set(xhttp.ContentEncoding, objInfo.ContentEncoding)
	}
	if !objInfo.Expires.IsZero() {
		h.Set(xhttp.Expires, objInfo.Expires.UTC().Format(http.TimeFormat))
	}

	if userTags := objectUserTags(objInfo); userTags != "" {
		if objTags, _ := url.ParseQuery(userTags); len(objTags) > 0 {
			h[xhttp.AmzTagCount] = []string{strconv.Itoa(len(objTags))}
		}
	}

	for k, v := range objInfo.UserDefined {
		lowerK := strings.ToLower(k)
		// https://github.com/google/security-research/security/advisories/GHSA-76wf-9vgp-pj7w
		if strings.EqualFold(k, xhttp.AmzMetaUnencryptedContentLength) || strings.EqualFold(k, xhttp.AmzMetaUnencryptedContentMD5) {
			continue
		}
		// A parsed Expires takes precedence over the stored value, which may be malformed.
		if strings.EqualFold(k, xhttp.Expires) && !objInfo.Expires.IsZero() {
			continue
		}
		if slices.ContainsFunc(userMetadataKeyPrefixes, func(prefix string) bool {
			return strings.HasPrefix(lowerK, strings.ToLower(prefix))
		}) {
			// User-defined metadata keys are returned in lowercase, like S3 does.
			h[lowerK] = []string{encodeHeaderValue(v)}
			continue
		}
		// Like S3, the default storage class isn't reported.
		if strings.EqualFold(k, xhttp.AmzStorageClass) && v == defaultStorageClass {
			continue
		}
		if lowerK == strings.ToLower(objectlock.AmzObjectLockRetainUntilDate) {
			h.Set(k, formatRetainUntilHeader(v))
			continue
		}
		if strings.HasPrefix(lowerK, objectLockMetadataPrefix) || slices.ContainsFunc(objectMetadataHeaders, func(header string) bool {
			return strings.EqualFold(k, header)
		}) {
			h.Set(k, v)
		}
	}

	// Like S3, a part of an object that was uploaded in parts is sent as a range of it, and part 1
	// of another object is the entire object. It's only a partial response if the part isn't
	// empty.
	var start, length int64
	if partNumber > 0 && objInfo.PartsCount > 0 && len(objInfo.Parts) == 1 {
		part := objInfo.Parts[0]
		h.Set(xhttp.AmzMpPartsCount, strconv.Itoa(objInfo.PartsCount))
		start, length = part.Offset, part.Size
		if part.Size > 0 {
			rangeSpec = &objectlayer.HTTPRangeSpec{Start: part.Offset, End: part.Offset + part.Size - 1}
		}
	} else {
		if partNumber > 0 && objInfo.Size > 0 {
			rangeSpec = &objectlayer.HTTPRangeSpec{Start: 0, End: -1}
		}
		start, length, err = rangeOffsetLength(rangeSpec, objInfo.Size)
		if err != nil {
			return false, err
		}
	}
	h.Set(xhttp.ContentLength, strconv.FormatInt(length, 10))
	if rangeSpec != nil {
		h.Set(xhttp.ContentRange, fmt.Sprintf("bytes %d-%d/%d", start, start+length-1, objInfo.Size))
	}

	if objInfo.VersionID != "" {
		h[xhttp.AmzVersionID] = []string{objInfo.VersionID}
	}

	return rangeSpec != nil, nil
}

// responseHeaderOverrides maps the query parameters that GetObject and HeadObject requests may
// use to override response headers to the headers they override.
var responseHeaderOverrides = map[string]string{
	"response-expires":             xhttp.Expires,
	"response-content-type":        xhttp.ContentType,
	"response-cache-control":       xhttp.CacheControl,
	"response-content-encoding":    xhttp.ContentEncoding,
	"response-content-language":    xhttp.ContentLanguage,
	"response-content-disposition": xhttp.ContentDisposition,
}

// setResponseHeaderOverrides sets the response headers requested by the response-* query
// parameters of a GetObject or HeadObject request.
func setResponseHeaderOverrides(w http.ResponseWriter, query url.Values) {
	// Parameter names are case-sensitive, like in S3.
	for param, header := range responseHeaderOverrides {
		if v := query[param]; len(v) > 0 {
			// Repeated query parameters must not produce repeated headers.
			w.Header()[header] = v[:1]
		}
	}
}

// encodeHeaderValue RFC 2047 encodes v if it has control characters, which a header value can't
// carry. Unlike mime.QEncoding, it produces a single encoded word, which clients decode without
// joining several. Other bytes outside ASCII are sent as they are, like minio's handlers do.
//
// TODO: S3 encodes every value that isn't ASCII and decodes encoded words in the metadata it's
// sent. Encoding without decoding would change stored metadata for clients that never decode,
// such as rclone, which writes back what it read when it updates an object's modification time.
// Move to both together, as a change of its own.
func encodeHeaderValue(v string) string {
	for i := 0; i < len(v); i++ {
		if (v[i] < ' ' && v[i] != '\t') || v[i] == 0x7f {
			return "=?UTF-8?B?" + base64.StdEncoding.EncodeToString([]byte(v)) + "?="
		}
	}
	return v
}

// objectUserTags returns the encoded tags of an object.
func objectUserTags(objInfo objectlayer.ObjectInfo) string {
	if objInfo.UserTags != "" {
		return objInfo.UserTags
	}
	// The object layer keeps tags in the metadata instead of UserTags.
	return objInfo.UserDefined["s3:tags"]
}
