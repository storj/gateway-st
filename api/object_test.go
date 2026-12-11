// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package api_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha1"
	"encoding/base64"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"storj.io/gateway/api"
	"storj.io/gateway/api/internal/fsobjects"
	"storj.io/gateway/api/objectlayer"
)

func TestPreconditionPrecedence(t *testing.T) {
	modTime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	objInfo := objectlayer.ObjectInfo{Bucket: "bucket", Name: "src", ModTime: modTime, Size: 10, ETag: "etag"}
	objectAPI := singleObjectLayer(objInfo, "0123456789")
	objectAPI.copyObject = func(_ context.Context, _, _, dstBucket, dstObject string, _ objectlayer.ObjectInfo, _, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
		return objectlayer.ObjectInfo{Bucket: dstBucket, Name: dstObject, ETag: "newetag", ModTime: modTime}, nil
	}

	before := modTime.Add(-time.Hour).Format(http.TimeFormat)
	after := modTime.Add(time.Hour).Format(http.TimeFormat)

	for _, tt := range []struct {
		name                         string
		ifMatch, ifUnmodifiedSince   string
		ifNoneMatch, ifModifiedSince string
		expGetStatus, expCopyStatus  int
	}{
		{name: "if-match true overrides if-unmodified-since false", ifMatch: `"etag"`, ifUnmodifiedSince: before, expGetStatus: http.StatusOK, expCopyStatus: http.StatusOK},
		{name: "if-match true overrides if-modified-since false", ifMatch: `"etag"`, ifModifiedSince: after, expGetStatus: http.StatusOK, expCopyStatus: http.StatusOK},
		{name: "if-match false wins over if-modified-since false", ifMatch: `"other"`, ifModifiedSince: after, expGetStatus: http.StatusPreconditionFailed, expCopyStatus: http.StatusPreconditionFailed},
		{name: "if-none-match true overrides if-modified-since false", ifNoneMatch: `"other"`, ifModifiedSince: after, expGetStatus: http.StatusOK, expCopyStatus: http.StatusOK},
		{name: "if-none-match false with if-modified-since true", ifNoneMatch: `"etag"`, ifModifiedSince: before, expGetStatus: http.StatusNotModified, expCopyStatus: http.StatusPreconditionFailed},
		{name: "if-match wildcard", ifMatch: "*", expGetStatus: http.StatusOK, expCopyStatus: http.StatusOK},
		{name: "if-none-match wildcard", ifNoneMatch: "*", expGetStatus: http.StatusNotModified, expCopyStatus: http.StatusPreconditionFailed},
		{name: "if-match list", ifMatch: `"a", "etag"`, expGetStatus: http.StatusOK, expCopyStatus: http.StatusOK},
		// S3 compares ETags weakly for If-Match too.
		{name: "if-match weak etag", ifMatch: `W/"etag"`, expGetStatus: http.StatusOK, expCopyStatus: http.StatusOK},
		{name: "if-none-match weak etag in list", ifNoneMatch: `"a", W/"etag"`, expGetStatus: http.StatusNotModified, expCopyStatus: http.StatusPreconditionFailed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			header, copyHeader := http.Header{}, http.Header{"X-Amz-Copy-Source": {"/bucket/src"}}
			for name, value := range map[string]string{
				"If-Match":            tt.ifMatch,
				"If-Unmodified-Since": tt.ifUnmodifiedSince,
				"If-None-Match":       tt.ifNoneMatch,
				"If-Modified-Since":   tt.ifModifiedSince,
			} {
				if value != "" {
					header.Set(name, value)
					copyHeader.Set("X-Amz-Copy-Source-"+name, value)
				}
			}

			resp := serve(t, objectAPI, http.MethodHead, "/bucket/src", header, nil)
			require.Equal(t, tt.expGetStatus, resp.StatusCode, "HEAD")

			resp = serve(t, objectAPI, http.MethodPut, "/bucket/dst", copyHeader, nil)
			require.Equal(t, tt.expCopyStatus, resp.StatusCode, "CopyObject: %s", resp.Body)
		})
	}
}

func TestGetEmptyObjectSuffixRange(t *testing.T) {
	objInfo := objectlayer.ObjectInfo{
		Bucket: "bucket", Name: "key", ModTime: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), ETag: "etag",
		ContentEncoding: "gzip",
		UserDefined:     map[string]string{"X-Amz-Meta-Foo": "bar"},
	}
	objectAPI := singleObjectLayer(objInfo, "")
	// Like the real object layer, don't check the range against the object size.
	objectAPI.getObjectNInfo = func(_ context.Context, _, _ string, _ *objectlayer.HTTPRangeSpec, _ http.Header, _ objectlayer.LockType, opts objectlayer.ObjectOptions) (*objectlayer.GetObjectReader, error) {
		return objectlayer.NewGetObjectReader(strings.NewReader(""), objInfo, opts, func() {})
	}

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		resp := serve(t, objectAPI, method, "/bucket/key", http.Header{"Range": {"bytes=-5"}}, nil)
		require.Equal(t, http.StatusRequestedRangeNotSatisfiable, resp.StatusCode, method)
		// Errors are sent without the object's headers.
		for _, k := range []string{"Content-Range", "Content-Encoding", "ETag", "X-Amz-Meta-Foo"} {
			require.Empty(t, resp.Header.Get(k), method+" "+k)
		}
		if method == http.MethodGet {
			require.Contains(t, resp.Body, "<Code>InvalidRange</Code>")
		}
	}
}

func TestGetObjectFirstReadClientAbort(t *testing.T) {
	objInfo := objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", Size: 10, ETag: "etag"}
	objectAPI := &fakeObjectLayer{
		getObjectNInfo: func(_ context.Context, _, _ string, _ *objectlayer.HTTPRangeSpec, _ http.Header, _ objectlayer.LockType, opts objectlayer.ObjectOptions) (*objectlayer.GetObjectReader, error) {
			return objectlayer.NewGetObjectReader(iotest.ErrReader(context.Canceled), objInfo, opts, func() {})
		},
	}

	// The client went away, so nothing is written, which a recorder reports as 200.
	resp := serve(t, objectAPI, http.MethodGet, "/bucket/key", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Empty(t, resp.Body)
}

func TestPreconditionsWithoutModTime(t *testing.T) {
	// Dates are ignored without a modification time, but ETags aren't.
	objectAPI := singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", Size: 4, ETag: "etag"}, "data")
	objectAPI.copyObject = func(_ context.Context, _, _, dstBucket, dstObject string, _ objectlayer.ObjectInfo, _, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
		return objectlayer.ObjectInfo{Bucket: dstBucket, Name: dstObject, ETag: "newetag"}, nil
	}
	future := time.Now().Add(time.Hour).Format(http.TimeFormat)

	for _, tt := range []struct {
		header                   http.Header
		expStatus, expCopyStatus int
	}{
		{http.Header{"If-Match": {`"other"`}}, http.StatusPreconditionFailed, http.StatusPreconditionFailed},
		{http.Header{"If-None-Match": {`"etag"`}}, http.StatusNotModified, http.StatusPreconditionFailed},
		{http.Header{"If-Modified-Since": {future}}, http.StatusOK, http.StatusOK},
		{http.Header{"If-Unmodified-Since": {"Mon, 02 Jan 2006 15:04:05 GMT"}}, http.StatusOK, http.StatusOK},
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			resp := serve(t, objectAPI, method, "/bucket/key", tt.header, nil)
			require.Equal(t, tt.expStatus, resp.StatusCode, "%s %v", method, tt.header)
			require.Empty(t, resp.Header.Get("Last-Modified"), "%s %v", method, tt.header)
		}

		copyHeader := http.Header{"X-Amz-Copy-Source": {"/bucket/key"}}
		for k, v := range tt.header {
			copyHeader["X-Amz-Copy-Source-"+k] = v
		}
		resp := serve(t, objectAPI, http.MethodPut, "/bucket/dst", copyHeader, nil)
		require.Equal(t, tt.expCopyStatus, resp.StatusCode, "CopyObject %v: %s", tt.header, resp.Body)
		require.Empty(t, resp.Header.Get("Last-Modified"), "CopyObject %v", tt.header)
	}
}

// TestPreconditionsWithoutETag checks that an object without an ETag, such as one uploaded with
// uplink, matches no ETag, not even an empty one.
func TestPreconditionsWithoutETag(t *testing.T) {
	objectAPI := singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", Size: 4}, "data")
	objectAPI.copyObject = func(_ context.Context, _, _, dstBucket, dstObject string, _ objectlayer.ObjectInfo, _, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
		return objectlayer.ObjectInfo{Bucket: dstBucket, Name: dstObject}, nil
	}

	for _, tt := range []struct {
		header                   http.Header
		expStatus, expCopyStatus int
	}{
		{http.Header{"If-Match": {""}}, http.StatusPreconditionFailed, http.StatusPreconditionFailed},
		{http.Header{"If-Match": {`""`}}, http.StatusPreconditionFailed, http.StatusPreconditionFailed},
		{http.Header{"If-Match": {`"a",`}}, http.StatusPreconditionFailed, http.StatusPreconditionFailed},
		{http.Header{"If-Match": {"*"}}, http.StatusOK, http.StatusOK},
		{http.Header{"If-None-Match": {""}}, http.StatusOK, http.StatusOK},
		{http.Header{"If-None-Match": {`""`}}, http.StatusOK, http.StatusOK},
		{http.Header{"If-None-Match": {`"a",`}}, http.StatusOK, http.StatusOK},
		{http.Header{"If-None-Match": {"*"}}, http.StatusNotModified, http.StatusPreconditionFailed},
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			resp := serve(t, objectAPI, method, "/bucket/key", tt.header, nil)
			require.Equal(t, tt.expStatus, resp.StatusCode, "%s %v", method, tt.header)
		}

		copyHeader := http.Header{"X-Amz-Copy-Source": {"/bucket/key"}}
		for k, v := range tt.header {
			copyHeader["X-Amz-Copy-Source-"+k] = v
		}
		resp := serve(t, objectAPI, http.MethodPut, "/bucket/dst", copyHeader, nil)
		require.Equal(t, tt.expCopyStatus, resp.StatusCode, "CopyObject %v: %s", tt.header, resp.Body)
	}

	// An If-Range that doesn't match serves the whole object.
	resp := serve(t, objectAPI, http.MethodGet, "/bucket/key", http.Header{"Range": {"bytes=0-1"}, "If-Range": {`""`}}, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

// TestIfRangeLikeS3 checks the responses that S3 returned for If-Range values on GetObject and
// HeadObject, for a satisfiable and an unsatisfiable range.
func TestIfRangeLikeS3(t *testing.T) {
	objectAPI := singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", Size: 10, ETag: "etag"}, "0123456789")

	for _, tt := range []struct {
		name                       string
		ifRange                    []string
		expStatus, expUnsatisfying int
	}{
		{"no If-Range", nil, http.StatusPartialContent, http.StatusRequestedRangeNotSatisfiable},
		{"matching ETag", []string{`"etag"`}, http.StatusPartialContent, http.StatusRequestedRangeNotSatisfiable},
		{"empty", []string{""}, http.StatusOK, http.StatusOK},
		{"quoted empty", []string{`""`}, http.StatusOK, http.StatusOK},
		// The first of repeated lines decides how they are read, and an empty one is an
		// unparsable date.
		{"empty then matching ETag", []string{"", `"etag"`}, http.StatusOK, http.StatusOK},
		{"matching ETag then empty", []string{`"etag"`, ""}, http.StatusPartialContent, http.StatusRequestedRangeNotSatisfiable},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for _, method := range []string{http.MethodGet, http.MethodHead} {
				for rangeValue, expStatus := range map[string]int{"bytes=2-4": tt.expStatus, "bytes=10-": tt.expUnsatisfying} {
					header := http.Header{"Range": {rangeValue}}
					if tt.ifRange != nil {
						header["If-Range"] = tt.ifRange
					}
					resp := serve(t, objectAPI, method, "/bucket/key", header, nil)
					require.Equal(t, expStatus, resp.StatusCode, "%s %s: %s", method, rangeValue, resp.Body)
				}
			}
		})
	}
}

// TestPreconditionsLikeS3 checks the responses that S3 returned for the same conditional headers on
// GetObject, HeadObject and the source of CopyObject.
func TestPreconditionsLikeS3(t *testing.T) {
	modTime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	objInfo := objectlayer.ObjectInfo{Bucket: "bucket", Name: "src", ModTime: modTime, Size: 10, ETag: "etag"}
	objectAPI := singleObjectLayer(objInfo, "0123456789")
	objectAPI.copyObject = func(_ context.Context, _, _, dstBucket, dstObject string, _ objectlayer.ObjectInfo, _, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
		return objectlayer.ObjectInfo{Bucket: dstBucket, Name: dstObject, ETag: "newetag", ModTime: modTime}, nil
	}
	future := time.Now().Add(48 * time.Hour).UTC().Format(http.TimeFormat)

	for _, tt := range []struct {
		name                  string
		header                http.Header
		expGet, expCopyStatus int
	}{
		{"future If-Modified-Since is ignored", http.Header{"If-Modified-Since": {future}}, http.StatusOK, http.StatusOK},
		{"future If-Unmodified-Since", http.Header{"If-Unmodified-Since": {future}}, http.StatusOK, http.StatusOK},
		{"two If-Match lines, bad then good", http.Header{"If-Match": {`"other"`, `"etag"`}}, http.StatusOK, http.StatusOK},
		{"two If-None-Match lines, other then matching", http.Header{"If-None-Match": {`"other"`, `"etag"`}}, http.StatusNotModified, http.StatusPreconditionFailed},
		{"empty If-Match fails", http.Header{"If-Match": {""}}, http.StatusPreconditionFailed, http.StatusPreconditionFailed},
		{"empty If-None-Match is ignored", http.Header{"If-None-Match": {""}}, http.StatusOK, http.StatusOK},
		// Even an empty If-None-Match makes S3 ignore If-Modified-Since.
		{"empty If-None-Match ignores If-Modified-Since", http.Header{"If-None-Match": {""}, "If-Modified-Since": {modTime.Format(http.TimeFormat)}}, http.StatusOK, http.StatusOK},
		{"two empty If-None-Match lines ignore If-Modified-Since", http.Header{"If-None-Match": {"", ""}, "If-Modified-Since": {modTime.Format(http.TimeFormat)}}, http.StatusOK, http.StatusOK},
		{"If-Modified-Since alone", http.Header{"If-Modified-Since": {modTime.Format(http.TimeFormat)}}, http.StatusNotModified, http.StatusPreconditionFailed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for _, method := range []string{http.MethodGet, http.MethodHead} {
				resp := serve(t, objectAPI, method, "/bucket/src", tt.header, nil)
				require.Equal(t, tt.expGet, resp.StatusCode, "%s: %s", method, resp.Body)
			}

			copyHeader := http.Header{"X-Amz-Copy-Source": {"/bucket/src"}}
			for name, values := range tt.header {
				copyHeader["X-Amz-Copy-Source-"+name] = values
			}
			resp := serve(t, objectAPI, http.MethodPut, "/bucket/dst", copyHeader, nil)
			require.Equal(t, tt.expCopyStatus, resp.StatusCode, "CopyObject: %s", resp.Body)
		})
	}
}

// TestGetAndHeadObjectLikeS3 checks the responses that S3 returned for the same requests.
func TestGetAndHeadObjectLikeS3(t *testing.T) {
	modTime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	objInfo := objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", ModTime: modTime, Size: 10, ETag: "etag",
		UserDefined: map[string]string{"X-Amz-Storage-Class": "STANDARD"}}
	objectAPI := singleObjectLayer(objInfo, "0123456789")

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		for _, target := range []string{"/bucket/key?partNumber=", "/bucket/key?partNumber=abc"} {
			resp := serve(t, objectAPI, method, target, nil, nil)
			require.Equal(t, http.StatusBadRequest, resp.StatusCode, "%s %s", method, target)
		}

		// S3 reports the Range and partNumber conflict before it validates the part number.
		for _, partNumber := range []string{"", "abc", "0", "1", "2"} {
			for _, rng := range []string{"bytes=abc", "bytes=0-1", "", "bytes=999999-"} {
				resp := serve(t, objectAPI, method, "/bucket/key?partNumber="+partNumber, http.Header{"Range": {rng}}, nil)
				require.Equal(t, http.StatusBadRequest, resp.StatusCode, "%s partNumber=%q Range=%q", method, partNumber, rng)
				if method == http.MethodGet {
					require.Contains(t, resp.Body, "<Code>InvalidRequest</Code>", "partNumber=%q Range=%q", partNumber, rng)
					require.Contains(t, resp.Body, "Cannot specify both Range header and partNumber query parameter")
				}
			}
		}

		// The default storage class isn't reported.
		resp := serve(t, objectAPI, method, "/bucket/key", nil, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, method)
		require.Empty(t, resp.Header.Get("X-Amz-Storage-Class"), method)
	}

	// The object and the conditions are checked before the part number.
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		resp := serve(t, objectAPI, method, "/bucket/key?partNumber=2", http.Header{"If-Match": {`"other"`}}, nil)
		require.Equal(t, http.StatusPreconditionFailed, resp.StatusCode, method)
		resp = serve(t, objectAPI, method, "/bucket/key?partNumber=2", http.Header{"If-None-Match": {`"etag"`}}, nil)
		require.Equal(t, http.StatusNotModified, resp.StatusCode, method)
		resp = serve(t, objectAPI, method, "/bucket/key?partNumber=2", nil, nil)
		require.Equal(t, http.StatusRequestedRangeNotSatisfiable, resp.StatusCode, method)
		resp = serve(t, objectAPI, method, "/bucket/missing?partNumber=2", nil, nil)
		require.Equal(t, http.StatusNotFound, resp.StatusCode, method)
	}

	objInfo.UserDefined = map[string]string{"X-Amz-Storage-Class": "GLACIER_IR"}
	resp := serve(t, singleObjectLayer(objInfo, "0123456789"), http.MethodHead, "/bucket/key", nil, nil)
	require.Equal(t, "GLACIER_IR", resp.Header.Get("X-Amz-Storage-Class"))

	// A missing version is reported as such, even when the key doesn't exist.
	missing := &fakeObjectLayer{getObjectInfo: func(_ context.Context, bucket, object string, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
		return objectlayer.ObjectInfo{}, objectlayer.ObjectNotFound{Bucket: bucket, Object: object}
	}}
	missing.getObjectNInfo = func(ctx context.Context, bucket, object string, _ *objectlayer.HTTPRangeSpec, _ http.Header, _ objectlayer.LockType, opts objectlayer.ObjectOptions) (*objectlayer.GetObjectReader, error) {
		_, err := missing.getObjectInfo(ctx, bucket, object, opts)
		return nil, err
	}
	resp = serve(t, missing, http.MethodGet, "/bucket/key?versionId=00000000000000000000000000000001", nil, nil)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	require.Contains(t, resp.Body, "<Code>NoSuchVersion</Code>")
	resp = serve(t, missing, http.MethodGet, "/bucket/key", nil, nil)
	require.Contains(t, resp.Body, "<Code>NoSuchKey</Code>")
}

// TestCopyObjectLikeS3 checks the responses that S3 returned for the same requests.
func TestCopyObjectLikeS3(t *testing.T) {
	const (
		onlyOne  = "<Code>InvalidArgument</Code><Message>only one value should be specified</Message>"
		metadata = "<Code>InvalidArgument</Code><Message>Unknown metadata directive.</Message>"
		tagging  = "<Code>InvalidArgument</Code><Message>Unknown tagging directive.</Message>"
	)
	for _, tt := range []struct {
		name   string
		header http.Header
		want   string
	}{
		{"empty metadata directive", http.Header{"X-Amz-Metadata-Directive": {""}}, metadata},
		{"empty tagging directive", http.Header{"X-Amz-Tagging-Directive": {""}}, tagging},
		{"lower case tagging directive", http.Header{"X-Amz-Tagging-Directive": {"copy"}}, tagging},
		{"repeated metadata directive", http.Header{"X-Amz-Metadata-Directive": {"COPY", "COPY"}}, onlyOne},
		{"repeated metadata directive, then unknown", http.Header{"X-Amz-Metadata-Directive": {"COPY", "bogus"}}, onlyOne},
		{"repeated metadata directive, unknown first", http.Header{"X-Amz-Metadata-Directive": {"bogus", "COPY"}}, onlyOne},
		{"three metadata directives", http.Header{"X-Amz-Metadata-Directive": {"COPY", "COPY", "COPY"}}, onlyOne},
		{"repeated tagging directive", http.Header{"X-Amz-Tagging-Directive": {"COPY", "COPY"}}, onlyOne},
		// The metadata directive is checked first, repeated or not.
		{"repeated metadata directive, unknown tagging directive", http.Header{"X-Amz-Metadata-Directive": {"COPY", "COPY"}, "X-Amz-Tagging-Directive": {"bogus"}}, onlyOne},
		{"unknown metadata directive, repeated tagging directive", http.Header{"X-Amz-Metadata-Directive": {"bogus"}, "X-Amz-Tagging-Directive": {"COPY", "COPY"}}, metadata},
		{"both repeated", http.Header{"X-Amz-Metadata-Directive": {"COPY", "COPY"}, "X-Amz-Tagging-Directive": {"COPY", "COPY"}}, onlyOne},
		{"repeated metadata directive, bad storage class", http.Header{"X-Amz-Metadata-Directive": {"COPY", "COPY"}, "X-Amz-Storage-Class": {"BOGUS"}}, onlyOne},
	} {
		t.Run(tt.name, func(t *testing.T) {
			header := tt.header.Clone()
			header.Set("X-Amz-Copy-Source", "/bucket/src")
			resp := serve(t, &fakeObjectLayer{}, http.MethodPut, "/bucket/dst", header, nil)
			require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
			require.Contains(t, resp.Body, tt.want)
		})
	}

	const version = "00000000000000000000000000000001"
	for _, tt := range []struct {
		err    error
		status int
		code   string
	}{
		{objectlayer.ObjectNotFound{Bucket: "bucket", Object: "src"}, http.StatusNotFound, "NoSuchVersion"},
		{objectlayer.MethodNotAllowed{Bucket: "bucket", Object: "src"}, http.StatusBadRequest, "InvalidRequest"},
	} {
		objectAPI := &fakeObjectLayer{getObjectInfo: func(context.Context, string, string, objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
			return objectlayer.ObjectInfo{}, tt.err
		}}
		header := http.Header{"X-Amz-Copy-Source": {"/bucket/src?versionId=" + version}}
		for _, target := range []string{"/bucket/dst", "/bucket/dst?partNumber=1&uploadId=id"} {
			resp := serve(t, objectAPI, http.MethodPut, target, header, nil)
			require.Equal(t, tt.status, resp.StatusCode, "%s: %s", target, resp.Body)
			require.Contains(t, resp.Body, "<Code>"+tt.code+"</Code>", target)
		}
	}
}

// TestObjectLockHeadersLikeS3 checks the responses that S3 returned for the same headers.
func TestObjectLockHeadersLikeS3(t *testing.T) {
	until := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	const (
		both     = "x-amz-object-lock-retain-until-date and x-amz-object-lock-mode must both be supplied"
		mode     = "Unknown wormMode directive."
		date     = "The retain until date must be provided in ISO 8601 format"
		hold     = "Legal Hold must be either of &#39;ON&#39; or &#39;OFF&#39;"
		lockMode = "X-Amz-Object-Lock-Mode"
		lockDate = "X-Amz-Object-Lock-Retain-Until-Date"
		lockHold = "X-Amz-Object-Lock-Legal-Hold"
	)
	for _, tt := range []struct {
		header  http.Header
		message string
	}{
		{http.Header{lockMode: {"governance"}, lockDate: {until}}, mode},
		{http.Header{lockMode: {""}, lockDate: {until}}, mode},
		{http.Header{lockMode: {"GOVERNANCE"}}, both},
		{http.Header{lockDate: {until}}, both},
		{http.Header{lockMode: {"GOVERNANCE"}, lockDate: {"soon"}}, date},
		{http.Header{lockHold: {"off"}}, hold},
		{http.Header{lockHold: {""}}, hold},
		{http.Header{lockHold: {"MAYBE"}}, hold},
		// S3 refuses repeated lines first, then reports in this order: both headers required, legal
		// hold, date format, a date in the past, mode.
		{http.Header{lockMode: {"GOVERNANCE", "GOVERNANCE"}, lockDate: {until}}, "Multiple WORM retention modes are not allowed"},
		{http.Header{lockMode: {"GOVERNANCE", "COMPLIANCE"}}, "Multiple WORM retention modes are not allowed"},
		{http.Header{lockMode: {"BOGUS", "BOGUS"}, lockDate: {"soon"}, lockHold: {"MAYBE"}}, "Multiple WORM retention modes are not allowed"},
		{http.Header{lockHold: {"ON", "OFF"}}, "Multiple WORM legal hold values are not allowed"},
		{http.Header{lockHold: {"MAYBE", "ON"}}, "Multiple WORM legal hold values are not allowed"},
		{http.Header{lockMode: {"GOVERNANCE"}, lockHold: {"ON", "OFF"}}, "Multiple WORM legal hold values are not allowed"},
		{http.Header{lockMode: {"GOVERNANCE", "COMPLIANCE"}, lockDate: {until}, lockHold: {"ON", "OFF"}}, "Multiple WORM retention modes are not allowed"},
		{http.Header{lockMode: {"GOVERNANCE"}, lockDate: {until, "soon"}}, "Multiple WORM retention dates are not allowed"},
		{http.Header{lockMode: {"BOGUS"}, lockDate: {"soon"}}, date},
		{http.Header{lockMode: {"BOGUS"}, lockDate: {"2001-01-01T00:00:00Z"}}, "The retain until date must be in the future"},
		{http.Header{lockMode: {"BOGUS"}, lockDate: {until}, lockHold: {"MAYBE"}}, hold},
		{http.Header{lockMode: {"GOVERNANCE"}, lockDate: {"soon"}, lockHold: {"MAYBE"}}, hold},
		{http.Header{lockMode: {"GOVERNANCE"}, lockDate: {"2001-01-01T00:00:00Z"}, lockHold: {"MAYBE"}}, hold},
		{http.Header{lockMode: {"GOVERNANCE"}, lockHold: {"MAYBE"}}, both},
		{http.Header{lockDate: {"soon"}, lockHold: {"MAYBE"}}, both},
	} {
		copyAPI := &fakeObjectLayer{getObjectInfo: func(context.Context, string, string, objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
			return objectlayer.ObjectInfo{}, nil
		}}
		for _, target := range []string{"/bucket/key", "/bucket/key?uploads", "/bucket/dst"} {
			method, header := http.MethodPut, tt.header.Clone()
			objectAPI := &fakeObjectLayer{}
			switch target {
			case "/bucket/key?uploads":
				method = http.MethodPost
			case "/bucket/dst":
				header.Set("X-Amz-Copy-Source", "/bucket/src")
				objectAPI = copyAPI
			default:
				header.Set("Content-Length", "0")
			}
			resp := serve(t, objectAPI, method, target, header, nil)
			require.Equal(t, http.StatusBadRequest, resp.StatusCode, "%v: %s", tt.header, resp.Body)
			require.Contains(t, resp.Body, "<Code>InvalidArgument</Code><Message>"+tt.message, "%s %v", target, tt.header)
		}
	}
}

func TestCompleteMultipartUploadDuplicatePart(t *testing.T) {
	resp := serve(t, &fakeObjectLayer{}, http.MethodPost, "/bucket/key?uploadId=upload-id", nil, []byte(`<CompleteMultipartUpload>`+
		`<Part><PartNumber>1</PartNumber><ETag>a</ETag></Part>`+
		`<Part><PartNumber>1</PartNumber><ETag>b</ETag></Part>`+
		`</CompleteMultipartUpload>`))
	require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<Code>InvalidPartOrder</Code>")

	// Part numbers out of range are rejected before they're compared.
	resp = serve(t, &fakeObjectLayer{}, http.MethodPost, "/bucket/key?uploadId=upload-id", nil, []byte(`<CompleteMultipartUpload>`+
		`<Part><PartNumber>10000</PartNumber><ETag>a</ETag></Part>`+
		`<Part><PartNumber>-1</PartNumber><ETag>b</ETag></Part>`+
		`</CompleteMultipartUpload>`))
	require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<Code>InvalidArgument</Code><Message>PartNumber must be &gt;= 1</Message>")
}

// TestCompleteMultipartUploadLikeS3 checks the responses that S3 returned for the same requests.
func TestCompleteMultipartUploadLikeS3(t *testing.T) {
	var got []objectlayer.CompletePart
	objectAPI := &fakeObjectLayer{completeMultipartUpload: func(_ context.Context, _, _, _ string, parts []objectlayer.CompletePart, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
		got = parts
		return objectlayer.ObjectInfo{ETag: "etag"}, nil
	}}
	complete := func(query, body string) response {
		return serve(t, objectAPI, http.MethodPost, "/bucket/key?"+query, nil, []byte(body))
	}
	part := func(inner string) string {
		return "<CompleteMultipartUpload><Part>" + inner + "</Part></CompleteMultipartUpload>"
	}

	for _, tt := range []struct{ name, query, body, code string }{
		{"empty body", "uploadId=id", "", "InvalidRequest"},
		{"empty upload ID", "uploadId=", part("<PartNumber>1</PartNumber><ETag>a</ETag>"), "NoSuchUpload"},
		{"no PartNumber", "uploadId=id", part("<ETag>a</ETag>"), "MalformedXML"},
		{"two PartNumbers", "uploadId=id", part("<PartNumber>1</PartNumber><PartNumber>1</PartNumber><ETag>a</ETag>"), "MalformedXML"},
		{"two ETags", "uploadId=id", part("<PartNumber>1</PartNumber><ETag>a</ETag><ETag>a</ETag>"), "MalformedXML"},
		{"PartNumber not an integer", "uploadId=id", part("<PartNumber>abc</PartNumber><ETag>a</ETag>"), "MalformedXML"},
		{"PartNumber 2^31", "uploadId=id", part("<PartNumber>2147483648</PartNumber><ETag>a</ETag>"), "MalformedXML"},
		{"PartNumber 2^31-1", "uploadId=id", part("<PartNumber>2147483647</PartNumber><ETag>a</ETag>"), "InvalidPart"},
		{"empty ETag", "uploadId=id", part("<PartNumber>1</PartNumber><ETag></ETag>"), "InvalidPart"},
		{"unknown element in Part", "uploadId=id", part("<PartNumber>1</PartNumber><ETag>a</ETag><Foo/>"), "MalformedXML"},
		{"unknown checksum", "uploadId=id", part("<PartNumber>1</PartNumber><ETag>a</ETag><ChecksumBogus>x</ChecksumBogus>"), "MalformedXML"},
		{"two checksums of one algorithm", "uploadId=id", part("<PartNumber>1</PartNumber><ETag>a</ETag><ChecksumCRC32>AAAAAA==</ChecksumCRC32><ChecksumCRC32>AAAAAA==</ChecksumCRC32>"), "MalformedXML"},
		{"unknown element in root", "uploadId=id", "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part><Foo/></CompleteMultipartUpload>", "MalformedXML"},
		{"text in root", "uploadId=id", "<CompleteMultipartUpload>hi<Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>", "MalformedXML"},
		{"text after the parts", "uploadId=id", "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part>hi</CompleteMultipartUpload>", "MalformedXML"},
		{"entity in root", "uploadId=id", "<CompleteMultipartUpload>&amp;<Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>", "MalformedXML"},
		{"non-breaking space in root", "uploadId=id", "<CompleteMultipartUpload>\u00a0<Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>", "MalformedXML"},
		{"text in Part", "uploadId=id", part("x<PartNumber>1</PartNumber><ETag>a</ETag>"), "MalformedXML"},
		{"PartNumber sign only", "uploadId=id", part("<PartNumber>+</PartNumber><ETag>a</ETag>"), "MalformedXML"},
		// S3 reads an empty part number as 0, and checks every number for being too small first.
		{"empty PartNumber", "uploadId=id", part("<PartNumber></PartNumber><ETag>a</ETag>"), "InvalidArgument"},
		{"blank PartNumber", "uploadId=id", part("<PartNumber> </PartNumber><ETag>a</ETag>"), "InvalidArgument"},
		{"PartNumber +0", "uploadId=id", part("<PartNumber>+0</PartNumber><ETag>a</ETag>"), "InvalidArgument"},
		{"PartNumber too large then too small", "uploadId=id", part("<PartNumber>10001</PartNumber><ETag>a</ETag></Part><Part><PartNumber>-1</PartNumber><ETag>a</ETag>"), "InvalidArgument"},
		{"PartNumber too large", "uploadId=id", part("<PartNumber>10001</PartNumber><ETag>a</ETag>"), "InvalidPart"},
		// S3 validates the checksums before the parts, even with a wrong ETag.
		{"checksum that isn't base64", "uploadId=id", part("<PartNumber>1</PartNumber><ETag>a</ETag><ChecksumCRC32>!!!</ChecksumCRC32>"), "InvalidArgument"},
		{"checksum without padding", "uploadId=id", part("<PartNumber>1</PartNumber><ETag>a</ETag><ChecksumCRC32>AQEBAQ</ChecksumCRC32>"), "InvalidArgument"},
		{"checksum with non-zero padding bits", "uploadId=id", part("<PartNumber>1</PartNumber><ETag>a</ETag><ChecksumCRC32>DUoRhR==</ChecksumCRC32>"), "InvalidArgument"},
		{"checksum with a newline", "uploadId=id", part("<PartNumber>1</PartNumber><ETag>a</ETag><ChecksumCRC32>AQEBAQ==\n</ChecksumCRC32>"), "InvalidArgument"},
		{"checksum with spaces", "uploadId=id", part("<PartNumber>1</PartNumber><ETag>a</ETag><ChecksumCRC32> AQEBAQ== </ChecksumCRC32>"), "InvalidArgument"},
		{"checksum of the wrong size", "uploadId=id", part("<PartNumber>1</PartNumber><ETag>a</ETag><ChecksumSHA256>AAAA</ChecksumSHA256>"), "InvalidArgument"},
		{"CRC32 of 5 bytes", "uploadId=id", part("<PartNumber>1</PartNumber><ETag>a</ETag><ChecksumCRC32>AQEBAQE=</ChecksumCRC32>"), "InvalidArgument"},
		{"two checksums", "uploadId=id", part("<PartNumber>1</PartNumber><ETag>a</ETag><ChecksumCRC32>AQEBAQ==</ChecksumCRC32><ChecksumSHA1>AQEBAQEBAQEBAQEBAQEBAQEBAQE=</ChecksumSHA1>"), "InvalidArgument"},
		{"checksum before a too small part number", "uploadId=id", part("<PartNumber>0</PartNumber><ETag>a</ETag><ChecksumCRC32>AAAA</ChecksumCRC32>"), "InvalidArgument"},
	} {
		got = nil
		resp := complete(tt.query, tt.body)
		require.Contains(t, resp.Body, "<Code>"+tt.code+"</Code>", tt.name)
		require.Nil(t, got, tt.name)
	}

	resp := complete("uploadId=id", part("<PartNumber>1</PartNumber><ETag>a</ETag><ChecksumCRC32>!!!</ChecksumCRC32>"))
	require.Contains(t, resp.Body, "<Message>Invalid Base64 or multiple checksums present in request</Message>")
	require.Contains(t, resp.Body, "<ArgumentName>Checksum</ArgumentName><ArgumentValue>CRC32:!!!;</ArgumentValue>")
	resp = complete("uploadId=id", part("<PartNumber>1</PartNumber><ETag>a</ETag><ChecksumCRC32>AQEBAQ==</ChecksumCRC32><ChecksumSHA1>AAAA</ChecksumSHA1>"))
	require.Contains(t, resp.Body, "<ArgumentValue>CRC32:AQEBAQ==;SHA1:AAAA;</ArgumentValue>")
	resp = complete("uploadId=id", part("<PartNumber></PartNumber><ETag>a</ETag>"))
	require.Contains(t, resp.Body, "<Message>PartNumber must be &gt;= 1</Message>")
	require.Contains(t, resp.Body, "<ArgumentValue>0</ArgumentValue>")

	resp = complete("uploadId=id", part("<PartNumber>2</PartNumber><ETag>a</ETag></Part><Part><PartNumber>1</PartNumber><ETag>a</ETag>"))
	require.Contains(t, resp.Body, "<Code>InvalidPartOrder</Code><Message>The list of parts was not in ascending order. Parts must be ordered by part number.</Message>")
	resp = complete("uploadId=id", part("<PartNumber>1</PartNumber><ETag>a</ETag></Part><Part><PartNumber>1</PartNumber><ETag>a</ETag>"))
	require.Contains(t, resp.Body, "<Code>InvalidPartOrder</Code><Message>The list of parts was not in ascending order. Parts must be ordered by part number.</Message>")
	resp = complete("uploadId=", part("<PartNumber>1</PartNumber><ETag>a</ETag>"))
	require.Contains(t, resp.Body, "<Code>NoSuchUpload</Code><Message>The specified upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed.</Message>")

	// Whitespace between the elements, an empty checksum and a checksum of each size are accepted.
	got = nil
	resp = complete("uploadId=id", "<CompleteMultipartUpload>\n <Part> <PartNumber>1</PartNumber> <ETag>a</ETag> <ChecksumCRC32/> </Part>\n</CompleteMultipartUpload>")
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, []objectlayer.CompletePart{{PartNumber: 1, ETag: "a"}}, got)

	// Any root element, part number whitespace and leading zeros, and the checksum elements are
	// accepted. The checksums are the object layer's to check.
	resp = complete("uploadId=id", "<Complete><Part><PartNumber> 01 </PartNumber><ETag>a</ETag>"+
		"<ChecksumCRC32>AAAAAA==</ChecksumCRC32></Part></Complete>")
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, []objectlayer.CompletePart{{PartNumber: 1, ETag: "a", Checksum: objectlayer.Checksum{Algorithm: objectlayer.ChecksumAlgorithmCRC32, Value: "AAAAAA=="}}}, got)
}

// TestUploadPartHeadersLikeS3 checks the responses that S3 returned for the same requests.
func TestUploadPartHeadersLikeS3(t *testing.T) {
	const (
		notValid = "<Code>InvalidArgument</Code><Message>The specified header is not valid in this context</Message>"
		metadata = "<Code>InvalidArgument</Code><Message>Metadata cannot be specified in this context.</Message>"
	)
	for _, copySource := range []string{"", "/bucket/src"} {
		for _, tt := range []struct {
			header http.Header
			want   string
		}{
			{http.Header{"X-Amz-Storage-Class": {""}}, notValid},
			{http.Header{"X-Amz-Tagging": {"a=1"}}, notValid},
			{http.Header{"X-Amz-Acl": {"private"}}, notValid},
			{http.Header{"X-Amz-Meta-": {"x"}}, metadata},
			{http.Header{"X-Amz-Meta-Foo": {"x"}, "X-Amz-Storage-Class": {"STANDARD"}}, notValid},
			{http.Header{"X-Amz-Website-Redirect-Location": {"/x"}}, "x-amz-website-redirect-location header is not supported for this operation."},
			{http.Header{"X-Amz-Server-Side-Encryption": {"AES256"}}, "x-amz-server-side-encryption header is not supported for this operation."},
			// With several, S3 reports encryption first, then the website redirect location, then
			// the headers that aren't valid, then metadata.
			{http.Header{"X-Amz-Meta-Foo": {"x"}, "X-Amz-Website-Redirect-Location": {"/x"}}, "x-amz-website-redirect-location header is not supported for this operation."},
			{http.Header{"X-Amz-Website-Redirect-Location": {"/x"}, "X-Amz-Server-Side-Encryption": {"AES256"}}, "x-amz-server-side-encryption header is not supported for this operation."},
			{http.Header{"X-Amz-Storage-Class": {"STANDARD"}, "X-Amz-Website-Redirect-Location": {"/x"}}, "x-amz-website-redirect-location header is not supported for this operation."},
			{http.Header{"X-Amz-Acl": {"private"}, "X-Amz-Server-Side-Encryption": {"AES256"}}, "x-amz-server-side-encryption header is not supported for this operation."},
			{http.Header{"X-Amz-Meta-Foo": {"x"}, "X-Amz-Website-Redirect-Location": {"/x"}, "X-Amz-Server-Side-Encryption": {"AES256"}}, "x-amz-server-side-encryption header is not supported for this operation."},
			{http.Header{"X-Amz-Tagging": {"a=1"}, "X-Amz-Meta-Foo": {"x"}}, notValid},
		} {
			header := tt.header.Clone()
			if copySource != "" {
				header.Set("X-Amz-Copy-Source", copySource)
			} else {
				header.Set("Content-Length", "1")
			}
			objectAPI := &readingObjectLayer{fakeObjectLayer: &fakeObjectLayer{}}
			resp := serve(t, objectAPI, http.MethodPut, "/bucket/key?partNumber=1&uploadId=id", header, []byte("x")[:len(header.Get("Content-Length"))])
			require.Equal(t, http.StatusBadRequest, resp.StatusCode, "%v: %s", header, resp.Body)
			require.Contains(t, resp.Body, tt.want, header)
			require.Empty(t, objectAPI.Calls(), header)
		}

		// The directives are only refused on UploadPartCopy.
		header := http.Header{"X-Amz-Metadata-Directive": {"COPY"}}
		if copySource != "" {
			header.Set("X-Amz-Copy-Source", copySource)
			resp := serve(t, &fakeObjectLayer{}, http.MethodPut, "/bucket/key?partNumber=1&uploadId=id", header, nil)
			require.Contains(t, resp.Body, notValid)
		} else {
			header.Set("Content-Length", "1")
			objectAPI := &readingObjectLayer{fakeObjectLayer: &fakeObjectLayer{}}
			resp := serve(t, objectAPI, http.MethodPut, "/bucket/key?partNumber=1&uploadId=id", header, []byte("x"))
			require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		}

		// A part number without an upload ID.
		for _, target := range []string{"/bucket/key?partNumber=1&uploadId=", "/bucket/key?partNumber=&uploadId=", "/bucket/key?partNumber=1"} {
			header := http.Header{"Content-Length": {"0"}}
			if copySource != "" {
				header = http.Header{"X-Amz-Copy-Source": {copySource}}
			}
			resp := serve(t, &fakeObjectLayer{}, http.MethodPut, target, header, nil)
			require.Equal(t, http.StatusBadRequest, resp.StatusCode, target)
			require.Contains(t, resp.Body, "<Message>This operation does not accept partNumber without uploadId</Message>", target)
		}
	}

	// Headers that S3 accepts on parts.
	header := http.Header{
		"Content-Length":               {"1"},
		"Content-Type":                 {"text/plain"},
		"Cache-Control":                {"no-cache"},
		"X-Amz-Object-Lock-Mode":       {"GOVERNANCE"},
		"X-Amz-Object-Lock-Legal-Hold": {"ON"},
		"X-Amz-Grant-Read":             {"id=abc"},
		"X-Amz-Tagging-Directive":      {"bogus"},
	}
	objectAPI := &readingObjectLayer{fakeObjectLayer: &fakeObjectLayer{}}
	resp := serve(t, objectAPI, http.MethodPut, "/bucket/key?partNumber=1&uploadId=id", header, []byte("x"))
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
}

func TestCopyObjectStorageClass(t *testing.T) {
	objectAPI := singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", Size: 4, ETag: "etag"}, "data")
	var gotMetadata map[string]string
	objectAPI.copyObject = func(_ context.Context, _, _, dstBucket, dstObject string, srcInfo objectlayer.ObjectInfo, _, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
		gotMetadata = srcInfo.UserDefined
		return objectlayer.ObjectInfo{Bucket: dstBucket, Name: dstObject, ETag: "newetag"}, nil
	}

	for _, tt := range []struct {
		target    string
		header    http.Header
		expStatus int
		expClass  string
	}{
		{target: "/bucket/dst?x-amz-storage-class=GLACIER", expStatus: http.StatusBadRequest},
		{target: "/bucket/dst", header: http.Header{"X-Amz-Storage-Class": {"GLACIER"}}, expStatus: http.StatusBadRequest},
		{target: "/bucket/dst?x-amz-storage-class=STANDARD", expStatus: http.StatusOK, expClass: "STANDARD"},
		// Like S3, the query parameter is ignored in any other casing.
		{target: "/bucket/dst?X-Amz-Storage-Class=GLACIER", expStatus: http.StatusOK},
	} {
		for _, directive := range []string{"COPY", "REPLACE"} {
			gotMetadata = nil
			header := http.Header{"X-Amz-Copy-Source": {"/bucket/key"}, "X-Amz-Metadata-Directive": {directive}}
			maps.Copy(header, tt.header)
			resp := serve(t, objectAPI, http.MethodPut, tt.target, header, nil)
			require.Equal(t, tt.expStatus, resp.StatusCode, "%s %s: %s", directive, tt.target, resp.Body)
			if tt.expStatus == http.StatusOK {
				require.Equal(t, tt.expClass, gotMetadata["X-Amz-Storage-Class"], "%s %s", directive, tt.target)
			}
		}
	}
}

type taggingObjectLayer struct {
	*fakeObjectLayer
	gotTags string
}

func (l *taggingObjectLayer) PutObjectTags(_ context.Context, bucket, object, tags string, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
	l.gotTags = tags
	return objectlayer.ObjectInfo{Bucket: bucket, Name: object}, nil
}

func TestPutObjectTaggingUnknownContentLength(t *testing.T) {
	objectAPI := &taggingObjectLayer{fakeObjectLayer: &fakeObjectLayer{}}
	router := mux.NewRouter()
	api.New(objectAPI, testCredentialsProvider{}, api.Config{}).RegisterHandlers(router)

	body := []byte(`<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag></TagSet></Tagging>`)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/bucket/key?tagging", bytes.NewReader(body))
	req.ContentLength = -1
	signV4(req, body, time.Now())

	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "a=1", objectAPI.gotTags)
}

type putObjectLayer struct {
	*fakeObjectLayer
}

func (putObjectLayer) PutObject(_ context.Context, bucket, object string, _ *objectlayer.PutObjReader, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
	return objectlayer.ObjectInfo{Bucket: bucket, Name: object, ETag: "etag", VersionID: "version"}, nil
}

// TestStorageClassInQueryLikeS3 checks that PutObject and CreateMultipartUpload validate a storage
// class in the query like one in the header. Like S3, a request that isn't presigned only has one
// in a lowercase parameter, and ignores other casings.
func TestStorageClassInQueryLikeS3(t *testing.T) {
	objectAPI := putObjectLayer{&fakeObjectLayer{
		newMultipartUpload: func(context.Context, string, string, objectlayer.ObjectOptions) (objectlayer.NewMultipartUploadResult, error) {
			return objectlayer.NewMultipartUploadResult{UploadID: "id"}, nil
		},
	}}

	for _, target := range []string{"/bucket/key?", "/bucket/key?uploads&"} {
		method := http.MethodPut
		if strings.Contains(target, "uploads") {
			method = http.MethodPost
		}
		for _, tt := range []struct {
			query  string
			status int
			code   string
		}{
			{"x-amz-storage-class=BOGUS", http.StatusBadRequest, "<Code>InvalidStorageClass</Code>"},
			{"x-amz-storage-class=BOGUS&X-Amz-Storage-Class=STANDARD", http.StatusBadRequest, "<Code>InvalidStorageClass</Code>"},
			{"X-Amz-Storage-Class=BOGUS", http.StatusOK, ""},
			{"X-AMZ-STORAGE-CLASS=BOGUS", http.StatusOK, ""},
			{"x-amz-storage-class=REDUCED_REDUNDANCY", http.StatusNotImplemented, "<Code>NotImplemented</Code>"},
		} {
			resp := serve(t, objectAPI, method, target+tt.query, http.Header{"Content-Length": {"0"}}, nil)
			require.Equal(t, tt.status, resp.StatusCode, "%s %s%s: %s", method, target, tt.query, resp.Body)
			require.Contains(t, resp.Body, tt.code)
		}
	}
}

// TestServerSideEncryptionHeaders checks the encryption headers of object writes against S3's
// answers. S3 accepts SSE-S3 alone or with a bucket key, trimming spaces around the value. The
// gateway can't honour KMS or customer keys, which S3 would accept.
func TestServerSideEncryptionHeaders(t *testing.T) {
	const (
		invalidMethod = "<Code>InvalidArgument</Code><Message>The encryption method specified is not supported</Message>"
		twoAlgorithms = "<Code>InvalidEncryptionAlgorithmError</Code>"
		kmsKey        = "<Message>Server Side Encryption with AWS KMS managed key requires HTTP header x-amz-server-side-encryption : aws:kms</Message>"
		customerKey   = "<Message>Server Side Encryption with Customer provided key is incompatible with the encryption method specified</Message>"
		argument      = "<ArgumentName>x-amz-server-side-encryption</ArgumentName>"
	)
	objectAPI := putObjectLayer{singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "src", Size: 4, ETag: "etag"}, "data")}
	objectAPI.newMultipartUpload = func(context.Context, string, string, objectlayer.ObjectOptions) (objectlayer.NewMultipartUploadResult, error) {
		return objectlayer.NewMultipartUploadResult{UploadID: "id"}, nil
	}
	objectAPI.copyObject = func(_ context.Context, _, _, dstBucket, dstObject string, _ objectlayer.ObjectInfo, _, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
		return objectlayer.ObjectInfo{Bucket: dstBucket, Name: dstObject, ETag: "etag"}, nil
	}

	for _, tt := range []struct {
		header http.Header
		status int
		want   string
	}{
		{http.Header{}, http.StatusOK, ""},
		{http.Header{"X-Amz-Server-Side-Encryption": {"AES256"}}, http.StatusOK, ""},
		{http.Header{"X-Amz-Server-Side-Encryption": {" AES256 "}}, http.StatusOK, ""},
		{http.Header{"X-Amz-Server-Side-Encryption": {"AES256"}, "X-Amz-Server-Side-Encryption-Bucket-Key-Enabled": {"true"}}, http.StatusOK, ""},
		{http.Header{"X-Amz-Server-Side-Encryption-Bucket-Key-Enabled": {"true"}}, http.StatusOK, ""},
		{http.Header{"X-Amz-Server-Side-Encryption": {"aes256"}}, http.StatusBadRequest, invalidMethod + "|" + argument + "<ArgumentValue>aes256</ArgumentValue>"},
		{http.Header{"X-Amz-Server-Side-Encryption": {""}}, http.StatusBadRequest, invalidMethod + "|" + argument + "</Error>"},
		{http.Header{"X-Amz-Server-Side-Encryption": {"AES128"}}, http.StatusBadRequest, invalidMethod + "|" + argument + "<ArgumentValue>AES128</ArgumentValue>"},
		{http.Header{"X-Amz-Server-Side-Encryption": {"AES256", "AES256"}}, http.StatusBadRequest, twoAlgorithms + "|" + argument + "<ArgumentValue>AES256</ArgumentValue>"},
		{http.Header{"X-Amz-Server-Side-Encryption": {"AES256"}, "X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": {"alias/aws/s3"}}, http.StatusBadRequest, kmsKey + "|" + argument + "<ArgumentValue>AES256</ArgumentValue>"},
		{http.Header{"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": {"alias/aws/s3"}}, http.StatusBadRequest, kmsKey + "|" + argument + "</Error>"},
		{http.Header{"X-Amz-Server-Side-Encryption": {"AES256"}, "X-Amz-Server-Side-Encryption-Customer-Algorithm": {"AES256"}}, http.StatusBadRequest, customerKey + "|" + argument + "<ArgumentValue>AES256</ArgumentValue>"},
		{http.Header{"X-Amz-Server-Side-Encryption": {"aws:kms"}}, http.StatusNotImplemented, "<Code>NotImplemented</Code>"},
		{http.Header{"X-Amz-Server-Side-Encryption": {"aws:kms:dsse"}}, http.StatusNotImplemented, "<Code>NotImplemented</Code>"},
		{http.Header{"X-Amz-Server-Side-Encryption-Customer-Algorithm": {"AES256"}}, http.StatusNotImplemented, "<Code>NotImplemented</Code>"},
	} {
		for _, op := range []struct {
			method, target string
			header         http.Header
		}{
			{http.MethodPut, "/bucket/key", http.Header{"Content-Length": {"0"}}},
			{http.MethodPut, "/bucket/key", http.Header{"X-Amz-Copy-Source": {"/bucket/src"}}},
			{http.MethodPost, "/bucket/key?uploads", nil},
		} {
			header := op.header.Clone()
			if header == nil {
				header = http.Header{}
			}
			maps.Copy(header, tt.header)
			resp := serve(t, objectAPI, op.method, op.target, header, nil)
			require.Equal(t, tt.status, resp.StatusCode, "%s %s %v: %s", op.method, op.target, header, resp.Body)
			for want := range strings.SplitSeq(tt.want, "|") {
				require.Contains(t, resp.Body, want, "%s %s %v", op.method, op.target, header)
			}
			require.Empty(t, resp.Header.Get("X-Amz-Server-Side-Encryption"), "%s %s %v", op.method, op.target, header)
		}
	}

	// Like S3, encryption headers make copying an object onto itself valid, but not a checksum
	// algorithm.
	for _, tt := range []struct {
		header http.Header
		status int
	}{
		{http.Header{}, http.StatusBadRequest},
		{http.Header{"X-Amz-Checksum-Algorithm": {"CRC32"}}, http.StatusBadRequest},
		{http.Header{"X-Amz-Server-Side-Encryption": {"AES256"}}, http.StatusOK},
		{http.Header{"X-Amz-Server-Side-Encryption-Bucket-Key-Enabled": {"true"}}, http.StatusOK},
	} {
		header := http.Header{"X-Amz-Copy-Source": {"/bucket/src"}}
		maps.Copy(header, tt.header)
		resp := serve(t, objectAPI, http.MethodPut, "/bucket/src", header, nil)
		require.Equal(t, tt.status, resp.StatusCode, "%v: %s", tt.header, resp.Body)
	}

	// S3 refuses the header on reads.
	header := http.Header{"X-Amz-Server-Side-Encryption": {"AES256"}}
	resp := serve(t, objectAPI, http.MethodGet, "/bucket/src", header, nil)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<Message>x-amz-server-side-encryption header is not supported for this operation.</Message>")
	require.Contains(t, resp.Body, "<ArgumentName>x-amz-server-side-encryption</ArgumentName><ArgumentValue>AES256</ArgumentValue>")
	resp = serve(t, objectAPI, http.MethodHead, "/bucket/src", header, nil)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestPutObjectVersionID(t *testing.T) {
	resp := serve(t, putObjectLayer{&fakeObjectLayer{}}, http.MethodPut, "/bucket/key", http.Header{"Content-Length": {"3"}}, []byte("abc"))
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, `"etag"`, resp.Header.Get("ETag"))
	require.Equal(t, "version", resp.Header.Get("X-Amz-Version-Id"))
}

type retentionObjectLayer struct {
	*fakeObjectLayer
	retention *objectlayer.ObjectRetention
}

func (l *retentionObjectLayer) PutObject(_ context.Context, bucket, object string, _ *objectlayer.PutObjReader, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
	l.retention = opts.Retention
	return objectlayer.ObjectInfo{Bucket: bucket, Name: object}, nil
}

func (l *retentionObjectLayer) SetObjectRetention(_ context.Context, _, _, _ string, opts objectlayer.ObjectOptions) error {
	l.retention = opts.Retention
	return nil
}

func TestRetainUntilDateTruncatedToMilliseconds(t *testing.T) {
	want := time.Date(2100, 1, 2, 3, 4, 5, 123000000, time.UTC)

	objectAPI := &retentionObjectLayer{fakeObjectLayer: &fakeObjectLayer{}}
	resp := serve(t, objectAPI, http.MethodPut, "/bucket/key", http.Header{
		"Content-Length":                      {"3"},
		"X-Amz-Object-Lock-Mode":              {"GOVERNANCE"},
		"X-Amz-Object-Lock-Retain-Until-Date": {"2100-01-02T03:04:05.123456Z"},
	}, []byte("abc"))
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, want, objectAPI.retention.RetainUntilDate)

	objectAPI = &retentionObjectLayer{fakeObjectLayer: &fakeObjectLayer{}}
	body := []byte(`<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>2100-01-02T03:04:05.123456Z</RetainUntilDate></Retention>`)
	resp = serve(t, objectAPI, http.MethodPut, "/bucket/key?retention", http.Header{"Content-Md5": {base64MD5(body)}}, body)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, want, objectAPI.retention.RetainUntilDate)
}

func TestPutObjectWithoutContentLength(t *testing.T) {
	// A request without Content-Length or Transfer-Encoding has an empty body to net/http.
	resp := serve(t, putObjectLayer{&fakeObjectLayer{}}, http.MethodPut, "/bucket/key", nil, nil)
	require.Equal(t, http.StatusLengthRequired, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<Code>MissingContentLength</Code>")

	resp = serve(t, putObjectLayer{&fakeObjectLayer{}}, http.MethodPut, "/bucket/key", http.Header{"Content-Length": {"0"}}, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
}

func TestPutObjectStreamingWithoutContentLength(t *testing.T) {
	data := []byte("hello")
	body := fmt.Appendf(nil, "%x\r\n%s\r\n0\r\nx-amz-checksum-crc32:%s\r\n\r\n", len(data), data, crc32Base64(data))
	objectAPI := &postObjectLayer{fakeObjectLayer: &fakeObjectLayer{}}
	// Transfer-Encoding: chunked requests have no Content-Length header.
	resp := serve(t, objectAPI, http.MethodPut, "/bucket/key", http.Header{
		"X-Amz-Content-Sha256":         {"STREAMING-UNSIGNED-PAYLOAD-TRAILER"},
		"Content-Encoding":             {"aws-chunked"},
		"X-Amz-Decoded-Content-Length": {strconv.Itoa(len(data))},
		"X-Amz-Trailer":                {"x-amz-checksum-crc32"},
	}, body)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, data, objectAPI.data)
}

type copyPartObjectLayer struct {
	*fakeObjectLayer
	gotSrcInfo objectlayer.ObjectInfo
}

func (l *copyPartObjectLayer) CopyObjectPart(_ context.Context, _, _, _, _, _ string, partID int, _, _ int64, srcInfo objectlayer.ObjectInfo, _, _ objectlayer.ObjectOptions) (objectlayer.PartInfo, error) {
	l.gotSrcInfo = srcInfo
	return objectlayer.PartInfo{PartNumber: partID, ETag: "partetag"}, nil
}

func TestUploadPartCopySource(t *testing.T) {
	modTime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	small := objectlayer.ObjectInfo{Bucket: "bucket", Name: "small", ModTime: modTime, Size: 10, ETag: "etag"}
	large := objectlayer.ObjectInfo{Bucket: "bucket", Name: "large", ModTime: modTime, Size: 5<<30 + 1, ETag: "etag"}
	objectAPI := &copyPartObjectLayer{fakeObjectLayer: &fakeObjectLayer{
		getObjectInfo: func(_ context.Context, _, object string, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
			if object == large.Name {
				return large, nil
			}
			return small, nil
		},
	}}

	for _, tt := range []struct {
		name      string
		header    http.Header
		expStatus int
		expCode   string
	}{
		{name: "if-match match", header: http.Header{"X-Amz-Copy-Source": {"/bucket/small"}, "X-Amz-Copy-Source-If-Match": {`"etag"`}}, expStatus: http.StatusOK},
		{name: "if-match mismatch", header: http.Header{"X-Amz-Copy-Source": {"/bucket/small"}, "X-Amz-Copy-Source-If-Match": {`"other"`}}, expStatus: http.StatusPreconditionFailed, expCode: "PreconditionFailed"},
		{name: "range within source", header: http.Header{"X-Amz-Copy-Source": {"/bucket/small"}, "X-Amz-Copy-Source-Range": {"bytes=0-9"}}, expStatus: http.StatusOK},
		{name: "range past end of source", header: http.Header{"X-Amz-Copy-Source": {"/bucket/small"}, "X-Amz-Copy-Source-Range": {"bytes=5-10"}}, expStatus: http.StatusBadRequest, expCode: "InvalidArgument"},
		{name: "whole source too large", header: http.Header{"X-Amz-Copy-Source": {"/bucket/large"}}, expStatus: http.StatusBadRequest, expCode: "InvalidRequest"},
		{name: "range of large source", header: http.Header{"X-Amz-Copy-Source": {"/bucket/large"}, "X-Amz-Copy-Source-Range": {"bytes=0-9"}}, expStatus: http.StatusOK},
		{name: "range length overflows", header: http.Header{"X-Amz-Copy-Source": {"/bucket/large"}, "X-Amz-Copy-Source-Range": {"bytes=0-9223372036854775807"}}, expStatus: http.StatusBadRequest, expCode: "InvalidArgument"},
		{name: "owner and payer headers", header: http.Header{
			"X-Amz-Copy-Source":                  {"/bucket/small"},
			"X-Amz-Expected-Bucket-Owner":        {"123456789012"},
			"X-Amz-Source-Expected-Bucket-Owner": {"123456789012"},
			"X-Amz-Request-Payer":                {"requester"},
		}, expStatus: http.StatusOK},
	} {
		t.Run(tt.name, func(t *testing.T) {
			objectAPI.gotSrcInfo = objectlayer.ObjectInfo{}
			resp := serve(t, objectAPI, http.MethodPut, "/bucket/dst?partNumber=1&uploadId=upload", tt.header, nil)
			require.Equal(t, tt.expStatus, resp.StatusCode, resp.Body)
			if tt.expCode != "" {
				require.Contains(t, resp.Body, "<Code>"+tt.expCode+"</Code>")
			} else {
				require.Equal(t, "etag", objectAPI.gotSrcInfo.ETag)
			}
		})
	}
}

func TestGetObjectAcl(t *testing.T) {
	objectAPI := singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", ModTime: time.Now()}, "")

	resp := serve(t, objectAPI, http.MethodGet, "/bucket/key?acl", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, "application/xml", resp.Header.Get("Content-Type"))
	require.True(t, strings.HasPrefix(resp.Body, `<?xml version="1.0" encoding="UTF-8"?>`), resp.Body)
	require.Contains(t, resp.Body, `<AccessControlPolicy xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
	require.Contains(t, resp.Body, "<Owner><ID>7b25a206cc747e61355f1af9395c2e1dc93664b7b64838ca859b245e20dead3c</ID></Owner>")
}

func TestPutAcl(t *testing.T) {
	ownerGrant := `<Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser"><ID>7b25a206cc747e61355f1af9395c2e1dc93664b7b64838ca859b245e20dead3c</ID></Grantee><Permission>FULL_CONTROL</Permission></Grant>`
	publicGrant := `<Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="Group"><URI>http://acs.amazonaws.com/groups/global/AllUsers</URI></Grantee><Permission>READ</Permission></Grant>`
	policy := func(grants ...string) string {
		return `<AccessControlPolicy><AccessControlList>` + strings.Join(grants, "") + `</AccessControlList></AccessControlPolicy>`
	}

	for _, tt := range []struct {
		name     string
		header   http.Header
		body     string
		wantCode string
	}{
		{name: "owner", body: policy(ownerGrant)},
		{name: "owner twice", body: policy(ownerGrant, ownerGrant)},
		{name: "owner and public", body: policy(ownerGrant, publicGrant), wantCode: "AccessControlListNotSupported"},
		{name: "no grants", body: policy(), wantCode: "AccessControlListNotSupported"},
		{name: "private", header: http.Header{"X-Amz-Acl": {"private"}}},
		{name: "bucket-owner-full-control", header: http.Header{"X-Amz-Acl": {"bucket-owner-full-control"}}},
		{name: "public-read", header: http.Header{"X-Amz-Acl": {"public-read"}}, wantCode: "AccessControlListNotSupported"},
		{name: "bogus canned", header: http.Header{"X-Amz-Acl": {"bogus"}}, wantCode: "AccessControlListNotSupported"},
		{name: "canned and body", header: http.Header{"X-Amz-Acl": {"private"}}, body: policy(ownerGrant), wantCode: "InvalidRequest"},
		{name: "canned and grant", header: http.Header{"X-Amz-Acl": {"private"}, "X-Amz-Grant-Read": {"id=x"}}, wantCode: "InvalidRequest"},
		{name: "grant", header: http.Header{"X-Amz-Grant-Read": {"id=x"}}, wantCode: "AccessControlListNotSupported"},
	} {
		for _, target := range []string{"/bucket/key?acl", "/bucket?acl"} {
			t.Run(tt.name+" "+target, func(t *testing.T) {
				resp := serve(t, newBodyObjectLayer(), http.MethodPut, target, tt.header, []byte(tt.body))
				if tt.wantCode != "" {
					require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
					require.Contains(t, resp.Body, "<Code>"+tt.wantCode+"</Code>")
					return
				}
				require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
				require.Equal(t, "0", resp.Header.Get("Content-Length"))
			})
		}
	}
}

func TestObjectAclVersionID(t *testing.T) {
	const versionID = "00000000000000000000000000000001"
	for _, method := range []string{http.MethodGet, http.MethodPut} {
		var got string
		objectAPI := &fakeObjectLayer{getObjectInfo: func(_ context.Context, _, _ string, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
			got = opts.VersionID
			return objectlayer.ObjectInfo{}, nil
		}}
		resp := serve(t, objectAPI, method, "/bucket/key?acl&versionId="+versionID, http.Header{"X-Amz-Acl": {"private"}}, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		require.Equal(t, versionID, got, method)
	}
}

// versionedCopyPartLayer models the storage layer selecting the latest version when
// CopyObjectPart is called without an explicit source version.
type versionedCopyPartLayer struct {
	*fakeObjectLayer
	versions      map[string]string
	latestVersion string
	copied        string
}

func (l *versionedCopyPartLayer) CopyObjectPart(_ context.Context, _, _, _, _, _ string, partID int, _, _ int64, _ objectlayer.ObjectInfo, srcOpts, _ objectlayer.ObjectOptions) (objectlayer.PartInfo, error) {
	version := srcOpts.VersionID
	if version == "" {
		version = l.latestVersion
	}
	l.copied = l.versions[version]
	return objectlayer.PartInfo{PartNumber: partID, ETag: "partetag"}, nil
}

func TestUploadPartCopySourceVersion(t *testing.T) {
	const oldVersion = "00000000000000000000000000000001"
	const newVersion = "00000000000000000000000000000002"
	for _, source := range []string{"/bucket/src", "/bucket/src?versionId=" + oldVersion} {
		t.Run(source, func(t *testing.T) {
			layer := &versionedCopyPartLayer{
				fakeObjectLayer: &fakeObjectLayer{},
				versions:        map[string]string{oldVersion: "old contents", newVersion: "new contents"},
				latestVersion:   oldVersion,
			}
			layer.getObjectInfo = func(context.Context, string, string, objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
				info := objectlayer.ObjectInfo{VersionID: oldVersion, ETag: "old-etag", Size: 12, ModTime: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)}
				// Another writer replaces the source after stat but before the part download.
				layer.latestVersion = newVersion
				return info, nil
			}
			resp := serve(t, layer, http.MethodPut, "/bucket/dst?partNumber=1&uploadId=id", http.Header{
				"X-Amz-Copy-Source":          {source},
				"X-Amz-Copy-Source-If-Match": {`"old-etag"`},
			}, nil)
			require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
			require.Equal(t, "old contents", layer.copied)
			require.Equal(t, oldVersion, resp.Header.Get("X-Amz-Copy-Source-Version-Id"))
		})
	}
}

// TestPutObjectRetentionLikeS3 checks the responses that S3 returned for the same requests.
func TestPutObjectRetentionLikeS3(t *testing.T) {
	objectAPI := &retentionObjectLayer{fakeObjectLayer: &fakeObjectLayer{}}
	put := func(inner string) response {
		body := []byte("<Retention>" + inner + "</Retention>")
		return serve(t, objectAPI, http.MethodPut, "/bucket/key?retention", http.Header{"Content-Md5": {base64MD5(body)}}, body)
	}
	date := time.Now().UTC().Add(time.Hour).Truncate(time.Second)

	for _, inner := range []string{
		"<Mode>GOVERNANCE</Mode><RetainUntilDate>" + date.Format("2006-01-02T15:04") + "Z</RetainUntilDate>",
		"<Mode>GOVERNANCE</Mode><RetainUntilDate>" + date.Format("2006-01-02") + "</RetainUntilDate>",
		"<Mode>GOVERNANCE</Mode><RetainUntilDate>" + date.Format(http.TimeFormat) + "</RetainUntilDate>",
		"<Mode>GOVERNANCE</Mode><RetainUntilDate></RetainUntilDate>",
		"<Mode>GOVERNANCE</Mode><RetainUntilDate>soon</RetainUntilDate>",
		"<Mode>GOVERNANCE</Mode><RetainUntilDate>" + date.Format(time.RFC3339) + "</RetainUntilDate><Foo/>",
		"<Mode>GOVERNANCE</Mode><Mode>GOVERNANCE</Mode><RetainUntilDate>" + date.Format(time.RFC3339) + "</RetainUntilDate>",
		"<Mode>GOVERNANCE</Mode><RetainUntilDate>" + date.Format(time.RFC3339) + "</RetainUntilDate><RetainUntilDate>" + date.Format(time.RFC3339) + "</RetainUntilDate>",
		"<Mode>governance</Mode><RetainUntilDate>" + date.Format(time.RFC3339) + "</RetainUntilDate>",
		"<Mode>GOVERNANCE</Mode>",
		// Text in the root, but not whitespace.
		"hi<Mode>GOVERNANCE</Mode><RetainUntilDate>" + date.Format(time.RFC3339) + "</RetainUntilDate>",
		"<Mode>GOVERNANCE</Mode><RetainUntilDate>" + date.Format(time.RFC3339) + "</RetainUntilDate>hi",
		"<![CDATA[hi]]><Mode>GOVERNANCE</Mode><RetainUntilDate>" + date.Format(time.RFC3339) + "</RetainUntilDate>",
		"&amp;<Mode>GOVERNANCE</Mode><RetainUntilDate>" + date.Format(time.RFC3339) + "</RetainUntilDate>",
		"\u00a0<Mode>GOVERNANCE</Mode><RetainUntilDate>" + date.Format(time.RFC3339) + "</RetainUntilDate>",
	} {
		objectAPI.retention = nil
		resp := put(inner)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode, inner)
		require.Contains(t, resp.Body, "<Code>MalformedXML</Code>", inner)
		require.Nil(t, objectAPI.retention, inner)
	}

	// Whitespace and comments between the elements are accepted.
	objectAPI.retention = nil
	resp := put("\n\t <!-- c --><Mode>GOVERNANCE</Mode>\r\n<![CDATA[ ]]><RetainUntilDate>" + date.Format(time.RFC3339) + "</RetainUntilDate> ")
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.NotNil(t, objectAPI.retention)

	// A date without a time zone is in UTC, and whitespace around it is ignored.
	for _, value := range []string{
		date.Format("2006-01-02T15:04:05"),
		" " + date.Format(time.RFC3339) + " ",
		date.In(time.FixedZone("", 2*60*60)).Format(time.RFC3339),
		date.Add(123 * time.Millisecond).Format(time.RFC3339Nano),
	} {
		objectAPI.retention = nil
		resp := put("<Mode>GOVERNANCE</Mode><RetainUntilDate>" + value + "</RetainUntilDate>")
		require.Equal(t, http.StatusOK, resp.StatusCode, value+": "+resp.Body)
		require.NotNil(t, objectAPI.retention, value)
		require.True(t, objectAPI.retention.RetainUntilDate.Truncate(time.Second).Equal(date), value)
	}

	// Any root element is accepted.
	body := []byte("<Ret><Mode>GOVERNANCE</Mode><RetainUntilDate>" + date.Format(time.RFC3339) + "</RetainUntilDate></Ret>")
	resp = serve(t, objectAPI, http.MethodPut, "/bucket/key?retention", http.Header{"Content-Md5": {base64MD5(body)}}, body)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
}

// legalHoldObjectLayer records the legal hold set on an object.
type legalHoldObjectLayer struct {
	*fakeObjectLayer
	got *objectlayer.ObjectLegalHold
}

func (l *legalHoldObjectLayer) SetObjectLegalHold(_ context.Context, _, _, _ string, hold *objectlayer.ObjectLegalHold) error {
	l.got = hold
	return nil
}

// TestPutObjectLegalHoldLikeS3 checks the responses that S3 returned for the same requests.
func TestPutObjectLegalHoldLikeS3(t *testing.T) {
	objectAPI := &legalHoldObjectLayer{fakeObjectLayer: &fakeObjectLayer{}}
	put := func(body string) response {
		return serve(t, objectAPI, http.MethodPut, "/bucket/key?legal-hold", http.Header{"Content-Md5": {base64MD5([]byte(body))}}, []byte(body))
	}

	for _, body := range []string{
		"<LegalHold><Status>OFF</Status><Status>OFF</Status></LegalHold>",
		"<LegalHold><Status>OFF</Status><Foo/></LegalHold>",
		"<LegalHold><Status>on</Status></LegalHold>",
		"<LegalHold></LegalHold>",
		// Text in the root, but not whitespace.
		"<LegalHold>hi<Status>ON</Status></LegalHold>",
		"<LegalHold><Status>ON</Status>hi</LegalHold>",
		"<LegalHold><![CDATA[hi]]><Status>ON</Status></LegalHold>",
		"<LegalHold>&amp;<Status>ON</Status></LegalHold>",
		"<LegalHold>\u00a0<Status>ON</Status></LegalHold>",
	} {
		objectAPI.got = nil
		resp := put(body)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode, body)
		require.Contains(t, resp.Body, "<Code>MalformedXML</Code>", body)
		require.Nil(t, objectAPI.got, body)
	}

	// Any root element and declared encoding is accepted.
	for _, body := range []string{
		"<Hold><Status>ON</Status></Hold>",
		"<LegalHold>\n\t <!-- c --><Status>ON</Status>\r\n<![CDATA[ ]]></LegalHold>",
		`<?xml version="1.0" encoding="bogus"?><LegalHold><Status>ON</Status></LegalHold>`,
	} {
		objectAPI.got = nil
		resp := put(body)
		require.Equal(t, http.StatusOK, resp.StatusCode, body+": "+resp.Body)
		require.NotNil(t, objectAPI.got, body)
		require.Equal(t, objectlayer.LegalHoldOn, objectAPI.got.Status, body)
	}
}

func TestUnparsableXMLIsMalformed(t *testing.T) {
	for _, target := range []string{"/bucket?tagging", "/bucket/key?tagging"} {
		resp := serve(t, &fakeObjectLayer{}, http.MethodPut, target, http.Header{"Content-Md5": {base64MD5(nil)}}, nil)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode, target+": "+resp.Body)
		require.Contains(t, resp.Body, "<Code>MissingRequestBodyError</Code>", target)
	}
	for _, target := range []string{"/bucket/key?legal-hold", "/bucket/key?retention"} {
		for _, body := range []string{"", `<?xml version="1.0" encoding="ISO-8859-1"?><Tagging></Tagging>`} {
			if target == "/bucket/key?retention" && body != "" {
				continue // an empty retention, accepted like S3 by TestPutObjectRetentionLikeS3
			}
			resp := serve(t, &fakeObjectLayer{}, http.MethodPut, target, http.Header{"Content-Md5": {base64MD5([]byte(body))}}, []byte(body))
			require.Equal(t, http.StatusBadRequest, resp.StatusCode, target+": "+resp.Body)
			require.Contains(t, resp.Body, "<Code>MalformedXML</Code>", target)
		}
	}

	objectAPI := &postObjectLayer{fakeObjectLayer: &fakeObjectLayer{}}
	resp := postObject(t, objectAPI, "/bucket",
		[]any{map[string]string{"bucket": "bucket"}, map[string]string{"key": "photo.jpg"}, map[string]string{"tagging": ""}},
		[][2]string{{"key", "photo.jpg"}, {"tagging", ""}}, "data")
	require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<Code>MalformedXML</Code>")
}

func TestGetObjectTaggingVersionID(t *testing.T) {
	const versionID = "00000000000000000000000000000001"
	objectAPI := &fakeObjectLayer{
		getObjectInfo: func(context.Context, string, string, objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
			return objectlayer.ObjectInfo{VersionID: versionID, UserDefined: map[string]string{"s3:tags": "a=1"}}, nil
		},
	}

	// The version that was read is named even when the request names none.
	resp := serve(t, objectAPI, http.MethodGet, "/bucket/key?tagging", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, versionID, resp.Header.Get("X-Amz-Version-Id"))
	require.Contains(t, resp.Body, "<Tag><Key>a</Key><Value>1</Value></Tag>")
}

func TestGetObjectTaggingOrder(t *testing.T) {
	objectAPI := &fakeObjectLayer{
		getObjectInfo: func(context.Context, string, string, objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
			return objectlayer.ObjectInfo{UserDefined: map[string]string{"s3:tags": "a=1&b=2&c=3&d=4&e=5&f=6&g=7&h=8&i=9&j=10"}}, nil
		},
	}

	// Tags are sorted by key, rather than in the random order of a map.
	resp := serve(t, objectAPI, http.MethodGet, "/bucket/key?tagging", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	var expected strings.Builder
	for i, key := range strings.Split("abcdefghij", "") {
		fmt.Fprintf(&expected, "<Tag><Key>%s</Key><Value>%d</Value></Tag>", key, i+1)
	}
	require.Contains(t, resp.Body, "<TagSet>"+expected.String()+"</TagSet>")
}

func TestReadDeleteMarkerVersion(t *testing.T) {
	const versionID = "00000000000000000000000000000001"
	objectAPI := &fakeObjectLayer{
		getObjectInfo: func(_ context.Context, bucket, object string, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
			return objectlayer.ObjectInfo{}, objectlayer.MethodNotAllowed{Bucket: bucket, Object: object}
		},
		getObjectNInfo: func(_ context.Context, bucket, object string, _ *objectlayer.HTTPRangeSpec, _ http.Header, _ objectlayer.LockType, _ objectlayer.ObjectOptions) (*objectlayer.GetObjectReader, error) {
			return nil, objectlayer.MethodNotAllowed{Bucket: bucket, Object: object}
		},
	}

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		resp := serve(t, objectAPI, method, "/bucket/key?versionId="+versionID, nil, nil)
		require.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode, method)
		require.Equal(t, "true", resp.Header.Get("X-Amz-Delete-Marker"), method)
		require.Equal(t, versionID, resp.Header.Get("X-Amz-Version-Id"), method)
		require.Equal(t, "DELETE", resp.Header.Get("Allow"), method)
	}
}

func TestUserMetadataTooLarge(t *testing.T) {
	// The limit counts the keys without their prefix.
	atLimit := http.Header{"X-Amz-Meta-A": {strings.Repeat("v", 2<<10-1)}, "Content-Length": {"0"}}
	resp := serve(t, putObjectLayer{&fakeObjectLayer{}}, http.MethodPut, "/bucket/key", atLimit, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)

	for _, header := range []http.Header{
		{"X-Amz-Meta-A": {strings.Repeat("v", 2<<10)}},
		{"X-Amz-Meta-A": {strings.Repeat("v", 2<<9)}, "X-Minio-Meta-B": {strings.Repeat("v", 2<<9)}},
	} {
		header.Set("Content-Length", "0")
		resp := serve(t, putObjectLayer{&fakeObjectLayer{}}, http.MethodPut, "/bucket/key", header, nil)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
		require.Contains(t, resp.Body, "<Code>MetadataTooLarge</Code>")
	}

	resp = postObject(t, &postObjectLayer{fakeObjectLayer: &fakeObjectLayer{}}, "/bucket",
		[]any{map[string]string{"bucket": "bucket"}, map[string]string{"key": "photo.jpg"}, []string{"starts-with", "$x-amz-meta-a", ""}},
		[][2]string{{"key", "photo.jpg"}, {"x-amz-meta-a", strings.Repeat("v", 2<<10)}}, "data")
	require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<Code>MetadataTooLarge</Code>")
}

func TestPresignedV2QueryHeaders(t *testing.T) {
	data := []byte("data")
	sum := md5.Sum(data)
	otherSum := md5.Sum([]byte("other"))

	// put sends a SigV2 presigned PUT to resource with headers in the query, signed like botocore's
	// HmacV1QueryAuth signs them.
	put := func(objectAPI objectlayer.ObjectLayer, resource string, headers map[string]string, body []byte) *httptest.ResponseRecorder {
		expires := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
		query := url.Values{"AWSAccessKeyId": {testAccessKeyID}, "Expires": {expires}}
		var amzHeaders []string
		for k, v := range headers {
			query.Set(k, v)
			if strings.HasPrefix(k, "x-amz-") {
				amzHeaders = append(amzHeaders, k+":"+v+"\n")
			}
		}
		slices.Sort(amzHeaders)
		mac := hmac.New(sha1.New, []byte(testSecretAccessKey))
		mac.Write([]byte("PUT\n" + headers["content-md5"] + "\n" + headers["content-type"] + "\n" + expires + "\n" + strings.Join(amzHeaders, "") + resource))
		query.Set("Signature", base64.StdEncoding.EncodeToString(mac.Sum(nil)))
		separator := "?"
		if strings.Contains(resource, "?") {
			separator = "&"
		}
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, resource+separator+query.Encode(), bytes.NewReader(body))
		req.Header.Set("Content-Length", strconv.Itoa(len(body)))
		rec := httptest.NewRecorder()
		newTestRouter(objectAPI).ServeHTTP(rec, req)
		return rec
	}

	objectAPI := &postObjectLayer{fakeObjectLayer: &fakeObjectLayer{}}
	rec := put(objectAPI, "/bucket/key", map[string]string{
		"content-md5":    base64.StdEncoding.EncodeToString(sum[:]),
		"content-type":   "text/plain",
		"x-amz-meta-foo": "bar",
	}, data)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "bar", objectAPI.metadata["X-Amz-Meta-Foo"])
	require.Equal(t, "text/plain", objectAPI.metadata["Content-Type"])

	rec = put(&postObjectLayer{fakeObjectLayer: &fakeObjectLayer{}}, "/bucket/key", map[string]string{
		"content-md5": base64.StdEncoding.EncodeToString(otherSum[:]),
	}, data)
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "<Code>BadDigest</Code>")

	// awsig reads a trailer only from SigV4 streaming payloads.
	rec = put(&postObjectLayer{fakeObjectLayer: &fakeObjectLayer{}}, "/bucket/key", map[string]string{
		"x-amz-content-sha256": "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
		"x-amz-trailer":        "x-amz-checksum-crc32",
	}, data)
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "<Code>InvalidRequest</Code>")

	for _, resource := range []string{"/bucket/key?acl", "/bucket?acl"} {
		rec = put(newBodyObjectLayer(), resource, map[string]string{"x-amz-acl": "public-read"}, nil)
		require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		require.Contains(t, rec.Body.String(), "<Code>AccessControlListNotSupported</Code>")
	}
}

// TestRetainUntilDateHeaderLikeS3 checks the x-amz-object-lock-retain-until-date header that S3
// returned: in milliseconds, which are left out if they are zero. A fraction of a millisecond is
// rounded up, like GetObjectRetention's RetainUntilDate.
func TestRetainUntilDateHeaderLikeS3(t *testing.T) {
	for stored, want := range map[string]string{
		"2100-01-02T03:04:05Z":           "2100-01-02T03:04:05Z",
		"2100-01-02T03:04:05.123Z":       "2100-01-02T03:04:05.123Z",
		"2100-01-02T03:04:05.1Z":         "2100-01-02T03:04:05.100Z",
		"2100-01-02T03:04:05.123456789Z": "2100-01-02T03:04:05.124Z",
		"2100-01-02T03:04:05.000456Z":    "2100-01-02T03:04:05.001Z",
		"2100-01-02T03:04:05.999999Z":    "2100-01-02T03:04:06Z",
		"2100-01-02T05:04:05.5+02:00":    "2100-01-02T03:04:05.500Z",
		"not a date":                     "not a date",
	} {
		objInfo := objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", Size: 4, ETag: "etag", ModTime: time.Now(),
			UserDefined: map[string]string{"X-Amz-Object-Lock-Mode": "GOVERNANCE", "x-amz-object-lock-retain-until-date": stored}}
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			resp := serve(t, singleObjectLayer(objInfo, "data"), method, "/bucket/key", nil, nil)
			require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
			require.Equal(t, want, resp.Header.Get("X-Amz-Object-Lock-Retain-Until-Date"), "%s %s", method, stored)
			require.Equal(t, "GOVERNANCE", resp.Header.Get("X-Amz-Object-Lock-Mode"))
		}
	}
}

// TestClockSkewLikeS3 checks requests signed by a client whose clock is ahead. S3 accepted a
// presigned URL dated up to 15 minutes ahead and refused one dated 16 minutes ahead with 403
// AccessDenied. It accepted a POST upload dated even six days ahead, but awsig allows only the
// same 15 minutes.
func TestClockSkewLikeS3(t *testing.T) {
	objInfo := objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", Size: 4}
	for _, tc := range []struct {
		ahead  time.Duration
		status int
	}{
		{5 * time.Second, http.StatusOK},
		{14 * time.Minute, http.StatusOK},
		{16 * time.Minute, http.StatusForbidden},
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/bucket/key", nil)
		presignV4(req, time.Now().Add(tc.ahead))
		rec := httptest.NewRecorder()
		newTestRouter(singleObjectLayer(objInfo, "data")).ServeHTTP(rec, req)
		require.Equal(t, tc.status, rec.Code, "presigned GET %s ahead: %s", tc.ahead, rec.Body)
		if tc.status == http.StatusForbidden {
			require.Contains(t, rec.Body.String(), "<Code>AccessDenied</Code>")
		}
	}

	for _, tc := range []struct {
		ahead  time.Duration
		status int
	}{
		{5 * time.Second, http.StatusNoContent},
		{14 * time.Minute, http.StatusNoContent},
		{16 * time.Minute, http.StatusForbidden},
	} {
		resp := postObjectAt(t, &postObjectLayer{fakeObjectLayer: &fakeObjectLayer{}}, "/bucket",
			[]any{map[string]string{"bucket": "bucket"}, map[string]string{"key": "photo.jpg"}},
			[][2]string{{"key", "photo.jpg"}}, "data", time.Now().Add(tc.ahead))
		require.Equal(t, tc.status, resp.StatusCode, "POST %s ahead: %s", tc.ahead, resp.Body)
	}
}

// TestUnsignedCopySource checks that an x-amz-copy-source header that isn't signed is refused, so
// that a PutObject signature, such as a presigned URL's, can't be used to copy another object.
func TestUnsignedCopySource(t *testing.T) {
	for name, sign := range map[string]func(*http.Request){
		"header":    func(req *http.Request) { signV4(req, nil, time.Now()) },
		"presigned": func(req *http.Request) { presignV4(req, time.Now()) },
	} {
		t.Run(name, func(t *testing.T) {
			for _, copySource := range []string{"", "/other/secret"} {
				objectAPI := putObjectLayer{&fakeObjectLayer{}}
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/bucket/key", nil)
				req.Header.Set("Content-Length", "0")
				sign(req)
				if copySource != "" {
					req.Header.Set("X-Amz-Copy-Source", copySource)
				}
				rec := httptest.NewRecorder()
				newTestRouter(objectAPI).ServeHTTP(rec, req)

				if copySource == "" {
					require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
					continue
				}
				require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
				require.Contains(t, rec.Body.String(), "<Code>AccessDenied</Code>")
				require.Empty(t, objectAPI.Calls())
			}
		})
	}
}

// TestWritesIgnoreIfMatch checks that writes and deletes succeed whatever their If-Match or
// DeleteObjects ETag, which S3 checks, until the object layer can check them atomically.
func TestWritesIgnoreIfMatch(t *testing.T) {
	objectAPI := fsobjects.New(t.TempDir())
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket", nil, nil).StatusCode)
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket/src", nil, []byte("x")).StatusCode)
	stale := http.Header{"If-Match": {`"other"`}}

	for _, target := range []string{"/bucket/existing", "/bucket/missing"} {
		if target == "/bucket/existing" {
			require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, target, nil, []byte("hello world")).StatusCode)
		}
		resp := serve(t, objectAPI, http.MethodPut, target, stale, []byte("x"))
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)

		resp = serve(t, objectAPI, http.MethodPut, target, http.Header{"If-Match": {`"other"`}, "X-Amz-Copy-Source": {"/bucket/src"}}, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)

		resp = serve(t, objectAPI, http.MethodPost, target+"?uploads", nil, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		uploadID, _, _ := strings.Cut(resp.Body[strings.Index(resp.Body, "<UploadId>")+len("<UploadId>"):], "<")
		resp = serve(t, objectAPI, http.MethodPut, target+"?partNumber=1&uploadId="+uploadID, nil, []byte("x"))
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		body := fmt.Sprintf("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part></CompleteMultipartUpload>", resp.Header.Get("ETag"))
		resp = serve(t, objectAPI, http.MethodPost, target+"?uploadId="+uploadID, stale, []byte(body))
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)

		resp = serve(t, objectAPI, http.MethodDelete, target, stale, nil)
		require.Equal(t, http.StatusNoContent, resp.StatusCode, resp.Body)
		require.Equal(t, http.StatusNotFound, serve(t, objectAPI, http.MethodHead, target, nil, nil).StatusCode)
	}

	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket/batch", nil, []byte("hello world")).StatusCode)
	deleteBody := []byte(`<Delete><Object><Key>batch</Key><ETag>"other"</ETag></Object></Delete>`)
	deleteSum := md5.Sum(deleteBody)
	resp := serve(t, objectAPI, http.MethodPost, "/bucket?delete", http.Header{"Content-Md5": {base64.StdEncoding.EncodeToString(deleteSum[:])}}, deleteBody)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<Deleted><Key>batch</Key></Deleted>")
	require.Equal(t, http.StatusNotFound, serve(t, objectAPI, http.MethodHead, "/bucket/batch", nil, nil).StatusCode)
}

// TestNullVersion checks that versionId=null addresses the object's unversioned version.
func TestNullVersion(t *testing.T) {
	objectAPI := fsobjects.New(t.TempDir())
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket", nil, nil).StatusCode)

	data := []byte("hello world")
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket/key", nil, data).StatusCode)

	resp := serve(t, objectAPI, http.MethodGet, "/bucket/key?versionId=null", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, string(data), resp.Body)

	// The null version is the object's latest version after versioning is enabled, and deleting
	// it removes the object.
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket?versioning", nil,
		[]byte(`<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`)).StatusCode)
	require.Equal(t, http.StatusNoContent, serve(t, objectAPI, http.MethodDelete, "/bucket/key?versionId=null", nil, nil).StatusCode)
	require.Equal(t, http.StatusNotFound, serve(t, objectAPI, http.MethodGet, "/bucket/key", nil, nil).StatusCode)

	// A versioned version above the null version doesn't hide it.
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket?versioning", nil,
		[]byte(`<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>`)).StatusCode)
	nullData := []byte("null version")
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket/key2", nil, nullData).StatusCode)
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket?versioning", nil,
		[]byte(`<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`)).StatusCode)
	newData := []byte("newer version")
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket/key2", nil, newData).StatusCode)

	resp = serve(t, objectAPI, http.MethodGet, "/bucket/key2?versionId=null", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, string(nullData), resp.Body)
	resp = serve(t, objectAPI, http.MethodGet, "/bucket/key2", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, string(newData), resp.Body)

	// Deleting the null version leaves the newer version.
	require.Equal(t, http.StatusNoContent, serve(t, objectAPI, http.MethodDelete, "/bucket/key2?versionId=null", nil, nil).StatusCode)
	resp = serve(t, objectAPI, http.MethodGet, "/bucket/key2?versionId=null", nil, nil)
	require.Equal(t, http.StatusNotFound, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<Code>NoSuchVersion</Code>")
	resp = serve(t, objectAPI, http.MethodGet, "/bucket/key2", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, string(newData), resp.Body)

	// A null delete marker below a newer version is addressable too.
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket?versioning", nil,
		[]byte(`<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>`)).StatusCode)
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket/key3", nil, data).StatusCode)
	require.Equal(t, http.StatusNoContent, serve(t, objectAPI, http.MethodDelete, "/bucket/key3", nil, nil).StatusCode)
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket?versioning", nil,
		[]byte(`<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`)).StatusCode)
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket/key3", nil, newData).StatusCode)

	resp = serve(t, objectAPI, http.MethodGet, "/bucket/key3?versionId=null", nil, nil)
	require.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode, resp.Body)
	require.Equal(t, "true", resp.Header.Get("X-Amz-Delete-Marker"))
	require.Equal(t, "null", resp.Header.Get("X-Amz-Version-Id"))

	// Deleting the null delete marker removes only it.
	require.Equal(t, http.StatusNoContent, serve(t, objectAPI, http.MethodDelete, "/bucket/key3?versionId=null", nil, nil).StatusCode)
	resp = serve(t, objectAPI, http.MethodGet, "/bucket/key3", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, string(newData), resp.Body)
	// DeleteObjects addresses the null version by name too. In a bucket that was never versioned,
	// that removes the object.
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/plain", nil, nil).StatusCode)
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/plain/key", nil, data).StatusCode)
	deleteBody := []byte(`<Delete><Object><Key>key</Key><VersionId>null</VersionId></Object></Delete>`)
	deleteSum := md5.Sum(deleteBody)
	resp = serve(t, objectAPI, http.MethodPost, "/plain?delete", http.Header{"Content-Md5": {base64.StdEncoding.EncodeToString(deleteSum[:])}}, deleteBody)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<Deleted><Key>key</Key>")
	require.NotContains(t, resp.Body, "<Error>")
	require.Equal(t, http.StatusNotFound, serve(t, objectAPI, http.MethodHead, "/plain/key", nil, nil).StatusCode)

	// DeleteObjects addresses the null version below a newer version too.
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket?versioning", nil,
		[]byte(`<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>`)).StatusCode)
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket/key4", nil, nullData).StatusCode)
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket?versioning", nil,
		[]byte(`<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`)).StatusCode)
	require.Equal(t, http.StatusOK, serve(t, objectAPI, http.MethodPut, "/bucket/key4", nil, newData).StatusCode)

	versionedDeleteBody := []byte(`<Delete><Object><Key>key4</Key><VersionId>null</VersionId></Object></Delete>`)
	versionedDeleteSum := md5.Sum(versionedDeleteBody)
	resp = serve(t, objectAPI, http.MethodPost, "/bucket?delete", http.Header{"Content-Md5": {base64.StdEncoding.EncodeToString(versionedDeleteSum[:])}}, versionedDeleteBody)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<Deleted><Key>key4</Key><VersionId>null</VersionId></Deleted>")
	require.NotContains(t, resp.Body, "<Error>")
	resp = serve(t, objectAPI, http.MethodGet, "/bucket/key4?versionId=null", nil, nil)
	require.Equal(t, http.StatusNotFound, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<Code>NoSuchVersion</Code>")
	resp = serve(t, objectAPI, http.MethodGet, "/bucket/key4", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, string(newData), resp.Body)
}
