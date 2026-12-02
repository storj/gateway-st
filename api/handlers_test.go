// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package api_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"github.com/zeebo/errs"

	"storj.io/gateway/api"
	"storj.io/gateway/api/apierr"
	"storj.io/gateway/api/objectlayer"
)

const (
	testAccessKeyID     = "access"
	testSecretAccessKey = "secret"
)

type testCredentialsProvider struct{}

func (testCredentialsProvider) Provide(_ context.Context, accessKeyID string) (string, api.AuthData, error) {
	return testSecretAccessKey, api.AuthData{AccessKeyID: accessKeyID}, nil
}

// fakeObjectLayer is an objectlayer.ObjectLayer whose methods panic unless overridden
// by a test. Overridable methods are recorded in calls, and return err instead
// of calling the override when err is set.
type fakeObjectLayer struct {
	objectlayer.ObjectLayer

	err error

	mu    sync.Mutex
	calls []string

	listBuckets             func(ctx context.Context) ([]objectlayer.BucketInfo, error)
	listBucketsWithAttr     func(ctx context.Context) ([]objectlayer.BucketWithAttributionInfo, error)
	listLicenses            func(ctx context.Context, bucket, licenseType string) ([]objectlayer.License, error)
	getBucketLocation       func(ctx context.Context, bucket string) (string, error)
	getObjectInfo           func(ctx context.Context, bucket, object string, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error)
	getObjectNInfo          func(ctx context.Context, bucket, object string, rs *objectlayer.HTTPRangeSpec, h http.Header, lockType objectlayer.LockType, opts objectlayer.ObjectOptions) (*objectlayer.GetObjectReader, error)
	putObject               func(ctx context.Context, bucket, object string, data *objectlayer.PutObjReader, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error)
	copyObject              func(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject string, srcInfo objectlayer.ObjectInfo, srcOpts, dstOpts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error)
	deleteObject            func(ctx context.Context, bucket, object string, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error)
	deleteObjectTags        func(ctx context.Context, bucket, object string, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error)
	deleteObjects           func(ctx context.Context, bucket string, objects []objectlayer.ObjectToDelete, opts objectlayer.ObjectOptions) ([]objectlayer.DeletedObject, []objectlayer.DeleteObjectsError, error)
	copyObjectPart          func(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject, uploadID string, partID int, startOffset, length int64, srcInfo objectlayer.ObjectInfo, srcOpts, dstOpts objectlayer.ObjectOptions) (objectlayer.PartInfo, error)
	newMultipartUpload      func(ctx context.Context, bucket, object string, opts objectlayer.ObjectOptions) (objectlayer.NewMultipartUploadResult, error)
	completeMultipartUpload func(ctx context.Context, bucket, object, uploadID string, parts []objectlayer.CompletePart, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error)
	abortMultipartUpload    func(ctx context.Context, bucket, object, uploadID string, opts objectlayer.ObjectOptions) error
	listObjectParts         func(ctx context.Context, bucket, object, uploadID string, partNumberMarker, maxParts int, opts objectlayer.ObjectOptions) (objectlayer.ListPartsInfo, error)
	listMultipartUploads    func(ctx context.Context, bucket, prefix, keyMarker, uploadIDMarker, delimiter string, maxUploads int) (objectlayer.ListMultipartsInfo, error)
}

func (f *fakeObjectLayer) record(method string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, method)
	return f.err
}

// Calls returns the names of the methods called so far.
func (f *fakeObjectLayer) Calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// storageErrors returns err as miniogw may return it: bare and wrapped.
func storageErrors(err error) map[string]error {
	return map[string]error{"bare": err, "wrapped": errs.Wrap(err)}
}

func (f *fakeObjectLayer) ListBuckets(ctx context.Context) ([]objectlayer.BucketInfo, error) {
	if err := f.record("ListBuckets"); err != nil {
		return nil, err
	}
	return f.listBuckets(ctx)
}

func (f *fakeObjectLayer) ListBucketsWithAttribution(ctx context.Context) ([]objectlayer.BucketWithAttributionInfo, error) {
	if err := f.record("ListBucketsWithAttribution"); err != nil {
		return nil, err
	}
	return f.listBucketsWithAttr(ctx)
}

func (f *fakeObjectLayer) ListLicenses(ctx context.Context, bucket, licenseType string) ([]objectlayer.License, error) {
	if err := f.record("ListLicenses"); err != nil {
		return nil, err
	}
	return f.listLicenses(ctx, bucket, licenseType)
}

func (f *fakeObjectLayer) GetBucketLocation(ctx context.Context, bucket string) (string, error) {
	if err := f.record("GetBucketLocation"); err != nil {
		return "", err
	}
	return f.getBucketLocation(ctx, bucket)
}

func (f *fakeObjectLayer) GetObjectInfo(ctx context.Context, bucket, object string, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
	if err := f.record("GetObjectInfo"); err != nil {
		return objectlayer.ObjectInfo{}, err
	}
	return f.getObjectInfo(ctx, bucket, object, opts)
}

func (f *fakeObjectLayer) GetObjectNInfo(ctx context.Context, bucket, object string, rs *objectlayer.HTTPRangeSpec, h http.Header, lockType objectlayer.LockType, opts objectlayer.ObjectOptions) (*objectlayer.GetObjectReader, error) {
	if err := f.record("GetObjectNInfo"); err != nil {
		return nil, err
	}
	return f.getObjectNInfo(ctx, bucket, object, rs, h, lockType, opts)
}

func (f *fakeObjectLayer) PutObject(ctx context.Context, bucket, object string, data *objectlayer.PutObjReader, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
	if err := f.record("PutObject"); err != nil {
		return objectlayer.ObjectInfo{}, err
	}
	return f.putObject(ctx, bucket, object, data, opts)
}

func (f *fakeObjectLayer) CopyObject(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject string, srcInfo objectlayer.ObjectInfo, srcOpts, dstOpts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
	if err := f.record("CopyObject"); err != nil {
		return objectlayer.ObjectInfo{}, err
	}
	return f.copyObject(ctx, srcBucket, srcObject, dstBucket, dstObject, srcInfo, srcOpts, dstOpts)
}

func (f *fakeObjectLayer) DeleteObject(ctx context.Context, bucket, object string, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
	if err := f.record("DeleteObject"); err != nil {
		return objectlayer.ObjectInfo{}, err
	}
	return f.deleteObject(ctx, bucket, object, opts)
}

func (f *fakeObjectLayer) DeleteObjectTags(ctx context.Context, bucket, object string, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
	if err := f.record("DeleteObjectTags"); err != nil {
		return objectlayer.ObjectInfo{}, err
	}
	return f.deleteObjectTags(ctx, bucket, object, opts)
}

func (f *fakeObjectLayer) DeleteObjects(ctx context.Context, bucket string, objects []objectlayer.ObjectToDelete, opts objectlayer.ObjectOptions) ([]objectlayer.DeletedObject, []objectlayer.DeleteObjectsError, error) {
	if err := f.record("DeleteObjects"); err != nil {
		return nil, nil, err
	}
	return f.deleteObjects(ctx, bucket, objects, opts)
}

func (f *fakeObjectLayer) CopyObjectPart(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject, uploadID string, partID int, startOffset, length int64, srcInfo objectlayer.ObjectInfo, srcOpts, dstOpts objectlayer.ObjectOptions) (objectlayer.PartInfo, error) {
	if err := f.record("CopyObjectPart"); err != nil {
		return objectlayer.PartInfo{}, err
	}
	return f.copyObjectPart(ctx, srcBucket, srcObject, dstBucket, dstObject, uploadID, partID, startOffset, length, srcInfo, srcOpts, dstOpts)
}

func (f *fakeObjectLayer) NewMultipartUpload(ctx context.Context, bucket, object string, opts objectlayer.ObjectOptions) (objectlayer.NewMultipartUploadResult, error) {
	if err := f.record("NewMultipartUpload"); err != nil {
		return objectlayer.NewMultipartUploadResult{}, err
	}
	return f.newMultipartUpload(ctx, bucket, object, opts)
}

func (f *fakeObjectLayer) CompleteMultipartUpload(ctx context.Context, bucket, object, uploadID string, parts []objectlayer.CompletePart, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
	if err := f.record("CompleteMultipartUpload"); err != nil {
		return objectlayer.ObjectInfo{}, err
	}
	return f.completeMultipartUpload(ctx, bucket, object, uploadID, parts, opts)
}

func (f *fakeObjectLayer) AbortMultipartUpload(ctx context.Context, bucket, object, uploadID string, opts objectlayer.ObjectOptions) error {
	if err := f.record("AbortMultipartUpload"); err != nil {
		return err
	}
	return f.abortMultipartUpload(ctx, bucket, object, uploadID, opts)
}

func (f *fakeObjectLayer) ListObjectParts(ctx context.Context, bucket, object, uploadID string, partNumberMarker, maxParts int, opts objectlayer.ObjectOptions) (objectlayer.ListPartsInfo, error) {
	if err := f.record("ListObjectParts"); err != nil {
		return objectlayer.ListPartsInfo{}, err
	}
	return f.listObjectParts(ctx, bucket, object, uploadID, partNumberMarker, maxParts, opts)
}

func (f *fakeObjectLayer) ListMultipartUploads(ctx context.Context, bucket, prefix, keyMarker, uploadIDMarker, delimiter string, maxUploads int) (objectlayer.ListMultipartsInfo, error) {
	if err := f.record("ListMultipartUploads"); err != nil {
		return objectlayer.ListMultipartsInfo{}, err
	}
	return f.listMultipartUploads(ctx, bucket, prefix, keyMarker, uploadIDMarker, delimiter, maxUploads)
}

// convertError returns err like miniogw.ConvertError does for an incomplete read: an
// io.ErrUnexpectedEOF is IncompleteBody, with the error as its cause.
func convertError(err error, bucket, object string) error {
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return objectlayer.IncompleteBody{Bucket: bucket, Object: object, Err: err}
	}
	return err
}

type response struct {
	StatusCode int
	Header     http.Header
	Body       string
	// Close reports whether the server closes the connection after the response. Only serveHTTP
	// sets it.
	Close bool
}

func newTestRouter(objectAPI objectlayer.ObjectLayer) *mux.Router {
	router := mux.NewRouter()
	api.New(objectAPI, testCredentialsProvider{}, api.Config{}).RegisterHandlers(router)
	return router
}

// serve sends a signed request to an API backed by objectAPI and returns the response.
// The request body is an in-memory reader; use serveHTTP where body delivery matters.
func serve(t *testing.T, objectAPI objectlayer.ObjectLayer, method, target string, header http.Header, body []byte) response {
	t.Helper()

	router := newTestRouter(objectAPI)

	req := httptest.NewRequestWithContext(t.Context(), method, target, bytes.NewReader(body))
	maps.Copy(req.Header, header)
	signV4(req, body, time.Now())

	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	// Canonicalize header keys like an HTTP client would. Handlers may set non-canonical keys.
	canonical := make(http.Header, len(rec.Header()))
	for k, v := range rec.Header() {
		canonical[http.CanonicalHeaderKey(k)] = append(canonical[http.CanonicalHeaderKey(k)], v...)
	}

	return response{
		StatusCode: rec.Code,
		Header:     canonical,
		Body:       rec.Body.String(),
	}
}

// serveHTTP is like serve, but sends the request over a real connection to an
// httptest.Server, so the handler reads a production net/http request body.
// To sign a payload other than body, set X-Amz-Content-Sha256 in header.
func serveHTTP(t *testing.T, objectAPI objectlayer.ObjectLayer, method, target string, header http.Header, body []byte) response {
	t.Helper()

	srv := httptest.NewServer(newTestRouter(objectAPI))
	t.Cleanup(srv.Close)

	req, err := http.NewRequestWithContext(t.Context(), method, srv.URL+target, bytes.NewReader(body))
	require.NoError(t, err)
	maps.Copy(req.Header, header)
	signV4(req, body, time.Now())

	resp, err := srv.Client().Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return response{
		StatusCode: resp.StatusCode,
		Header:     resp.Header,
		Body:       string(respBody),
		Close:      resp.Close,
	}
}

// signV4 signs a request with AWS Signature Version 4 using the test credentials, following the
// AWS specification. Every header present on the request is signed. X-Amz-Content-Sha256 is set
// to the hash of body unless the request already has it.
func signV4(req *http.Request, body []byte, now time.Time) {
	const region, service = "us-east-1", "s3"

	amzDate := now.UTC().Format("20060102T150405Z")
	date := amzDate[:8]
	req.Header.Set("X-Amz-Date", amzDate)
	if req.Header.Get("X-Amz-Content-Sha256") == "" {
		req.Header.Set("X-Amz-Content-Sha256", hexSHA256(body))
	}

	headers := map[string]string{"host": req.Host}
	for k, v := range req.Header {
		trimmed := make([]string, len(v))
		for i := range v {
			trimmed[i] = strings.Join(strings.Fields(v[i]), " ")
		}
		headers[strings.ToLower(k)] = strings.Join(trimmed, ",")
	}
	names := slices.Sorted(maps.Keys(headers))
	var canonicalHeaders strings.Builder
	for _, name := range names {
		canonicalHeaders.WriteString(name)
		canonicalHeaders.WriteString(":")
		canonicalHeaders.WriteString(headers[name])
		canonicalHeaders.WriteString("\n")
	}
	signedHeaders := strings.Join(names, ";")

	uriEncode := func(s string) string {
		return strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
	}
	// Parameters are sorted by name, then by value. Like S3, ';' is part of a key or value.
	query, _ := url.ParseQuery(strings.ReplaceAll(req.URL.RawQuery, ";", "%3B"))
	var queryParams []string
	for _, k := range slices.Sorted(maps.Keys(query)) {
		for _, v := range slices.Sorted(slices.Values(query[k])) {
			queryParams = append(queryParams, uriEncode(k)+"="+uriEncode(v))
		}
	}

	canonicalRequest := strings.Join([]string{
		req.Method,
		// S3 decodes the path and encodes everything except unreserved characters and '/' again.
		strings.ReplaceAll(uriEncode(req.URL.Path), "%2F", "/"),
		strings.Join(queryParams, "&"),
		canonicalHeaders.String(),
		signedHeaders,
		req.Header.Get("X-Amz-Content-Sha256"),
	}, "\n")

	scope := date + "/" + region + "/" + service + "/aws4_request"
	signature := signatureV4(amzDate, scope, canonicalRequest)

	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+testAccessKeyID+"/"+scope+
		", SignedHeaders="+signedHeaders+", Signature="+signature)
}

// presignV4 presigns req like an SDK's presigned URL: with AWS Signature Version 4 query
// parameters, using the test credentials, signing only the host header and an unsigned payload.
func presignV4(req *http.Request, now time.Time) {
	amzDate := now.UTC().Format("20060102T150405Z")
	scope := amzDate[:8] + "/us-east-1/s3/aws4_request"

	query := req.URL.Query()
	query.Set("X-Amz-Algorithm", "AWS4-HMAC-SHA256")
	query.Set("X-Amz-Credential", testAccessKeyID+"/"+scope)
	query.Set("X-Amz-Date", amzDate)
	query.Set("X-Amz-Expires", "3600")
	query.Set("X-Amz-SignedHeaders", "host")

	canonicalRequest := strings.Join([]string{
		req.Method,
		req.URL.EscapedPath(),
		strings.ReplaceAll(query.Encode(), "+", "%20"),
		"host:" + req.Host + "\n",
		"host",
		"UNSIGNED-PAYLOAD",
	}, "\n")

	query.Set("X-Amz-Signature", signatureV4(amzDate, scope, canonicalRequest))
	req.URL.RawQuery = query.Encode()
}

// signatureV4 returns the AWS Signature Version 4 signature of canonicalRequest with the test
// secret key.
func signatureV4(amzDate, scope, canonicalRequest string) string {
	stringToSign := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + hexSHA256([]byte(canonicalRequest))

	key := []byte("AWS4" + testSecretAccessKey)
	for part := range strings.SplitSeq(scope, "/") {
		key = hmacSHA256(key, part)
	}
	return hex.EncodeToString(hmacSHA256(key, stringToSign))
}

func hexSHA256(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

func TestSignV4Canonicalization(t *testing.T) {
	objectAPI := singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", Size: 4}, "data")

	// Repeated query parameters, repeated headers and runs of spaces are signed like the
	// specification says, which the verifier accepts.
	resp := serve(t, objectAPI, http.MethodHead, "/bucket/key?x=1&x=2", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp = serve(t, objectAPI, http.MethodHead, "/bucket/key", http.Header{"X-Amz-Meta-A": {"1", "2"}}, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp = serve(t, objectAPI, http.MethodHead, "/bucket/key", http.Header{"X-Amz-Meta-A": {"a  b"}}, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestSignV4QueryOrder(t *testing.T) {
	objectAPI := singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", Size: 4}, "data")

	// Sorting "a-b=1" and "a=2" as strings would put a-b first, but parameters are sorted by name.
	resp := serve(t, objectAPI, http.MethodHead, "/bucket/key?a-b=1&a=2", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestRequestID(t *testing.T) {
	objectAPI := &fakeObjectLayer{
		listBuckets: func(context.Context) ([]objectlayer.BucketInfo, error) {
			return []objectlayer.BucketInfo{{Name: "bucket"}}, nil
		},
	}

	resp := serve(t, objectAPI, http.MethodGet, "/", nil, nil)
	body := resp.Body
	require.Equal(t, http.StatusOK, resp.StatusCode, body)
	require.Contains(t, body, "<Name>bucket</Name>")
	require.NotEmpty(t, resp.Header.Get("X-Amz-Request-Id"))
}

func TestListMultipartUploadsRouting(t *testing.T) {
	objectAPI := &fakeObjectLayer{
		listMultipartUploads: func(_ context.Context, bucket, _, _, _, _ string, _ int) (objectlayer.ListMultipartsInfo, error) {
			return objectlayer.ListMultipartsInfo{
				Uploads: []objectlayer.MultipartInfo{{Bucket: bucket, Object: "key", UploadID: "upload-id"}},
			}, nil
		},
	}

	resp := serve(t, objectAPI, http.MethodGet, "/bucket?uploads", nil, nil)
	body := resp.Body
	require.Equal(t, http.StatusOK, resp.StatusCode, body)
	require.Contains(t, body, "<ListMultipartUploadsResult")
	require.Contains(t, body, "<UploadId>upload-id</UploadId>")
}

func TestErrorResponse(t *testing.T) {
	objectAPI := &fakeObjectLayer{
		listMultipartUploads: func(context.Context, string, string, string, string, string, int) (objectlayer.ListMultipartsInfo, error) {
			return objectlayer.ListMultipartsInfo{}, apierr.CodeAccessDenied
		},
	}

	resp := serve(t, objectAPI, http.MethodGet, "/bucket?uploads", nil, nil)
	require.Equal(t, http.StatusForbidden, resp.StatusCode)

	var errResp struct {
		XMLName    xml.Name `xml:"Error"`
		Code       string
		Message    string
		BucketName string
		Resource   string
		RequestID  string `xml:"RequestId"`
	}
	require.NoError(t, xml.Unmarshal([]byte(resp.Body), &errResp))
	require.Equal(t, "AccessDenied", errResp.Code)
	require.Equal(t, "Access Denied", errResp.Message)
	require.Equal(t, "bucket", errResp.BucketName)
	require.Equal(t, "/bucket", errResp.Resource)
	require.Equal(t, resp.Header.Get("X-Amz-Request-Id"), errResp.RequestID)
	require.NotEmpty(t, errResp.RequestID)

	// Virtual-hosted-style requests take the bucket from the host.
	router := mux.NewRouter()
	api.New(objectAPI, testCredentialsProvider{}, api.Config{Domains: []string{"example.com"}}).RegisterHandlers(router)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://bucket.example.com/key?tagging", nil))
	require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &errResp))
	require.Equal(t, "/bucket/key", errResp.Resource)
}

func TestMalformedAuthorizationHeader(t *testing.T) {
	router := newTestRouter(&fakeObjectLayer{})
	for authorization, code := range map[string]string{
		"AWS HAHAHA":              "InvalidArgument",
		"AWS4-HMAC-SHA256 HAHAHA": "AuthorizationHeaderMalformed",
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/bucket", nil)
		req.Header.Set("Authorization", authorization)
		req.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		require.Equal(t, http.StatusBadRequest, rec.Code, authorization)
		require.Contains(t, rec.Body.String(), "<Code>"+code+"</Code>", authorization)
	}
}

func TestDeleteObjectsErrors(t *testing.T) {
	objectAPI := &fakeObjectLayer{
		deleteObjects: func(_ context.Context, _ string, objects []objectlayer.ObjectToDelete, _ objectlayer.ObjectOptions) ([]objectlayer.DeletedObject, []objectlayer.DeleteObjectsError, error) {
			return nil, []objectlayer.DeleteObjectsError{{ObjectName: objects[0].ObjectName, Error: apierr.CodeAccessDenied}}, nil
		},
	}

	body := []byte(`<Delete><Object><Key>key</Key></Object></Delete>`)
	sum := md5.Sum(body)
	header := http.Header{"Content-Md5": {base64.StdEncoding.EncodeToString(sum[:])}}

	resp := serve(t, objectAPI, http.MethodPost, "/bucket?delete", header, body)
	respBody := resp.Body
	require.Equal(t, http.StatusOK, resp.StatusCode, respBody)
	require.Contains(t, respBody, "<Error><Key>key</Key><Code>AccessDenied</Code><Message>Access Denied</Message></Error>")
}

// singleObjectLayer returns a fake object layer containing a single object.
func singleObjectLayer(objInfo objectlayer.ObjectInfo, data string) *fakeObjectLayer {
	getObjectInfo := func(_ context.Context, bucket, object string, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
		if bucket != objInfo.Bucket || object != objInfo.Name {
			return objectlayer.ObjectInfo{}, apierr.CodeNoSuchKey
		}
		return objInfo, nil
	}
	return &fakeObjectLayer{
		getObjectInfo: getObjectInfo,
		getObjectNInfo: func(ctx context.Context, bucket, object string, rs *objectlayer.HTTPRangeSpec, _ http.Header, _ objectlayer.LockType, opts objectlayer.ObjectOptions) (*objectlayer.GetObjectReader, error) {
			objInfo, err := getObjectInfo(ctx, bucket, object, opts)
			if err != nil {
				return nil, err
			}
			start, length, ok := rs.OffsetLength(objInfo.Size)
			if !ok {
				return nil, apierr.CodeInvalidRange
			}
			return objectlayer.NewGetObjectReader(strings.NewReader(data[start:start+length]), objInfo, opts, func() {})
		},
	}
}

func TestGetAndHeadObject(t *testing.T) {
	modTime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	objInfo := objectlayer.ObjectInfo{
		Bucket:      "bucket",
		Name:        "key",
		ModTime:     modTime,
		Size:        10,
		ETag:        "etag",
		ContentType: "text/plain",
		VersionID:   "version",
		UserTags:    "a=1&b=2",
		UserDefined: map[string]string{
			"Content-Type":            "text/plain",
			"X-Amz-Meta-Foo":          "bar",
			"X-Minio-Internal-Secret": "hidden",
			"X-Amz-Meta-X-Amz-Unencrypted-Content-Length": "1",
			"Content-Range": "bytes 0-2/3",
			"Set-Cookie":    "session=1",
		},
	}
	objectAPI := singleObjectLayer(objInfo, "0123456789")

	lastModified := modTime.Format(http.TimeFormat)
	before := modTime.Add(-time.Hour).Format(http.TimeFormat)
	after := modTime.Add(time.Hour).Format(http.TimeFormat)

	for _, tt := range []struct {
		name      string
		target    string
		header    http.Header
		expStatus int
		expCode   string
		expBody   string
		expHeader map[string]string
	}{
		{
			name:      "entire object",
			target:    "/bucket/key",
			expStatus: http.StatusOK,
			expBody:   "0123456789",
			expHeader: map[string]string{
				"ETag":                    `"etag"`,
				"Last-Modified":           lastModified,
				"Content-Length":          "10",
				"Content-Type":            "text/plain",
				"Accept-Ranges":           "bytes",
				"X-Amz-Version-Id":        "version",
				"X-Amz-Tagging-Count":     "2",
				"X-Amz-Meta-Foo":          "bar",
				"X-Minio-Internal-Secret": "",
				"X-Amz-Meta-X-Amz-Unencrypted-Content-Length": "",
				"Content-Range": "",
				"Set-Cookie":    "",
			},
		},
		{
			name:      "range",
			target:    "/bucket/key",
			header:    http.Header{"Range": {"bytes=2-4"}},
			expStatus: http.StatusPartialContent,
			expBody:   "234",
			expHeader: map[string]string{"Content-Length": "3", "Content-Range": "bytes 2-4/10"},
		},
		{
			name:      "suffix range",
			target:    "/bucket/key",
			header:    http.Header{"Range": {"bytes=-3"}},
			expStatus: http.StatusPartialContent,
			expBody:   "789",
			expHeader: map[string]string{"Content-Range": "bytes 7-9/10"},
		},
		{
			name:      "range past end is truncated",
			target:    "/bucket/key",
			header:    http.Header{"Range": {"bytes=8-100"}},
			expStatus: http.StatusPartialContent,
			expBody:   "89",
			expHeader: map[string]string{"Content-Range": "bytes 8-9/10"},
		},
		{
			name:      "unsatisfiable range",
			target:    "/bucket/key",
			header:    http.Header{"Range": {"bytes=10-"}},
			expStatus: http.StatusRequestedRangeNotSatisfiable,
			expCode:   "InvalidRange",
		},
		{
			name:      "unsatisfiable range with if-range mismatch",
			target:    "/bucket/key",
			header:    http.Header{"Range": {"bytes=10-"}, "If-Range": {`"other"`}},
			expStatus: http.StatusOK,
			expBody:   "0123456789",
			expHeader: map[string]string{"Content-Length": "10", "Content-Range": ""},
		},
		{
			name:      "unsatisfiable range with if-range match",
			target:    "/bucket/key",
			header:    http.Header{"Range": {"bytes=10-"}, "If-Range": {`"etag"`}},
			expStatus: http.StatusRequestedRangeNotSatisfiable,
			expCode:   "InvalidRange",
		},
		{
			name:      "range with first after last is ignored",
			target:    "/bucket/key",
			header:    http.Header{"Range": {"bytes=5-1"}},
			expStatus: http.StatusOK,
			expBody:   "0123456789",
			expHeader: map[string]string{"Content-Range": ""},
		},
		{
			name:      "zero suffix range",
			target:    "/bucket/key",
			header:    http.Header{"Range": {"bytes=-0"}},
			expStatus: http.StatusRequestedRangeNotSatisfiable,
			expCode:   "InvalidRange",
		},
		{
			name:      "if-range etag match",
			target:    "/bucket/key",
			header:    http.Header{"Range": {"bytes=2-4"}, "If-Range": {`"etag"`}},
			expStatus: http.StatusPartialContent,
			expBody:   "234",
			expHeader: map[string]string{"Content-Range": "bytes 2-4/10"},
		},
		{
			name:      "if-range etag mismatch",
			target:    "/bucket/key",
			header:    http.Header{"Range": {"bytes=2-4"}, "If-Range": {`"other"`}},
			expStatus: http.StatusOK,
			expBody:   "0123456789",
			expHeader: map[string]string{"Content-Length": "10", "Content-Range": ""},
		},
		{
			name:      "if-range weak etag",
			target:    "/bucket/key",
			header:    http.Header{"Range": {"bytes=2-4"}, "If-Range": {`W/"etag"`}},
			expStatus: http.StatusPartialContent,
			expBody:   "234",
		},
		{
			name:      "if-range date match",
			target:    "/bucket/key",
			header:    http.Header{"Range": {"bytes=2-4"}, "If-Range": {lastModified}},
			expStatus: http.StatusPartialContent,
			expBody:   "234",
		},
		{
			name:      "if-range date mismatch",
			target:    "/bucket/key",
			header:    http.Header{"Range": {"bytes=2-4"}, "If-Range": {before}},
			expStatus: http.StatusOK,
			expBody:   "0123456789",
		},
		{
			name:      "malformed range is ignored",
			target:    "/bucket/key",
			header:    http.Header{"Range": {"bytes=a-b"}},
			expStatus: http.StatusOK,
			expBody:   "0123456789",
		},
		{
			name:      "range with part number",
			target:    "/bucket/key?partNumber=1",
			header:    http.Header{"Range": {"bytes=0-1"}},
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidRequest",
		},
		{
			name:      "range with nonexistent part number",
			target:    "/bucket/key?partNumber=2",
			header:    http.Header{"Range": {"bytes=0-1"}},
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidRequest",
		},
		{
			name:      "first part",
			target:    "/bucket/key?partNumber=1",
			expStatus: http.StatusPartialContent,
			expBody:   "0123456789",
			expHeader: map[string]string{
				"Content-Range":        "bytes 0-9/10",
				"Content-Length":       "10",
				"X-Amz-Mp-Parts-Count": "",
			},
		},
		{
			name:      "nonexistent part",
			target:    "/bucket/key?partNumber=2",
			expStatus: http.StatusRequestedRangeNotSatisfiable,
			expCode:   "InvalidPartNumber",
		},
		{
			name:      "invalid part number",
			target:    "/bucket/key?partNumber=0",
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidArgument",
			expBody:   "<ArgumentName>partNumber</ArgumentName><ArgumentValue>0</ArgumentValue>",
		},
		{
			name:      "nonexistent key",
			target:    "/bucket/missing",
			expStatus: http.StatusNotFound,
			expCode:   "NoSuchKey",
		},
		{
			name:      "if-match mismatch",
			target:    "/bucket/key",
			header:    http.Header{"If-Match": {`"other"`}},
			expStatus: http.StatusPreconditionFailed,
			expCode:   "PreconditionFailed",
			expBody:   "<Condition>If-Match</Condition>",
			// Unlike with 304, S3 sends neither.
			expHeader: map[string]string{"ETag": "", "Last-Modified": ""},
		},
		{
			name:      "if-match match",
			target:    "/bucket/key",
			header:    http.Header{"If-Match": {`"etag"`}},
			expStatus: http.StatusOK,
			expBody:   "0123456789",
		},
		{
			name:      "if-none-match match",
			target:    "/bucket/key",
			header:    http.Header{"If-None-Match": {"etag"}},
			expStatus: http.StatusNotModified,
			expHeader: map[string]string{"ETag": `"etag"`, "Last-Modified": lastModified},
		},
		{
			name:      "if-modified-since not modified",
			target:    "/bucket/key",
			header:    http.Header{"If-Modified-Since": {after}},
			expStatus: http.StatusNotModified,
		},
		{
			name:      "if-modified-since modified",
			target:    "/bucket/key",
			header:    http.Header{"If-Modified-Since": {before}},
			expStatus: http.StatusOK,
			expBody:   "0123456789",
		},
		{
			name:      "if-modified-since one second before",
			target:    "/bucket/key",
			header:    http.Header{"If-Modified-Since": {modTime.Add(-time.Second).Format(http.TimeFormat)}},
			expStatus: http.StatusOK,
			expBody:   "0123456789",
		},
		{
			name:      "if-modified-since equal",
			target:    "/bucket/key",
			header:    http.Header{"If-Modified-Since": {lastModified}},
			expStatus: http.StatusNotModified,
		},
		{
			name:      "if-unmodified-since one second before",
			target:    "/bucket/key",
			header:    http.Header{"If-Unmodified-Since": {modTime.Add(-time.Second).Format(http.TimeFormat)}},
			expStatus: http.StatusPreconditionFailed,
			expCode:   "PreconditionFailed",
		},
		{
			name:      "if-modified-since not modified, RFC 850",
			target:    "/bucket/key",
			header:    http.Header{"If-Modified-Since": {modTime.Add(time.Hour).Format(time.RFC850)}},
			expStatus: http.StatusNotModified,
		},
		{
			// A two-digit day avoids asctime's double space, which the test signer normalizes.
			name:      "if-modified-since not modified, asctime",
			target:    "/bucket/key",
			header:    http.Header{"If-Modified-Since": {modTime.AddDate(0, 0, 10).Format(time.ANSIC)}},
			expStatus: http.StatusNotModified,
		},
		{
			name:      "if-unmodified-since modified",
			target:    "/bucket/key",
			header:    http.Header{"If-Unmodified-Since": {before}},
			expStatus: http.StatusPreconditionFailed,
			expCode:   "PreconditionFailed",
			expBody:   "<Condition>If-Unmodified-Since</Condition>",
		},
		{
			name:      "response header overrides",
			target:    "/bucket/key?response-content-type=application%2Fjson&response-cache-control=no-cache",
			expStatus: http.StatusOK,
			expBody:   "0123456789",
			expHeader: map[string]string{"Content-Type": "application/json", "Cache-Control": "no-cache"},
		},
		{
			name:      "response header overrides are case-sensitive",
			target:    "/bucket/key?Response-Content-Type=application%2Fjson",
			expStatus: http.StatusOK,
			expBody:   "0123456789",
			expHeader: map[string]string{"Content-Type": "text/plain"},
		},
		{
			name:      "encryption requested",
			target:    "/bucket/key",
			header:    http.Header{"X-Amz-Server-Side-Encryption": {"AES256"}},
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidArgument",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			check := func(t *testing.T, resp response) {
				require.Equal(t, tt.expStatus, resp.StatusCode)
				for k, v := range tt.expHeader {
					require.Equal(t, v, resp.Header.Get(k), k)
				}
			}

			t.Run("GET", func(t *testing.T) {
				resp := serve(t, objectAPI, http.MethodGet, tt.target, tt.header, nil)
				body := resp.Body
				check(t, resp)
				if tt.expCode != "" {
					require.Contains(t, body, "<Code>"+tt.expCode+"</Code>")
					require.Contains(t, body, tt.expBody)
				} else {
					require.Equal(t, tt.expBody, body)
				}
			})

			t.Run("HEAD", func(t *testing.T) {
				resp := serve(t, objectAPI, http.MethodHead, tt.target, tt.header, nil)
				check(t, resp)
				require.Empty(t, resp.Body)
			})
		})
	}
}

// TestConditionalReadsLikeS3 checks the conditional GETs and HEADs that S3 answered differently
// from net/http: the dates that S3 parses or ignores, how it matches ETags, and If-Range.
func TestConditionalReadsLikeS3(t *testing.T) {
	// A Friday.
	modTime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	objectAPI := singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", ModTime: modTime, Size: 10, ETag: "etag"}, "0123456789")

	// If-Modified-Since a second after the modification time is 304 if the date is parsed, and
	// If-Unmodified-Since an hour before it is 412.
	after, before := modTime.Add(time.Second), modTime.Add(-time.Hour)
	in := func(t time.Time, hours int) time.Time { return t.In(time.FixedZone("", hours*3600)) }

	for _, tt := range []struct {
		name   string
		format func(time.Time) string
		parsed bool
	}{
		{"RFC 1123", func(t time.Time) string { return t.Format(http.TimeFormat) }, true},
		{"numeric zone", func(t time.Time) string { return t.Format("Mon, 02 Jan 2006 15:04:05 -0700") }, true},
		{"numeric zone +1300", func(t time.Time) string { return in(t, 13).Format("Mon, 02 Jan 2006 15:04:05 -0700") }, true},
		{"UTC", func(t time.Time) string { return t.Format("Mon, 02 Jan 2006 15:04:05 UTC") }, true},

		// S3 parses zone names and zones like GMT+01:00, which are ignored instead, like awsig
		// ignores them in the requests' own Date headers.
		{"PST", func(t time.Time) string { return in(t, -8).Format("Mon, 02 Jan 2006 15:04:05 PST") }, false},
		{"CET", func(t time.Time) string { return in(t, 1).Format("Mon, 02 Jan 2006 15:04:05 CET") }, false},
		{"GMT+01:00", func(t time.Time) string { return in(t, 1).Format("Mon, 02 Jan 2006 15:04:05 GMT-07:00") }, false},

		{"lowercase", func(t time.Time) string { return strings.ToLower(t.Format(http.TimeFormat)) }, true},
		{"full weekday and month", func(t time.Time) string { return t.Format("Monday, 02 January 2006 15:04:05 GMT") }, true},
		{"wrong weekday", func(t time.Time) string { return "Wed" + t.Format(", 02 Jan 2006 15:04:05 GMT") }, true},
		{"one-digit day", func(t time.Time) string { return t.Format("Mon, 2 Jan 2006 15:04:05 GMT") }, true},
		{"RFC 850", func(t time.Time) string { return t.Format(time.RFC850) }, true},
		{"RFC 850 four-digit year", func(t time.Time) string { return t.Format("Monday, 02-Jan-2006 15:04:05 GMT") }, true},
		{"ISO 8601", func(t time.Time) string { return t.Format("2006-01-02T15:04:05Z") }, false},
		{"no weekday", func(t time.Time) string { return t.Format("02 Jan 2006 15:04:05 GMT") }, false},
		{"two-digit year", func(t time.Time) string { return t.Format("Mon, 02 Jan 06 15:04:05 GMT") }, false},
		{"fractional seconds", func(t time.Time) string { return t.Format("Mon, 02 Jan 2006 15:04:05.000 GMT") }, false},
		{"zone Z", func(t time.Time) string { return t.Format("Mon, 02 Jan 2006 15:04:05 Z") }, false},
		{"zone UT", func(t time.Time) string { return t.Format("Mon, 02 Jan 2006 15:04:05 UT") }, false},
		{"zone +01:00", func(t time.Time) string { return in(t, 1).Format("Mon, 02 Jan 2006 15:04:05 -07:00") }, false},
		{"no zone", func(t time.Time) string { return t.Format("Mon, 02 Jan 2006 15:04:05") }, false},

		// S3 accepts several spaces between most fields, but not after the day, or after an asctime
		// weekday.
		{"two spaces after comma", func(t time.Time) string { return t.Format("Mon,  02 Jan 2006 15:04:05 GMT") }, true},
		{"one-digit day, two spaces after comma", func(t time.Time) string { return t.Format("Mon,  2 Jan 2006 15:04:05 GMT") }, true},
		{"two spaces after month", func(t time.Time) string { return t.Format("Mon, 02 Jan  2006 15:04:05 GMT") }, true},
		{"spaces everywhere but after day", func(t time.Time) string { return t.Format("Mon,   02 Jan  2006  15:04:05   GMT") }, true},
		{"two spaces before numeric zone", func(t time.Time) string { return t.Format("Mon, 02 Jan 2006 15:04:05  -0700") }, true},
		{"RFC 850, spaces", func(t time.Time) string { return t.Format("Monday,  02-Jan-06  15:04:05  GMT") }, true},
		{"two spaces after day", func(t time.Time) string { return t.Format("Mon, 02  Jan 2006 15:04:05 GMT") }, false},
		{"no space after comma", func(t time.Time) string { return t.Format("Mon,02 Jan 2006 15:04:05 GMT") }, false},
		{"tab after comma", func(t time.Time) string { return t.Format("Mon,\t02 Jan 2006 15:04:05 GMT") }, false},
		{"space and dash around month", func(t time.Time) string { return t.Format("Mon, 02 Jan-2006 15:04:05 GMT") }, false},
		{"dashes, four-digit year", func(t time.Time) string { return t.Format("Mon, 02-Jan-2006 15:04:05 GMT") }, true},

		{"asctime", func(t time.Time) string { return t.Format(time.ANSIC) }, true},
		{"asctime, zero-padded day", func(t time.Time) string { return t.Format("Mon Jan 02 15:04:05 2006") }, true},
		{"asctime, full names", func(t time.Time) string { return t.Format("Monday January _2 15:04:05 2006") }, true},
		{"asctime, lowercase", func(t time.Time) string { return strings.ToLower(t.Format(time.ANSIC)) }, true},
		{"asctime, spaces after month, day and time", func(t time.Time) string { return t.Format("Mon Jan  02  15:04:05  2006") }, true},
		{"asctime, two spaces after weekday", func(t time.Time) string { return t.Format("Mon  Jan _2 15:04:05 2006") }, false},
		{"asctime, zone", func(t time.Time) string { return t.Format("Mon Jan _2 15:04:05 2006 GMT") }, false},
		{"asctime, fractional seconds", func(t time.Time) string { return t.Format("Mon Jan _2 15:04:05.000 2006") }, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for _, method := range []string{http.MethodGet, http.MethodHead} {
				ims := serve(t, objectAPI, method, "/bucket/key", http.Header{"If-Modified-Since": {tt.format(after)}}, nil)
				ius := serve(t, objectAPI, method, "/bucket/key", http.Header{"If-Unmodified-Since": {tt.format(before)}}, nil)
				if tt.parsed {
					require.Equal(t, http.StatusNotModified, ims.StatusCode, method+" "+tt.format(after))
					require.Equal(t, http.StatusPreconditionFailed, ius.StatusCode, method+" "+tt.format(before))
				} else {
					require.Equal(t, http.StatusOK, ims.StatusCode, method+" "+tt.format(after))
					require.Equal(t, http.StatusOK, ius.StatusCode, method+" "+tt.format(before))
				}
			}
		})
	}

	for _, tt := range []struct {
		name      string
		header    http.Header
		expStatus int
	}{
		{"If-Match quoted *", http.Header{"If-Match": {`"*"`}}, http.StatusOK},
		{"If-Match W/*", http.Header{"If-Match": {"W/*"}}, http.StatusPreconditionFailed},
		{"If-None-Match quoted *", http.Header{"If-None-Match": {`"*"`}}, http.StatusNotModified},
		{"If-None-Match other, quoted *", http.Header{"If-None-Match": {`"other", "*"`}}, http.StatusNotModified},

		// S3 splits the value at commas and whitespace, and then at double quotes, and matches any
		// piece that is * or the ETag.
		{"If-Match W/ quoted *", http.Header{"If-Match": {`W/"*"`}}, http.StatusOK},
		{"If-Match lowercase w/", http.Header{"If-Match": {`w/"etag"`}}, http.StatusOK},
		{"If-Match W/ space", http.Header{"If-Match": {`W/ "etag"`}}, http.StatusOK},
		{"If-Match space separated", http.Header{"If-Match": {`"other" "etag"`}}, http.StatusOK},
		{"If-Match tab separated", http.Header{"If-Match": {"*\t\"other\""}}, http.StatusOK},
		{"If-Match * space *", http.Header{"If-Match": {"* *"}}, http.StatusOK},
		{"If-Match semicolon separated", http.Header{"If-Match": {`"other";"etag"`}}, http.StatusOK},
		{"If-Match junk around quotes", http.Header{"If-Match": {`abc"etag"def`}}, http.StatusOK},
		{"If-Match unterminated", http.Header{"If-Match": {`"etag`}}, http.StatusOK},
		{"If-Match unquoted", http.Header{"If-Match": {"etag"}}, http.StatusOK},
		{"If-Match * then quoted", http.Header{"If-Match": {`*"other"`}}, http.StatusOK},
		{"If-Match embedded", http.Header{"If-Match": {`"xxetagyy"`}}, http.StatusPreconditionFailed},
		{"If-Match W/ unquoted", http.Header{"If-Match": {"W/etag"}}, http.StatusPreconditionFailed},
		{"If-Match * semicolon", http.Header{"If-Match": {"*;"}}, http.StatusPreconditionFailed},
		{"If-Match **", http.Header{"If-Match": {"**"}}, http.StatusPreconditionFailed},
		{"If-Match quoted *x", http.Header{"If-Match": {`"*x"`}}, http.StatusPreconditionFailed},
		{"If-Match upper", http.Header{"If-Match": {`"ETAG"`}}, http.StatusPreconditionFailed},
		{"If-None-Match W/ quoted *", http.Header{"If-None-Match": {`W/"*"`}}, http.StatusNotModified},
		{"If-None-Match embedded", http.Header{"If-None-Match": {`"xxetagyy"`}}, http.StatusOK},

		{"If-Range after", http.Header{"Range": {"bytes=0-0"}, "If-Range": {after.Format(http.TimeFormat)}}, http.StatusPartialContent},
		{"If-Range after, numeric zone", http.Header{"Range": {"bytes=0-0"}, "If-Range": {after.Format("Mon, 02 Jan 2006 15:04:05 -0700")}}, http.StatusPartialContent},
		{"If-Range before", http.Header{"Range": {"bytes=0-0"}, "If-Range": {modTime.Add(-time.Second).Format(http.TimeFormat)}}, http.StatusOK},
		{"If-Range in the future", http.Header{"Range": {"bytes=0-0"}, "If-Range": {time.Now().Add(time.Hour).UTC().Format(http.TimeFormat)}}, http.StatusOK},
		{"If-Range quoted *", http.Header{"Range": {"bytes=0-0"}, "If-Range": {`"*"`}}, http.StatusPartialContent},
		{"If-Range *", http.Header{"Range": {"bytes=0-0"}, "If-Range": {"*"}}, http.StatusOK},

		// A value that starts with a double quote or W/ is matched like If-Match, and any other
		// value is parsed as a date.
		{"If-Range weak", http.Header{"Range": {"bytes=0-0"}, "If-Range": {`W/"etag"`}}, http.StatusPartialContent},
		{"If-Range W/ quoted *", http.Header{"Range": {"bytes=0-0"}, "If-Range": {`W/"*"`}}, http.StatusPartialContent},
		{"If-Range W/ space", http.Header{"Range": {"bytes=0-0"}, "If-Range": {`W/ "etag"`}}, http.StatusPartialContent},
		{"If-Range other, etag", http.Header{"Range": {"bytes=0-0"}, "If-Range": {`"other", "etag"`}}, http.StatusPartialContent},
		{"If-Range other, *", http.Header{"Range": {"bytes=0-0"}, "If-Range": {`"other", *`}}, http.StatusPartialContent},
		{"If-Range quoted *, date", http.Header{"Range": {"bytes=0-0"}, "If-Range": {`"*", ` + after.Format(http.TimeFormat)}}, http.StatusPartialContent},
		{"If-Range other, other2", http.Header{"Range": {"bytes=0-0"}, "If-Range": {`"other", "other2"`}}, http.StatusOK},
		{"If-Range W/*", http.Header{"Range": {"bytes=0-0"}, "If-Range": {"W/*"}}, http.StatusOK},
		{"If-Range W/other", http.Header{"Range": {"bytes=0-0"}, "If-Range": {`W/"other"`}}, http.StatusOK},
		{"If-Range lowercase w/", http.Header{"Range": {"bytes=0-0"}, "If-Range": {`w/"etag"`}}, http.StatusOK},
		{"If-Range unquoted", http.Header{"Range": {"bytes=0-0"}, "If-Range": {"etag"}}, http.StatusOK},
		{"If-Range junk then quoted", http.Header{"Range": {"bytes=0-0"}, "If-Range": {`abc"etag"`}}, http.StatusOK},
		{"If-Range date, junk", http.Header{"Range": {"bytes=0-0"}, "If-Range": {after.Format(http.TimeFormat) + ", junk"}}, http.StatusOK},

		// The first of repeated lines decides how they are read: ETags are matched in all the
		// lines, but only the first date is parsed.
		{"If-Range lines other, etag", http.Header{"Range": {"bytes=0-0"}, "If-Range": {`"other"`, `"etag"`}}, http.StatusPartialContent},
		{"If-Range lines other, date", http.Header{"Range": {"bytes=0-0"}, "If-Range": {`"other"`, after.Format(http.TimeFormat)}}, http.StatusOK},
		{"If-Range lines date, junk", http.Header{"Range": {"bytes=0-0"}, "If-Range": {after.Format(http.TimeFormat), "junk"}}, http.StatusPartialContent},
		{"If-Range lines date, other", http.Header{"Range": {"bytes=0-0"}, "If-Range": {after.Format(http.TimeFormat), `"other"`}}, http.StatusPartialContent},
		{"If-Range lines junk, date", http.Header{"Range": {"bytes=0-0"}, "If-Range": {"junk", after.Format(http.TimeFormat)}}, http.StatusOK},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for _, method := range []string{http.MethodGet, http.MethodHead} {
				require.Equal(t, tt.expStatus, serve(t, objectAPI, method, "/bucket/key", tt.header, nil).StatusCode, method)
			}
		})
	}
}

func TestGetObjectUnsatisfiableRange(t *testing.T) {
	objInfo := objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", Size: 10}
	// The object layer ignores the range, so the handler has to reject it.
	objectAPI := &fakeObjectLayer{
		getObjectNInfo: func(_ context.Context, _, _ string, _ *objectlayer.HTTPRangeSpec, _ http.Header, _ objectlayer.LockType, opts objectlayer.ObjectOptions) (*objectlayer.GetObjectReader, error) {
			return objectlayer.NewGetObjectReader(strings.NewReader("0123456789"), objInfo, opts, func() {})
		},
	}

	resp := serve(t, objectAPI, http.MethodGet, "/bucket/key", http.Header{"Range": {"bytes=10-"}}, nil)
	require.Equal(t, http.StatusRequestedRangeNotSatisfiable, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<Code>InvalidRange</Code>")
	require.Contains(t, resp.Body, "<ActualObjectSize>10</ActualObjectSize><RangeRequested>bytes=10-</RangeRequested>")
}

func TestGetObjectIfRangeRetryOfReplacedObject(t *testing.T) {
	modTime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	// The object is replaced by a larger one with the same modification time between the
	// downloads, so the range becomes satisfiable.
	var downloads int
	objectAPI := &fakeObjectLayer{
		getObjectNInfo: func(_ context.Context, _, _ string, rs *objectlayer.HTTPRangeSpec, _ http.Header, _ objectlayer.LockType, opts objectlayer.ObjectOptions) (*objectlayer.GetObjectReader, error) {
			downloads++
			if downloads == 1 {
				return nil, apierr.CodeInvalidRange
			}
			require.Nil(t, rs)
			objInfo := objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", Size: 20, ModTime: modTime}
			return objectlayer.NewGetObjectReader(strings.NewReader("01234567890123456789"), objInfo, opts, func() {})
		},
	}

	header := http.Header{"Range": {"bytes=10-"}, "If-Range": {modTime.Format(http.TimeFormat)}}
	resp := serve(t, objectAPI, http.MethodGet, "/bucket/key", header, nil)
	require.Equal(t, http.StatusRequestedRangeNotSatisfiable, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<Code>InvalidRange</Code>")
	require.Empty(t, resp.Header.Get("Content-Range"))
}

func TestHeadObjectUnsatisfiableRange(t *testing.T) {
	objectAPI := singleObjectLayer(objectlayer.ObjectInfo{
		Bucket:      "bucket",
		Name:        "key",
		Size:        10,
		ETag:        "etag",
		Expires:     time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		UserDefined: map[string]string{"Content-Disposition": "attachment", "X-Amz-Meta-A": "1"},
	}, "0123456789")

	resp := serveHTTP(t, objectAPI, http.MethodHead, "/bucket/key", http.Header{"Range": {"bytes=10-"}}, nil)
	require.Equal(t, http.StatusRequestedRangeNotSatisfiable, resp.StatusCode, resp.Body)
	for _, k := range []string{"ETag", "Expires", "Content-Disposition", "X-Amz-Meta-A", "Last-Modified"} {
		require.Empty(t, resp.Header.Get(k), k)
	}
}

func TestGetObjectFirstReadFailure(t *testing.T) {
	objInfo := objectlayer.ObjectInfo{
		Bucket:          "bucket",
		Name:            "key",
		Size:            10,
		ETag:            "etag",
		ContentEncoding: "gzip",
		UserDefined:     map[string]string{"X-Amz-Meta-A": "1"},
	}
	objectAPI := &fakeObjectLayer{
		getObjectNInfo: func(_ context.Context, _, _ string, _ *objectlayer.HTTPRangeSpec, _ http.Header, _ objectlayer.LockType, opts objectlayer.ObjectOptions) (*objectlayer.GetObjectReader, error) {
			return objectlayer.NewGetObjectReader(iotest.ErrReader(errors.New("read failed")), objInfo, opts, func() {})
		},
	}

	for name, header := range map[string]http.Header{
		"unranged": nil,
		"ranged":   {"Range": {"bytes=0-4"}},
	} {
		t.Run(name, func(t *testing.T) {
			resp := serve(t, objectAPI, http.MethodGet, "/bucket/key", header, nil)
			require.Equal(t, http.StatusInternalServerError, resp.StatusCode, resp.Body)
			require.Contains(t, resp.Body, "<Code>InternalError</Code>")
			for _, k := range []string{"Content-Encoding", "Content-Range", "ETag", "X-Amz-Meta-A"} {
				require.Empty(t, resp.Header.Get(k), k)
			}
		})
	}
}

func TestGetEmptyObject(t *testing.T) {
	objInfo := objectlayer.ObjectInfo{
		Bucket:      "bucket",
		Name:        "key",
		ETag:        "etag",
		ContentType: "text/plain",
		VersionID:   "version",
		UserDefined: map[string]string{"X-Amz-Meta-A": "1"},
	}
	objectAPI := singleObjectLayer(objInfo, "")

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			resp := serve(t, objectAPI, method, "/bucket/key", nil, nil)
			require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
			require.Empty(t, resp.Body)
			for k, v := range map[string]string{
				"ETag":             `"etag"`,
				"Content-Type":     "text/plain",
				"Content-Length":   "0",
				"X-Amz-Version-Id": "version",
				"X-Amz-Meta-A":     "1",
				// The object has no modification time.
				"Last-Modified": "",
			} {
				require.Equal(t, v, resp.Header.Get(k), k)
			}
		})
	}
}

func TestGetPartNumber(t *testing.T) {
	for _, tt := range []struct {
		name      string
		data      string
		expStatus int
		expRange  string
	}{
		// The object layer doesn't report parts, so part 1 is the entire object, even if it was
		// uploaded in several parts, and no parts count is made up.
		{name: "multipart object", data: "0123456789", expStatus: http.StatusPartialContent, expRange: "bytes 0-9/10"},
		{name: "empty object", data: "", expStatus: http.StatusOK},
	} {
		t.Run(tt.name, func(t *testing.T) {
			objectAPI := singleObjectLayer(objectlayer.ObjectInfo{
				Bucket: "bucket",
				Name:   "key",
				Size:   int64(len(tt.data)),
				ETag:   "0123456789abcdef0123456789abcdef-3",
			}, tt.data)

			for _, method := range []string{http.MethodGet, http.MethodHead} {
				t.Run(method, func(t *testing.T) {
					resp := serveHTTP(t, objectAPI, method, "/bucket/key?partNumber=1", nil, nil)
					require.Equal(t, tt.expStatus, resp.StatusCode, resp.Body)
					require.Equal(t, tt.expRange, resp.Header.Get("Content-Range"))
					require.Equal(t, strconv.Itoa(len(tt.data)), resp.Header.Get("Content-Length"))
					require.Empty(t, resp.Header.Get("X-Amz-Mp-Parts-Count"))
					if method == http.MethodGet {
						require.Equal(t, tt.data, resp.Body)
					}
				})
			}
		})
	}
}

func TestGetInvalidPartNumber(t *testing.T) {
	// Without a modification time the conditional headers are ignored, but the part number isn't.
	objectAPI := singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", Size: 4}, "data")

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			resp := serveHTTP(t, objectAPI, method, "/bucket/key?partNumber=2", nil, nil)
			require.Equal(t, http.StatusRequestedRangeNotSatisfiable, resp.StatusCode, resp.Body)
		})
	}
}

func TestObjectMetadataHeaders(t *testing.T) {
	objInfo := objectlayer.ObjectInfo{
		Bucket:  "bucket",
		Name:    "key",
		Size:    4,
		Expires: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		UserDefined: map[string]string{
			"Expires":                 "garbage",
			"Set-Cookie":              "session=1",
			"s3:etag":                 "etag",
			"s3:tags":                 "a=1&b=2",
			"X-Minio-Internal-Secret": "hidden",
			"X-Amz-Meta-A":            "1",
			"X-Amz-Meta-Utf8":         "héllo",
			"X-Amz-Meta-Control":      "a\x01b",
			"X-Amz-Meta-Long":         "\x01" + strings.Repeat("é", 60),
			"Cache-Control":           "no-cache",
			"x-amz-object-lock-mode":  "GOVERNANCE",
			"X-Amz-Storage-Class":     "STANDARD_IA",
		},
	}
	objectAPI := singleObjectLayer(objInfo, "data")

	check := func(t *testing.T, resp response) {
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		for k, v := range map[string]string{
			"X-Amz-Meta-A":       "1",
			"X-Amz-Meta-Utf8":    "héllo",
			"X-Amz-Meta-Control": "=?UTF-8?B?YQFi?=",
			// A long value is a single encoded word.
			"X-Amz-Meta-Long":         "=?UTF-8?B?" + base64.StdEncoding.EncodeToString([]byte("\x01"+strings.Repeat("é", 60))) + "?=",
			"X-Amz-Tagging-Count":     "2",
			"Cache-Control":           "no-cache",
			"Expires":                 "Fri, 02 Jan 2026 03:04:05 GMT",
			"X-Amz-Object-Lock-Mode":  "GOVERNANCE",
			"X-Amz-Storage-Class":     "STANDARD_IA",
			"Content-Type":            "binary/octet-stream",
			"Set-Cookie":              "",
			"X-Minio-Internal-Secret": "",
		} {
			require.Equal(t, v, resp.Header.Get(k), k)
		}
	}

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			// A recorder sees header names that net/http would not send.
			resp := serve(t, objectAPI, method, "/bucket/key", nil, nil)
			check(t, resp)
			for k := range resp.Header {
				require.NotContains(t, k, ":", k)
			}
		})
	}
}

func TestDeleteObject(t *testing.T) {
	const versionID = "00000000000000000000000000000001"

	var gotOpts objectlayer.ObjectOptions
	objectAPI := &fakeObjectLayer{
		deleteObject: func(_ context.Context, bucket, object string, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
			gotOpts = opts
			switch object {
			case "key":
				return objectlayer.ObjectInfo{Bucket: bucket, Name: object, VersionID: "marker", DeleteMarker: true}, nil
			case "missing":
				return objectlayer.ObjectInfo{}, apierr.CodeNoSuchKey
			default:
				return objectlayer.ObjectInfo{}, apierr.CodeAccessDenied
			}
		},
	}

	t.Run("delete marker", func(t *testing.T) {
		resp := serve(t, objectAPI, http.MethodDelete, "/bucket/key?versionId="+versionID,
			http.Header{"X-Amz-Bypass-Governance-Retention": {"true"}}, nil)
		require.Equal(t, http.StatusNoContent, resp.StatusCode, resp.Body)
		require.Equal(t, "marker", resp.Header.Get("X-Amz-Version-Id"))
		require.Equal(t, "true", resp.Header.Get("X-Amz-Delete-Marker"))
		require.Equal(t, versionID, gotOpts.VersionID)
		require.True(t, gotOpts.BypassGovernanceRetention)
	})

	t.Run("nonexistent key", func(t *testing.T) {
		resp := serve(t, objectAPI, http.MethodDelete, "/bucket/missing", nil, nil)
		require.Equal(t, http.StatusNoContent, resp.StatusCode, resp.Body)
		require.Empty(t, resp.Header.Get("X-Amz-Version-Id"))
	})

	t.Run("error", func(t *testing.T) {
		resp := serve(t, objectAPI, http.MethodDelete, "/bucket/other", nil, nil)
		require.Equal(t, http.StatusForbidden, resp.StatusCode)
		require.Contains(t, resp.Body, "<Code>AccessDenied</Code>")
	})

	t.Run("invalid version ID", func(t *testing.T) {
		resp := serve(t, objectAPI, http.MethodDelete, "/bucket/key?versionId=invalid", nil, nil)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode)
		require.Contains(t, resp.Body, "<Code>InvalidArgument</Code>")
	})
}

func TestDeleteObjectMissingStorageObject(t *testing.T) {
	for _, storageErr := range []error{
		objectlayer.ObjectNotFound{Bucket: "bucket", Object: "missing"},
		objectlayer.VersionNotFound{Bucket: "bucket", Object: "missing", VersionID: "00000000000000000000000000000001"},
	} {
		for _, wrapped := range []bool{false, true} {
			t.Run(fmt.Sprintf("%T/wrapped=%t", storageErr, wrapped), func(t *testing.T) {
				layer := &fakeObjectLayer{deleteObject: func(context.Context, string, string, objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
					if wrapped {
						return objectlayer.ObjectInfo{}, fmt.Errorf("delete: %w", storageErr)
					}
					return objectlayer.ObjectInfo{}, storageErr
				}}
				resp := serve(t, layer, http.MethodDelete, "/bucket/missing?versionId=00000000000000000000000000000001", nil, nil)
				require.Equal(t, http.StatusNoContent, resp.StatusCode, resp.Body)
				require.Empty(t, resp.Body)
			})
		}
	}
}

func TestDeleteObjectTagging(t *testing.T) {
	objectAPI := &fakeObjectLayer{
		deleteObjectTags: func(_ context.Context, bucket, object string, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
			return objectlayer.ObjectInfo{Bucket: bucket, Name: object, VersionID: "version"}, nil
		},
	}

	resp := serve(t, objectAPI, http.MethodDelete, "/bucket/key?tagging", nil, nil)
	require.Equal(t, http.StatusNoContent, resp.StatusCode, resp.Body)
	require.Equal(t, "version", resp.Header.Get("X-Amz-Version-Id"))
}

func TestCopyObject(t *testing.T) {
	const versionID = "00000000000000000000000000000001"

	modTime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	srcInfo := objectlayer.ObjectInfo{
		Bucket:   "bucket",
		Name:     "src",
		ModTime:  modTime,
		Size:     10,
		ETag:     "etag",
		UserTags: "a=1",
		UserDefined: map[string]string{
			"Content-Type":                 "text/plain",
			"X-Amz-Meta-Foo":               "bar",
			"X-Amz-Object-Lock-Mode":       "COMPLIANCE",
			"X-Amz-Object-Lock-Legal-Hold": "ON",
			"x-amz-object-lock-legal-hold": "ON",
			"X-Amz-Server-Side-Encryption": "AES256",
		},
	}

	type copyCall struct {
		srcBucket, srcObject, dstBucket, dstObject string
		srcInfo                                    objectlayer.ObjectInfo
		srcOpts, dstOpts                           objectlayer.ObjectOptions
	}

	setup := func() (*fakeObjectLayer, *copyCall) {
		objectAPI := singleObjectLayer(srcInfo, "0123456789")
		call := new(copyCall)
		objectAPI.copyObject = func(_ context.Context, srcBucket, srcObject, dstBucket, dstObject string, srcInfo objectlayer.ObjectInfo, srcOpts, dstOpts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
			*call = copyCall{srcBucket, srcObject, dstBucket, dstObject, srcInfo, srcOpts, dstOpts}
			return objectlayer.ObjectInfo{Bucket: dstBucket, Name: dstObject, ETag: "newetag", ModTime: modTime, VersionID: "newversion"}, nil
		}
		return objectAPI, call
	}

	t.Run("copy", func(t *testing.T) {
		objectAPI, call := setup()
		resp := serve(t, objectAPI, http.MethodPut, "/dstbucket/dst", http.Header{
			"X-Amz-Copy-Source":            {"/bucket/src"},
			"X-Amz-Object-Lock-Legal-Hold": {"ON"},
		}, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		require.Contains(t, resp.Body, "<CopyObjectResult")
		require.Contains(t, resp.Body, "<LastModified>2026-01-02T03:04:05.000Z</LastModified><ETag>&#34;newetag&#34;</ETag>")
		require.Equal(t, `"newetag"`, resp.Header.Get("ETag"))
		require.Equal(t, "newversion", resp.Header.Get("X-Amz-Version-Id"))

		require.Equal(t, []string{"bucket", "src", "dstbucket", "dst"},
			[]string{call.srcBucket, call.srcObject, call.dstBucket, call.dstObject})
		require.Equal(t, map[string]string{
			"Content-Type":   "text/plain",
			"X-Amz-Meta-Foo": "bar",
			"X-Amz-Tagging":  "a=1",
		}, call.srcInfo.UserDefined)
		require.NotNil(t, call.dstOpts.LegalHold)
		require.EqualValues(t, "ON", *call.dstOpts.LegalHold)
	})

	t.Run("replace metadata and tags", func(t *testing.T) {
		objectAPI, call := setup()
		resp := serve(t, objectAPI, http.MethodPut, "/bucket/dst", http.Header{
			"X-Amz-Copy-Source":        {"/bucket/src"},
			"X-Amz-Metadata-Directive": {"REPLACE"},
			"X-Amz-Tagging-Directive":  {"REPLACE"},
			"X-Amz-Meta-New":           {"value"},
			"X-Amz-Tagging":            {"b=2"},
		}, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		require.Equal(t, map[string]string{
			"Content-Type":            "binary/octet-stream",
			"X-Amz-Meta-New":          "value",
			"X-Amz-Tagging":           "b=2",
			"X-Amz-Tagging-Directive": "REPLACE",
		}, call.srcInfo.UserDefined)
	})

	t.Run("source version", func(t *testing.T) {
		objectAPI, call := setup()
		getObjectInfo := objectAPI.getObjectInfo
		objectAPI.getObjectInfo = func(ctx context.Context, bucket, object string, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
			info, err := getObjectInfo(ctx, bucket, object, opts)
			info.VersionID = versionID
			return info, err
		}
		// The header reports the version copied, also when the request names none.
		for _, source := range []string{"/bucket/src", "/bucket/s%72c?versionId=" + versionID} {
			resp := serve(t, objectAPI, http.MethodPut, "/dstbucket/dst", http.Header{
				"X-Amz-Copy-Source": {source},
			}, nil)
			require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
			require.Equal(t, "src", call.srcObject)
			require.Equal(t, versionID, resp.Header.Get("X-Amz-Copy-Source-Version-Id"), source)
		}
		require.Equal(t, versionID, call.srcOpts.VersionID)
	})

	for _, tt := range []struct {
		name      string
		header    http.Header
		expStatus int
		expCode   string
	}{
		{
			name:      "copy to itself",
			header:    http.Header{"X-Amz-Copy-Source": {"/bucket/src"}},
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidRequest",
		},
		{
			name:      "invalid copy source",
			header:    http.Header{"X-Amz-Copy-Source": {"/bucket"}},
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidArgument",
		},
		{
			name:      "invalid source version",
			header:    http.Header{"X-Amz-Copy-Source": {"/bucket/src?versionId=invalid"}},
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidArgument",
		},
		{
			name:      "invalid escape in copy source",
			header:    http.Header{"X-Amz-Copy-Source": {"/bucket/src%zz?versionId=" + versionID}},
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidArgument",
		},
		{
			name:      "invalid UTF-8 in copy source",
			header:    http.Header{"X-Amz-Copy-Source": {"/bucket/src%ff"}},
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidArgument",
		},
		{
			// The whole key is looked up, not the prefix before '#'.
			name:      "fragment in copy source",
			header:    http.Header{"X-Amz-Copy-Source": {"/bucket/src#x"}},
			expStatus: http.StatusNotFound,
			expCode:   "NoSuchKey",
		},
		{
			name:      "non-version query in copy source",
			header:    http.Header{"X-Amz-Copy-Source": {"/bucket/src?x"}},
			expStatus: http.StatusNotFound,
			expCode:   "NoSuchKey",
		},
		{
			name:      "nonexistent source",
			header:    http.Header{"X-Amz-Copy-Source": {"/bucket/missing"}},
			expStatus: http.StatusNotFound,
			expCode:   "NoSuchKey",
		},
		{
			name:      "invalid metadata directive",
			header:    http.Header{"X-Amz-Copy-Source": {"/bucket/src"}, "X-Amz-Metadata-Directive": {"MOVE"}},
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidArgument",
		},
		{
			name:      "precondition failed",
			header:    http.Header{"X-Amz-Copy-Source": {"/bucket/src"}, "X-Amz-Copy-Source-If-Match": {`"other"`}},
			expStatus: http.StatusPreconditionFailed,
			expCode:   "PreconditionFailed",
		},
		{
			name:      "encryption requested",
			header:    http.Header{"X-Amz-Copy-Source": {"/bucket/other"}, "X-Amz-Server-Side-Encryption": {"aws:kms"}},
			expStatus: http.StatusNotImplemented,
			expCode:   "NotImplemented",
		},
		{
			name:      "copy source range",
			header:    http.Header{"X-Amz-Copy-Source": {"/bucket/src"}, "X-Amz-Copy-Source-Range": {"bytes=0-1"}},
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidArgument",
		},
		{
			name:      "empty copy source range",
			header:    http.Header{"X-Amz-Copy-Source": {"/bucket/src"}, "X-Amz-Copy-Source-Range": {""}},
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidArgument",
		},
		{
			// The range is refused before the source is looked up.
			name:      "copy source range with nonexistent source",
			header:    http.Header{"X-Amz-Copy-Source": {"/bucket/missing"}, "X-Amz-Copy-Source-Range": {"bytes=0-1"}},
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidArgument",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			objectAPI, _ := setup()
			resp := serve(t, objectAPI, http.MethodPut, "/bucket/src", tt.header, nil)
			require.Equal(t, tt.expStatus, resp.StatusCode, resp.Body)
			require.Contains(t, resp.Body, "<Code>"+tt.expCode+"</Code>")
		})
	}
}

// TestUploadPartCopyRangeLikeS3 checks the responses that S3 returned for the same copy source ranges
// of a 10 byte object.
func TestUploadPartCopyRangeLikeS3(t *testing.T) {
	const (
		form = "<Code>InvalidArgument</Code><Message>The x-amz-copy-source-range value must be of the form bytes=first-last where first and last are the zero-based offsets of the first and last bytes to copy</Message>"
		size = "<Code>InvalidArgument</Code><Message>Range specified is not valid for source object of size: 10</Message>"
		past = "<Code>InvalidRequest</Code><Message>The specified copy range is invalid for the source object size</Message>"
	)

	for _, tt := range []struct {
		rangeStr string
		want     string // empty if S3 accepted it
	}{
		{"", form},
		{"abc", form},
		{"0-1", form},
		{"bytes", form},
		{"bytes=", form},
		{"bytes=-", form},
		{"bytes=-5", form},
		{"bytes=0-", form},
		{"bytes=0-1,3-4", form},
		{"bytes=5-1", form},
		{"bytes=1-0", form},
		{"BYTES=0-1", form},
		{"bytes= 0-1", form},
		{"bytes=+0-1", form},
		{"bytes=0-+1", form},
		{"bytes=0x1-2", form},
		{"bytes=0-9223372036854775808", form},
		{"bytes=0-18446744073709551616", form},
		{"bytes=0-9", ""},
		{"bytes=00-01", ""},
		{"bytes=9-9", ""},
		{"bytes=0-10", size},
		{"bytes=1-5368709120", size},
		{"bytes=0-9223372036854775807", size},
		{"bytes=10-10", size},
		{"bytes=11-11", past},
		{"bytes=11-12", past},
		{"bytes=11-5368709121", past},
		{"bytes=4294967296-4294967297", past},
		{"bytes=5368709120-6442450944", past},
		{"bytes=9223372036854775807-9223372036854775807", past},
	} {
		t.Run(tt.rangeStr, func(t *testing.T) {
			objectAPI := singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "src", Size: 10, ETag: "etag"}, "")
			objectAPI.copyObjectPart = func(context.Context, string, string, string, string, string, int, int64, int64, objectlayer.ObjectInfo, objectlayer.ObjectOptions, objectlayer.ObjectOptions) (objectlayer.PartInfo, error) {
				return objectlayer.PartInfo{ETag: "part-etag"}, nil
			}
			header := http.Header{"X-Amz-Copy-Source": {"/bucket/src"}, "X-Amz-Copy-Source-Range": {tt.rangeStr}}
			resp := serve(t, objectAPI, http.MethodPut, "/bucket/dst?partNumber=1&uploadId=upload-id", header, nil)
			if tt.want == "" {
				require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
				return
			}
			require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
			require.Contains(t, resp.Body, tt.want)
			require.NotContains(t, objectAPI.Calls(), "CopyObjectPart")
		})
	}

	t.Run("a malformed range is refused before the source is looked up", func(t *testing.T) {
		objectAPI := &fakeObjectLayer{}
		header := http.Header{"X-Amz-Copy-Source": {"/bucket/src"}, "X-Amz-Copy-Source-Range": {"abc"}}
		resp := serve(t, objectAPI, http.MethodPut, "/bucket/dst?partNumber=1&uploadId=upload-id", header, nil)
		require.Contains(t, resp.Body, form)
		require.Empty(t, objectAPI.Calls())
	})

	t.Run("an empty source", func(t *testing.T) {
		objectAPI := singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "src", ETag: "etag"}, "")
		header := http.Header{"X-Amz-Copy-Source": {"/bucket/src"}, "X-Amz-Copy-Source-Range": {"bytes=0-0"}}
		resp := serve(t, objectAPI, http.MethodPut, "/bucket/dst?partNumber=1&uploadId=upload-id", header, nil)
		require.Contains(t, resp.Body, "<Message>Range specified is not valid for source object of size: 0</Message>")
	})
}

func TestUploadPartCopy(t *testing.T) {
	const gib = int64(1) << 30

	for _, tt := range []struct {
		name      string
		size      int64
		rangeStr  string
		expStatus int
		expCode   string
		expOffset int64
		expLength int64
	}{
		{name: "whole source", size: 10, expStatus: http.StatusOK, expLength: -1},
		{name: "range", size: 10, rangeStr: "bytes=2-5", expStatus: http.StatusOK, expOffset: 2, expLength: 4},
		{name: "range to last byte", size: 10, rangeStr: "bytes=0-9", expStatus: http.StatusOK, expLength: 10},
		{name: "first after last", size: 10, rangeStr: "bytes=5-3", expStatus: http.StatusBadRequest, expCode: "InvalidArgument"},
		{name: "end past source", size: 10, rangeStr: "bytes=0-10", expStatus: http.StatusBadRequest, expCode: "InvalidArgument"},
		{name: "end overflows length", size: 10, rangeStr: "bytes=0-9223372036854775807", expStatus: http.StatusBadRequest, expCode: "InvalidArgument"},
		{name: "huge start", size: 10, rangeStr: "bytes=9223372036854775806-9223372036854775807", expStatus: http.StatusBadRequest, expCode: "InvalidRequest"},
		{name: "source too large", size: 6 * gib, expStatus: http.StatusBadRequest, expCode: "InvalidRequest"},
		{name: "range too large", size: 6 * gib, rangeStr: fmt.Sprintf("bytes=0-%d", 5*gib), expStatus: http.StatusBadRequest, expCode: "InvalidRequest"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			objectAPI := singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "src", Size: tt.size, ETag: "etag"}, "")
			var gotOffset, gotLength int64
			objectAPI.copyObjectPart = func(_ context.Context, _, _, _, _, _ string, _ int, startOffset, length int64, _ objectlayer.ObjectInfo, _, _ objectlayer.ObjectOptions) (objectlayer.PartInfo, error) {
				gotOffset, gotLength = startOffset, length
				return objectlayer.PartInfo{ETag: "part-etag"}, nil
			}

			header := http.Header{"X-Amz-Copy-Source": {"/bucket/src"}}
			if tt.rangeStr != "" {
				header.Set("X-Amz-Copy-Source-Range", tt.rangeStr)
			}
			resp := serve(t, objectAPI, http.MethodPut, "/bucket/dst?partNumber=1&uploadId=upload-id", header, nil)
			require.Equal(t, tt.expStatus, resp.StatusCode, resp.Body)
			if tt.expCode != "" {
				require.Contains(t, resp.Body, "<Code>"+tt.expCode+"</Code>")
				require.NotContains(t, objectAPI.Calls(), "CopyObjectPart")
				return
			}
			require.Equal(t, tt.expOffset, gotOffset)
			require.Equal(t, tt.expLength, gotLength)
		})
	}
}

func TestCopyPreconditionCondition(t *testing.T) {
	modTime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	before := modTime.Add(-time.Hour).Format(http.TimeFormat)
	after := modTime.Add(time.Hour).Format(http.TimeFormat)
	objectAPI := singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "src", Size: 10, ETag: "etag", ModTime: modTime}, "")

	for _, tt := range []struct {
		header, value, condition string
	}{
		{"X-Amz-Copy-Source-If-Match", `"other"`, "x-amz-copy-source-If-Match"},
		{"X-Amz-Copy-Source-If-Unmodified-Since", before, "x-amz-copy-source-If-Unmodified-Since"},
		{"X-Amz-Copy-Source-If-None-Match", `"etag"`, "x-amz-copy-source-If-None-Match"},
		{"X-Amz-Copy-Source-If-Modified-Since", after, "x-amz-copy-source-If-Modified-Since"},
		// S3 parses dates more leniently than net/http.
		{"X-Amz-Copy-Source-If-Modified-Since", strings.ToLower(after), "x-amz-copy-source-If-Modified-Since"},
	} {
		for name, target := range map[string]string{
			"CopyObject":     "/bucket/dst",
			"UploadPartCopy": "/bucket/dst?partNumber=1&uploadId=upload-id",
		} {
			t.Run(name+"/"+tt.header, func(t *testing.T) {
				header := http.Header{"X-Amz-Copy-Source": {"/bucket/src"}, tt.header: {tt.value}}
				resp := serve(t, objectAPI, http.MethodPut, target, header, nil)
				require.Equal(t, http.StatusPreconditionFailed, resp.StatusCode, resp.Body)
				require.Contains(t, resp.Body, "<Condition>"+tt.condition+"</Condition>")
				require.Empty(t, resp.Header.Get("ETag"))
				require.Empty(t, resp.Header.Get("Last-Modified"))
			})
		}
	}
}

func TestCreateMultipartUpload(t *testing.T) {
	var gotOpts objectlayer.ObjectOptions
	objectAPI := &fakeObjectLayer{
		newMultipartUpload: func(_ context.Context, _, _ string, opts objectlayer.ObjectOptions) (objectlayer.NewMultipartUploadResult, error) {
			gotOpts = opts
			return objectlayer.NewMultipartUploadResult{UploadID: "upload-id"}, nil
		},
	}

	resp := serve(t, objectAPI, http.MethodPost, "/bucket/key?uploads", http.Header{
		"X-Amz-Meta-Foo":               {"bar"},
		"X-Amz-Tagging":                {"a=1"},
		"X-Amz-Object-Lock-Legal-Hold": {"ON"},
	}, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<InitiateMultipartUploadResult")
	require.Contains(t, resp.Body, "<Bucket>bucket</Bucket><Key>key</Key><UploadId>upload-id</UploadId>")
	require.Equal(t, map[string]string{
		"Content-Type":   "binary/octet-stream",
		"X-Amz-Meta-Foo": "bar",
		"X-Amz-Tagging":  "a=1",
	}, gotOpts.UserDefined)
	require.NotNil(t, gotOpts.LegalHold)
	require.EqualValues(t, "ON", *gotOpts.LegalHold)

	resp = serve(t, objectAPI, http.MethodPost, "/bucket/key?uploads", http.Header{"X-Amz-Storage-Class": {"INVALID"}}, nil)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<Code>InvalidStorageClass</Code>")
}

func TestCompleteMultipartUpload(t *testing.T) {
	var gotParts []objectlayer.CompletePart
	objectAPI := &fakeObjectLayer{
		completeMultipartUpload: func(_ context.Context, bucket, object, uploadID string, parts []objectlayer.CompletePart, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
			if uploadID != "upload-id" {
				return objectlayer.ObjectInfo{}, apierr.CodeNoSuchUpload
			}
			gotParts = parts
			return objectlayer.ObjectInfo{Bucket: bucket, Name: object, ETag: "etag-2", VersionID: "version"}, nil
		},
	}

	complete := func(t *testing.T, uploadID, body string) response {
		return serve(t, objectAPI, http.MethodPost, "/bucket/key?uploadId="+uploadID, nil, []byte(body))
	}

	t.Run("success", func(t *testing.T) {
		resp := complete(t, "upload-id", `<CompleteMultipartUpload>`+
			`<Part><PartNumber>1</PartNumber><ETag>"a"</ETag></Part>`+
			`<Part><PartNumber>2</PartNumber><ETag>b</ETag></Part>`+
			`</CompleteMultipartUpload>`)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		require.Contains(t, resp.Body, "<CompleteMultipartUploadResult")
		require.Contains(t, resp.Body, "<Location>http://example.com/bucket/key</Location>")
		require.Contains(t, resp.Body, "<ETag>&#34;etag-2&#34;</ETag>")
		require.Equal(t, "application/xml", resp.Header.Get("Content-Type"))
		require.Empty(t, resp.Header.Values("Cache-Control"))
		require.Equal(t, `"etag-2"`, resp.Header.Get("ETag"))
		require.Equal(t, "version", resp.Header.Get("X-Amz-Version-Id"))
		require.Equal(t, []objectlayer.CompletePart{{PartNumber: 1, ETag: "a"}, {PartNumber: 2, ETag: "b"}}, gotParts)
	})

	for _, tt := range []struct {
		name      string
		uploadID  string
		body      string
		expStatus int
		expCode   string
		expBody   string
	}{
		{
			name:      "parts out of order",
			uploadID:  "upload-id",
			body:      `<CompleteMultipartUpload><Part><PartNumber>2</PartNumber><ETag>a</ETag></Part><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`,
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidPartOrder",
		},
		{
			name:      "part number zero",
			uploadID:  "upload-id",
			body:      `<CompleteMultipartUpload><Part><PartNumber>0</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`,
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidArgument",
			expBody:   "<ArgumentName>PartNumber</ArgumentName><ArgumentValue>0</ArgumentValue>",
		},
		{
			name:      "part number zero after a larger one",
			uploadID:  "upload-id",
			body:      `<CompleteMultipartUpload><Part><PartNumber>5</PartNumber><ETag>a</ETag></Part><Part><PartNumber>0</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`,
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidArgument",
			expBody:   "<ArgumentName>PartNumber</ArgumentName><ArgumentValue>0</ArgumentValue>",
		},
		{
			name:      "part number too large",
			uploadID:  "upload-id",
			body:      `<CompleteMultipartUpload><Part><PartNumber>10001</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`,
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidPart",
		},
		{
			name:      "missing ETag",
			uploadID:  "upload-id",
			body:      `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber></Part></CompleteMultipartUpload>`,
			expStatus: http.StatusBadRequest,
			expCode:   "MalformedXML",
		},
		{
			name:      "empty ETag",
			uploadID:  "upload-id",
			body:      `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>""</ETag></Part></CompleteMultipartUpload>`,
			expStatus: http.StatusBadRequest,
			expCode:   "InvalidPart",
		},
		{
			name:      "no parts",
			uploadID:  "upload-id",
			body:      `<CompleteMultipartUpload></CompleteMultipartUpload>`,
			expStatus: http.StatusBadRequest,
			expCode:   "MalformedXML",
		},
		{
			name:      "malformed XML",
			uploadID:  "upload-id",
			body:      `<CompleteMultipartUpload>`,
			expStatus: http.StatusBadRequest,
			expCode:   "MalformedXML",
		},
		{
			name:      "nonexistent upload",
			uploadID:  "other",
			body:      `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`,
			expStatus: http.StatusNotFound,
			expCode:   "NoSuchUpload",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp := complete(t, tt.uploadID, tt.body)
			require.Equal(t, tt.expStatus, resp.StatusCode, resp.Body)
			require.Contains(t, resp.Body, "<Code>"+tt.expCode+"</Code>")
			require.Contains(t, resp.Body, tt.expBody)
		})
	}

	t.Run("if-none-match", func(t *testing.T) {
		failingObjectAPI := &fakeObjectLayer{err: apierr.CodePreconditionFailed}
		body := []byte(`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`)
		resp := serve(t, failingObjectAPI, http.MethodPost, "/bucket/key?uploadId=upload-id", http.Header{"If-None-Match": {"*"}}, body)
		require.Equal(t, http.StatusPreconditionFailed, resp.StatusCode, resp.Body)
		require.Contains(t, resp.Body, "<Code>PreconditionFailed</Code>")
		require.Contains(t, resp.Body, "<Condition>If-None-Match</Condition>")

		// Without the header, the failed condition isn't named.
		resp = serve(t, failingObjectAPI, http.MethodPost, "/bucket/key?uploadId=upload-id", nil, body)
		require.Equal(t, http.StatusPreconditionFailed, resp.StatusCode, resp.Body)
		require.NotContains(t, resp.Body, "<Condition>")
	})

	t.Run("keep-alive", func(t *testing.T) {
		api.SetCompleteMultipartUploadKeepAliveInterval(t, time.Millisecond)

		// The object layer blocks until a keep-alive has been written.
		var written chan struct{}
		slowObjectAPI := &fakeObjectLayer{
			completeMultipartUpload: func(ctx context.Context, bucket, object, uploadID string, parts []objectlayer.CompletePart, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
				<-written
				return objectAPI.completeMultipartUpload(ctx, bucket, object, uploadID, parts, opts)
			},
		}
		body := []byte(`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`)
		serveKeepAlive := func(target string) response {
			written = make(chan struct{})
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, target, bytes.NewReader(body))
			signV4(req, body, time.Now())
			rec := httptest.NewRecorder()
			newTestRouter(slowObjectAPI).ServeHTTP(&notifyingWriter{ResponseRecorder: rec, written: written}, req)
			return response{StatusCode: rec.Code, Header: rec.Header(), Body: rec.Body.String()}
		}

		resp := serveKeepAlive("/bucket/key?uploadId=upload-id")
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		require.Equal(t, "application/xml", resp.Header.Get("Content-Type"))
		require.Empty(t, resp.Header.Values("Cache-Control"))
		require.True(t, strings.HasPrefix(resp.Body, xml.Header+" "), resp.Body)
		require.Equal(t, 1, strings.Count(resp.Body, "<?xml"), resp.Body)
		require.Contains(t, resp.Body, "<CompleteMultipartUploadResult")

		// Errors are reported with a 200 OK status once whitespace has been sent.
		resp = serveKeepAlive("/bucket/key?uploadId=other")
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		require.True(t, strings.HasPrefix(resp.Body, xml.Header+" "), resp.Body)
		require.Equal(t, 1, strings.Count(resp.Body, "<?xml"), resp.Body)
		require.Contains(t, resp.Body, "<Error><Code>NoSuchUpload</Code>")
	})

	t.Run("keep-alive stops on panic", func(t *testing.T) {
		api.SetCompleteMultipartUploadKeepAliveInterval(t, time.Millisecond)

		panickingObjectAPI := &fakeObjectLayer{
			completeMultipartUpload: func(context.Context, string, string, string, []objectlayer.CompletePart, objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
				time.Sleep(5 * time.Millisecond)
				panic("object layer panic")
			},
		}
		router := mux.NewRouter()
		api.New(panickingObjectAPI, testCredentialsProvider{}, api.Config{}).RegisterHandlers(router)

		body := []byte(`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/bucket/key?uploadId=upload-id", bytes.NewReader(body))
		signV4(req, body, time.Now())

		rec := httptest.NewRecorder()
		require.Panics(t, func() { router.ServeHTTP(rec, req) })

		// Nothing is written once the handler has returned.
		n := rec.Body.Len()
		time.Sleep(10 * time.Millisecond)
		require.Equal(t, n, rec.Body.Len())
	})

	t.Run("body too large", func(t *testing.T) {
		body := append([]byte(`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber></Part></CompleteMultipartUpload>`), bytes.Repeat([]byte(" "), 5<<20)...)
		resp := serve(t, objectAPI, http.MethodPost, "/bucket/key?uploadId=upload-id", nil, body)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
		require.Contains(t, resp.Body, "<Code>EntityTooLarge</Code>")
	})
}

// notifyingWriter is an httptest.ResponseRecorder that closes written on the first write.
type notifyingWriter struct {
	*httptest.ResponseRecorder
	once    sync.Once
	written chan struct{}
}

func (w *notifyingWriter) Write(b []byte) (int, error) {
	n, err := w.ResponseRecorder.Write(b)
	w.once.Do(func() { close(w.written) })
	return n, err
}

func TestAbortMultipartUpload(t *testing.T) {
	var gotUploadID string
	objectAPI := &fakeObjectLayer{
		abortMultipartUpload: func(_ context.Context, _, _, uploadID string, _ objectlayer.ObjectOptions) error {
			gotUploadID = uploadID
			return nil
		},
	}

	resp := serve(t, objectAPI, http.MethodDelete, "/bucket/key?uploadId=upload-id", nil, nil)
	require.Equal(t, http.StatusNoContent, resp.StatusCode, resp.Body)
	require.Equal(t, "upload-id", gotUploadID)
}

func TestListParts(t *testing.T) {
	type call struct {
		uploadID                   string
		partNumberMarker, maxParts int
	}
	var got call
	objectAPI := &fakeObjectLayer{
		listObjectParts: func(_ context.Context, bucket, object, uploadID string, partNumberMarker, maxParts int, _ objectlayer.ObjectOptions) (objectlayer.ListPartsInfo, error) {
			got = call{uploadID, partNumberMarker, maxParts}
			return objectlayer.ListPartsInfo{
				Bucket:               bucket,
				Object:               object,
				UploadID:             uploadID,
				PartNumberMarker:     partNumberMarker,
				NextPartNumberMarker: 3,
				MaxParts:             maxParts,
				IsTruncated:          true,
				Parts: []objectlayer.PartInfo{{
					PartNumber:   3,
					LastModified: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
					ETag:         "etag",
					Size:         5,
				}},
			}, nil
		},
	}

	resp := serve(t, objectAPI, http.MethodGet, "/bucket/a%20key?uploadId=upload-id&part-number-marker=2&max-parts=1&encoding-type=url", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, call{"upload-id", 2, 1}, got)
	require.Contains(t, resp.Body, "<ListPartsResult")
	require.Contains(t, resp.Body, "<Bucket>bucket</Bucket><Key>a key</Key><UploadId>upload-id</UploadId>")
	require.Contains(t, resp.Body, "<PartNumberMarker>2</PartNumberMarker><NextPartNumberMarker>3</NextPartNumberMarker><MaxParts>1</MaxParts><IsTruncated>true</IsTruncated>")
	require.Contains(t, resp.Body, "<Part><PartNumber>3</PartNumber><LastModified>2026-01-02T03:04:05.000Z</LastModified><ETag>&#34;etag&#34;</ETag><Size>5</Size></Part>")

	resp = serve(t, objectAPI, http.MethodGet, "/bucket/key?uploadId=upload-id", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, call{"upload-id", 0, 1000}, got)

	resp = serve(t, objectAPI, http.MethodGet, "/bucket/key?uploadId=upload-id&max-parts=-1", nil, nil)
	require.Contains(t, resp.Body, "Argument max-parts must be an integer")

	resp = serve(t, objectAPI, http.MethodGet, "/bucket/key?uploadId=upload-id&part-number-marker=x", nil, nil)
	require.Contains(t, resp.Body, "Provided part-number-marker not an integer or within integer range")

	// Like S3, ListParts refuses an unknown encoding-type, after it looked up the upload.
	resp = serve(t, objectAPI, http.MethodGet, "/bucket/key?uploadId=upload-id&encoding-type=bogus", nil, nil)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "Invalid Encoding Method specified in Request")
}

func TestListPartsEmptyETag(t *testing.T) {
	objectAPI := &fakeObjectLayer{
		listObjectParts: func(context.Context, string, string, string, int, int, objectlayer.ObjectOptions) (objectlayer.ListPartsInfo, error) {
			return objectlayer.ListPartsInfo{Parts: []objectlayer.PartInfo{{PartNumber: 1, Size: 5}}}, nil
		},
	}

	resp := serve(t, objectAPI, http.MethodGet, "/bucket/key?uploadId=upload-id", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Contains(t, resp.Body, "<ETag></ETag>")
}

func TestSignatureVerification(t *testing.T) {
	router := newTestRouter(&fakeObjectLayer{})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	signV4(req, nil, time.Now())
	req.URL.RawQuery = "tampered"

	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Contains(t, rec.Body.String(), "<Code>SignatureDoesNotMatch</Code>")

	// Keys with characters that Go leaves unescaped in paths are signed like the verifier expects.
	objectAPI := singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "other"}, "")
	resp := serve(t, objectAPI, http.MethodHead, "/bucket/a+=(),:;@!$'*~%20key", nil, nil)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
}

func TestServeHTTP(t *testing.T) {
	newLayer := func() *fakeObjectLayer {
		return &fakeObjectLayer{
			completeMultipartUpload: func(_ context.Context, bucket, object, _ string, parts []objectlayer.CompletePart, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
				if !slices.Equal([]objectlayer.CompletePart{{PartNumber: 1, ETag: "a"}}, parts) {
					return objectlayer.ObjectInfo{}, fmt.Errorf("unexpected parts %v", parts)
				}
				return objectlayer.ObjectInfo{Bucket: bucket, Name: object, ETag: "etag"}, nil
			},
		}
	}

	t.Run("request body", func(t *testing.T) {
		objectAPI := newLayer()
		body := []byte(`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`)
		resp := serveHTTP(t, objectAPI, http.MethodPost, "/bucket/key?uploadId=upload-id", nil, body)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		require.Contains(t, resp.Body, "<CompleteMultipartUploadResult")
		require.Equal(t, `"etag"`, resp.Header.Get("ETag"))
		require.Equal(t, []string{"CompleteMultipartUpload"}, objectAPI.Calls())
	})

	t.Run("rejected before storage", func(t *testing.T) {
		objectAPI := newLayer()
		body := []byte(`<CompleteMultipartUpload><Part><PartNumber>2</PartNumber><ETag>a</ETag></Part><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`)
		resp := serveHTTP(t, objectAPI, http.MethodPost, "/bucket/key?uploadId=upload-id", nil, body)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
		require.Contains(t, resp.Body, "<Code>InvalidPartOrder</Code>")
		require.Empty(t, objectAPI.Calls())
	})

	for name, storageErr := range storageErrors(objectlayer.ObjectNotFound{Bucket: "bucket", Object: "missing"}) {
		t.Run("storage error/"+name, func(t *testing.T) {
			objectAPI := &fakeObjectLayer{err: storageErr}
			resp := serveHTTP(t, objectAPI, http.MethodDelete, "/bucket/missing", nil, nil)
			require.Equal(t, http.StatusNoContent, resp.StatusCode, resp.Body)
			require.Equal(t, []string{"DeleteObject"}, objectAPI.Calls())
		})
	}
}

// TestIfMatchOnWritesLikeS3 checks the responses that S3 returned for the same If-Match headers on
// PutObject, CopyObject, CompleteMultipartUpload and DeleteObject.
func TestIfMatchOnWritesLikeS3(t *testing.T) {
	completeBody := []byte(`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`)
	const (
		empty     = "<Code>InvalidArgument</Code><Message>The value provided for the If-Match query parameter cannot be empty for this API.</Message>"
		notImpl   = "<Code>NotImplemented</Code><Message>A header you provided implies functionality that is not implemented</Message>"
		duplicate = "<Code>InvalidRequest</Code><Message>Duplicate header name found: If-Match</Message>"
	)
	etag := `"5eb63bbbe01eeed093cb22bb8f5acdc3"`

	for _, op := range []struct {
		name, method, target string
		header               http.Header
		body                 []byte
	}{
		{"PutObject", http.MethodPut, "/bucket/key", http.Header{"Content-Length": {"1"}}, []byte("x")},
		{"CopyObject", http.MethodPut, "/bucket/key", http.Header{"X-Amz-Copy-Source": {"/bucket/src"}}, nil},
		{"CompleteMultipartUpload", http.MethodPost, "/bucket/key?uploadId=id", nil, completeBody},
		{"DeleteObject", http.MethodDelete, "/bucket/key", nil, nil},
	} {
		for _, tt := range []struct {
			name   string
			header http.Header
			want   string
		}{
			{"empty", http.Header{"If-Match": {""}}, empty},
			{"blank", http.Header{"If-Match": {" "}}, empty},
			{"two lines", http.Header{"If-Match": {"", etag}}, duplicate},
			{"two equal lines", http.Header{"If-Match": {etag, etag}}, duplicate},
			{"two empty lines", http.Header{"If-Match": {"", ""}}, duplicate},
			{"two lines and If-Modified-Since", http.Header{"If-Match": {"", etag}, "If-Modified-Since": {"Thu, 01 Jan 1970 00:00:00 GMT"}}, duplicate},
			{"empty and If-Modified-Since", http.Header{"If-Match": {""}, "If-Modified-Since": {"Thu, 01 Jan 1970 00:00:00 GMT"}}, notImpl},
			{"empty and If-Unmodified-Since", http.Header{"If-Match": {""}, "If-Unmodified-Since": {"Thu, 01 Jan 1970 00:00:00 GMT"}}, notImpl},
			{"empty and If-None-Match", http.Header{"If-Match": {""}, "If-None-Match": {"*"}}, notImpl},
			{"empty and empty If-None-Match", http.Header{"If-Match": {""}, "If-None-Match": {""}}, notImpl},
			{"If-Match and If-None-Match", http.Header{"If-Match": {etag}, "If-None-Match": {""}}, notImpl},
			{"empty and x-amz-if-match-size", http.Header{"If-Match": {""}, "X-Amz-If-Match-Size": {"1"}}, notImpl},
			{"two If-None-Match lines", http.Header{"If-None-Match": {"*", "*"}}, "<Code>InvalidRequest</Code><Message>Duplicate header name found: If-None-Match</Message>"},
		} {
			t.Run(op.name+" "+tt.name, func(t *testing.T) {
				header := op.header.Clone()
				if header == nil {
					header = http.Header{}
				}
				maps.Copy(header, tt.header)
				objectAPI := &fakeObjectLayer{}
				resp := serve(t, objectAPI, op.method, op.target, header, op.body)
				require.Contains(t, resp.Body, tt.want)
				require.Empty(t, objectAPI.Calls())
			})
		}
	}
}

func TestGetObjectAttributes(t *testing.T) {
	objInfo := objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", ETag: "etag", ModTime: time.Now()}

	t.Run("trailing comma", func(t *testing.T) {
		resp := serve(t, singleObjectLayer(objInfo, ""), http.MethodGet, "/bucket/key?attributes", http.Header{
			"X-Amz-Object-Attributes": {"ETag,"},
		}, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	})

	t.Run("refused like S3", func(t *testing.T) {
		for _, tt := range []struct {
			target  string
			header  http.Header
			message string
		}{
			{"/bucket/key?attributes&partNumber=1", nil, "Conflicting query string parameters: attributes, partNumber"},
			{"/bucket/key?attributes", http.Header{"Range": {"bytes=0-1"}}, "This operation does not accept partNumber"},
			{"/bucket/key?attributes", http.Header{"X-Amz-Object-Attributes": {"ObjectParts"}, "X-Amz-Max-Parts": {"abc"}}, "Provided x-amz-max-parts not an integer or within integer range"},
			{"/bucket/key?attributes", http.Header{"X-Amz-Object-Attributes": {"ETag,ObjectParts"}, "X-Amz-Part-Number-Marker": {"abc"}}, "Provided x-amz-part-number-marker not an integer or within integer range"},
		} {
			header := http.Header{"X-Amz-Object-Attributes": {"ETag"}}
			maps.Copy(header, tt.header)
			objectAPI := singleObjectLayer(objInfo, "")
			resp := serve(t, objectAPI, http.MethodGet, tt.target, header, nil)
			require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
			require.Contains(t, resp.Body, "<Code>InvalidArgument</Code><Message>"+tt.message+"</Message>")
			require.Empty(t, objectAPI.Calls())
		}
	})

	t.Run("all attributes", func(t *testing.T) {
		resp := serve(t, singleObjectLayer(objInfo, ""), http.MethodGet, "/bucket/key?attributes", http.Header{
			"X-Amz-Object-Attributes": {"ETag,Checksum,ObjectParts,StorageClass,ObjectSize"},
		}, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		require.Contains(t, resp.Body, "<ETag>etag</ETag><StorageClass>STANDARD</StorageClass><ObjectSize>0</ObjectSize></GetObjectAttributesResponse>")
	})

	type errorBody struct {
		Code          string
		Resource      string
		RequestID     string `xml:"RequestId"`
		ArgumentName  string
		ArgumentValue string
	}

	for _, tt := range []struct {
		name   string
		header string
		want   errorBody
	}{
		// S3's answers: an empty value is an invalid name, but a lone comma is a missing header.
		{name: "empty", header: " ", want: errorBody{Code: "InvalidArgument", ArgumentName: "x-amz-object-attributes"}},
		{name: "comma", header: ",", want: errorBody{Code: "InvalidRequest"}},
		{name: "empty name", header: "ETag,,ObjectSize", want: errorBody{Code: "InvalidArgument", ArgumentName: "x-amz-object-attributes"}},
		{name: "invalid", header: "ETag, Bogus", want: errorBody{Code: "InvalidArgument", ArgumentName: "x-amz-object-attributes", ArgumentValue: "Bogus"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			objectAPI := singleObjectLayer(objInfo, "")
			resp := serve(t, objectAPI, http.MethodGet, "/bucket/key?attributes", http.Header{
				"X-Amz-Object-Attributes": {tt.header},
			}, nil)
			require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
			require.Empty(t, objectAPI.Calls())

			var got errorBody
			require.NoError(t, xml.Unmarshal([]byte(resp.Body), &got))
			require.NotEmpty(t, got.RequestID)
			tt.want.RequestID = got.RequestID
			tt.want.Resource = "/bucket/key"
			require.Equal(t, tt.want, got)
			if tt.want.ArgumentName == "" {
				require.NotContains(t, resp.Body, "Argument")
			}
		})
	}
}

// TestGetObjectAttributesHeadersLikeS3 checks the answers that S3 gave for the same attribute,
// Range and paging headers.
func TestGetObjectAttributesHeadersLikeS3(t *testing.T) {
	objInfo := objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", ETag: "etag", ModTime: time.Now()}
	const (
		invalidName = "Invalid attribute name specified."
		missing     = "The x-amz-object-attributes header specifying the attributes to be retrieved is either missing or empty"
		withRange   = "This operation does not accept partNumber"
		maxParts    = "Provided x-amz-max-parts not an integer or within integer range"
		marker      = "Provided x-amz-part-number-marker not an integer or within integer range"
	)

	for _, tt := range []struct {
		name    string
		header  http.Header
		message string // empty if S3 answered 200
	}{
		{"trailing commas", http.Header{"X-Amz-Object-Attributes": {"ETag,,"}}, ""},
		{"more trailing commas", http.Header{"X-Amz-Object-Attributes": {"ETag,,,"}}, ""},
		{"only commas", http.Header{"X-Amz-Object-Attributes": {",,"}}, missing},
		{"leading comma", http.Header{"X-Amz-Object-Attributes": {",ETag"}}, invalidName},
		{"empty name between", http.Header{"X-Amz-Object-Attributes": {"ETag,,ObjectSize"}}, invalidName},
		{"blank name after comma", http.Header{"X-Amz-Object-Attributes": {"ETag, ,"}}, invalidName},
		{"two lines, second invalid", http.Header{"X-Amz-Object-Attributes": {"ETag", "Bogus"}}, invalidName},
		{"two lines, first invalid", http.Header{"X-Amz-Object-Attributes": {"Bogus", "ETag"}}, invalidName},
		{"two lines with commas", http.Header{"X-Amz-Object-Attributes": {"ETag,", ",,"}}, ""},
		{"line of commas and a name", http.Header{"X-Amz-Object-Attributes": {",", "ETag"}}, ""},
		{"two lines of commas", http.Header{"X-Amz-Object-Attributes": {",", ","}}, missing},
		{"empty line", http.Header{"X-Amz-Object-Attributes": {"", "ETag"}}, invalidName},
		{"names are checked before Range", http.Header{"X-Amz-Object-Attributes": {"Bogus"}, "Range": {"bytes=0-1"}}, invalidName},
		{"Range is checked before a missing header", http.Header{"Range": {"bytes=0-1"}}, withRange},
		{"Range with two lines of commas", http.Header{"X-Amz-Object-Attributes": {",", ","}, "Range": {"bytes=0-1"}}, withRange},
		{"max-parts is ignored without ObjectParts", http.Header{"X-Amz-Object-Attributes": {"ETag"}, "X-Amz-Max-Parts": {"abc"}}, ""},
		{"max-parts is ignored without a requested name", http.Header{"X-Amz-Max-Parts": {"abc"}}, missing},
		{"max-parts with ObjectParts", http.Header{"X-Amz-Object-Attributes": {"ObjectParts"}, "X-Amz-Max-Parts": {"abc"}}, maxParts},
		{"max-parts beyond int32", http.Header{"X-Amz-Object-Attributes": {"ObjectParts"}, "X-Amz-Max-Parts": {"2147483648"}}, maxParts},
		{"max-parts hex", http.Header{"X-Amz-Object-Attributes": {"ObjectParts"}, "X-Amz-Max-Parts": {"0x10"}}, maxParts},
		{"empty max-parts", http.Header{"X-Amz-Object-Attributes": {"ObjectParts"}, "X-Amz-Max-Parts": {""}}, ""},
		{"negative max-parts", http.Header{"X-Amz-Object-Attributes": {"ObjectParts,"}, "X-Amz-Max-Parts": {"-1"}}, ""},
		{"max-parts first line", http.Header{"X-Amz-Object-Attributes": {"ObjectParts"}, "X-Amz-Max-Parts": {"abc", "1"}}, maxParts},
		{"max-parts second line is ignored", http.Header{"X-Amz-Object-Attributes": {"ObjectParts"}, "X-Amz-Max-Parts": {"1", "abc"}}, ""},
		{"marker is ignored without ObjectParts", http.Header{"X-Amz-Object-Attributes": {"ETag"}, "X-Amz-Part-Number-Marker": {"abc"}}, ""},
		{"marker with ObjectParts", http.Header{"X-Amz-Object-Attributes": {"ObjectParts"}, "X-Amz-Part-Number-Marker": {"abc"}}, marker},
		{"marker beyond int32", http.Header{"X-Amz-Object-Attributes": {"ObjectParts"}, "X-Amz-Part-Number-Marker": {"2147483648"}}, marker},
		{"empty marker", http.Header{"X-Amz-Object-Attributes": {"ObjectParts"}, "X-Amz-Part-Number-Marker": {""}}, ""},
		{"negative marker", http.Header{"X-Amz-Object-Attributes": {"ObjectParts"}, "X-Amz-Part-Number-Marker": {"-1"}}, ""},
		{"max-parts before marker", http.Header{"X-Amz-Object-Attributes": {"ObjectParts"}, "X-Amz-Max-Parts": {"abc"}, "X-Amz-Part-Number-Marker": {"abc"}}, maxParts},
		{"names before max-parts", http.Header{"X-Amz-Object-Attributes": {"ObjectParts,Bogus"}, "X-Amz-Max-Parts": {"abc"}}, invalidName},
		{"max-parts before Range", http.Header{"X-Amz-Object-Attributes": {"ObjectParts"}, "X-Amz-Max-Parts": {"abc"}, "Range": {"bytes=0-1"}}, maxParts},
		{"marker before Range", http.Header{"X-Amz-Object-Attributes": {"ObjectParts"}, "X-Amz-Part-Number-Marker": {"abc"}, "Range": {"bytes=0-1"}}, marker},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp := serve(t, singleObjectLayer(objInfo, ""), http.MethodGet, "/bucket/key?attributes", tt.header, nil)
			if tt.message == "" {
				require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
				return
			}
			require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
			require.Contains(t, resp.Body, "<Message>"+tt.message+"</Message>")
		})
	}
}

func TestConditionsNotImplemented(t *testing.T) {
	completeBody := []byte(`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`)

	for _, tt := range []struct {
		name, method, target string
		header               http.Header
		body                 []byte
	}{
		// S3 refuses If-Match with If-None-Match, and If-Match on deletes of a version.
		{"PutObject If-Match and If-None-Match", http.MethodPut, "/bucket/key", http.Header{"If-Match": {`"etag"`}, "If-None-Match": {"*"}}, []byte("data")},
		{"DeleteObject version If-Match", http.MethodDelete, "/bucket/key?versionId=00000000000000000000000000000001", http.Header{"If-Match": {`"etag"`}}, nil},
		{"DeleteObject size", http.MethodDelete, "/bucket/key", http.Header{"X-Amz-If-Match-Size": {"5"}}, nil},
		{"DeleteObject last modified", http.MethodDelete, "/bucket/key", http.Header{"X-Amz-If-Match-Last-Modified-Time": {"Wed, 01 Jan 2025 00:00:00 GMT"}}, nil},
		// S3 refuses If-Modified-Since and If-Unmodified-Since on every write and delete, and
		// If-None-Match on deletes, whatever their values.
		{"PutObject If-Modified-Since", http.MethodPut, "/bucket/key", http.Header{"If-Modified-Since": {"Thu, 01 Jan 1970 00:00:00 GMT"}}, []byte("data")},
		{"PutObject If-Unmodified-Since", http.MethodPut, "/bucket/key", http.Header{"If-Unmodified-Since": {"Thu, 01 Jan 1970 00:00:00 GMT"}}, []byte("data")},
		{"PutObject empty If-Modified-Since", http.MethodPut, "/bucket/key", http.Header{"If-Modified-Since": {""}}, []byte("data")},
		{"CopyObject If-Unmodified-Since", http.MethodPut, "/bucket/key", http.Header{"If-Unmodified-Since": {"garbage"}, "X-Amz-Copy-Source": {"/bucket/src"}}, nil},
		{"CompleteMultipartUpload If-Modified-Since", http.MethodPost, "/bucket/key?uploadId=upload-id", http.Header{"If-Modified-Since": {"Thu, 01 Jan 1970 00:00:00 GMT"}}, completeBody},
		{"DeleteObject If-None-Match", http.MethodDelete, "/bucket/key", http.Header{"If-None-Match": {"*"}}, nil},
		{"DeleteObject If-Modified-Since", http.MethodDelete, "/bucket/key", http.Header{"If-Modified-Since": {"Thu, 01 Jan 1970 00:00:00 GMT"}}, nil},
		{"DeleteObject If-Unmodified-Since", http.MethodDelete, "/bucket/key", http.Header{"If-Unmodified-Since": {"Thu, 01 Jan 1970 00:00:00 GMT"}}, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			objectAPI := &fakeObjectLayer{}
			resp := serveHTTP(t, objectAPI, tt.method, tt.target, tt.header, tt.body)
			require.Equal(t, http.StatusNotImplemented, resp.StatusCode, resp.Body)
			require.Contains(t, resp.Body, "<Code>NotImplemented</Code>")
			// The keep-alive of CompleteMultipartUpload changes the content type once started.
			require.Equal(t, "application/xml", resp.Header.Get("Content-Type"))
			require.Empty(t, objectAPI.Calls())
		})
	}

	t.Run("If-None-Match and copy source If-Match pass through", func(t *testing.T) {
		objectAPI := singleObjectLayer(objectlayer.ObjectInfo{Bucket: "bucket", Name: "src", ETag: "etag"}, "")
		var gotCopyOpts, gotCompleteOpts objectlayer.ObjectOptions
		objectAPI.copyObject = func(_ context.Context, _, _, dstBucket, dstObject string, _ objectlayer.ObjectInfo, _, dstOpts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
			gotCopyOpts = dstOpts
			return objectlayer.ObjectInfo{Bucket: dstBucket, Name: dstObject}, nil
		}
		objectAPI.completeMultipartUpload = func(_ context.Context, bucket, object, _ string, _ []objectlayer.CompletePart, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
			gotCompleteOpts = opts
			return objectlayer.ObjectInfo{Bucket: bucket, Name: object}, nil
		}

		resp := serveHTTP(t, objectAPI, http.MethodPut, "/bucket/key", http.Header{
			"If-None-Match":              {"*"},
			"X-Amz-Copy-Source":          {"/bucket/src"},
			"X-Amz-Copy-Source-If-Match": {`"etag"`},
		}, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		require.Equal(t, []string{"*"}, gotCopyOpts.IfNoneMatch)

		resp = serveHTTP(t, objectAPI, http.MethodPost, "/bucket/key?uploadId=upload-id", http.Header{"If-None-Match": {"*"}}, completeBody)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		require.Equal(t, []string{"*"}, gotCompleteOpts.IfNoneMatch)

		// If-Match * passes through like any other If-Match, unchecked, as minio serves it.
		objectAPI.putObject = func(_ context.Context, bucket, object string, _ *objectlayer.PutObjReader, _ objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
			return objectlayer.ObjectInfo{Bucket: bucket, Name: object}, nil
		}
		resp = serveHTTP(t, objectAPI, http.MethodPut, "/bucket/key", http.Header{"If-Match": {"*"}}, []byte("data"))
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)

		resp = serveHTTP(t, objectAPI, http.MethodPut, "/bucket/key", http.Header{"If-Match": {"*"}, "X-Amz-Copy-Source": {"/bucket/src"}}, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)

		resp = serveHTTP(t, objectAPI, http.MethodPost, "/bucket/key?uploadId=upload-id", http.Header{"If-Match": {"*"}}, completeBody)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	})
}

func TestVersionIDValidation(t *testing.T) {
	type request struct {
		method, target string
		header         func(versionID string) http.Header
	}
	requests := map[string]request{
		"GetObject":           {method: http.MethodGet, target: "/bucket/key?versionId="},
		"HeadObject":          {method: http.MethodHead, target: "/bucket/key?versionId="},
		"DeleteObject":        {method: http.MethodDelete, target: "/bucket/key?versionId="},
		"DeleteObjectTagging": {method: http.MethodDelete, target: "/bucket/key?tagging&versionId="},
		"CopyObject": {method: http.MethodPut, target: "/bucket/dst", header: func(versionID string) http.Header {
			return http.Header{"X-Amz-Copy-Source": {"/bucket/src?versionId=" + versionID}}
		}},
	}

	for name, req := range requests {
		for _, tc := range []struct {
			versionID string
			expStatus int
			expCode   string
		}{
			// The object layer can't address the null version.
			{versionID: "null", expStatus: http.StatusNotImplemented, expCode: "NotImplemented"},
			{versionID: "", expStatus: http.StatusBadRequest, expCode: "InvalidArgument"},
			{versionID: "00000000-0000-0000-0000-000000000001", expStatus: http.StatusBadRequest, expCode: "InvalidArgument"},
			{versionID: "garbage", expStatus: http.StatusBadRequest, expCode: "InvalidArgument"},
			{versionID: "%2000000000000000000000000000000001", expStatus: http.StatusBadRequest, expCode: "InvalidArgument"},
			{versionID: "000000000000000000000000000001", expStatus: http.StatusBadRequest, expCode: "InvalidArgument"},
			// A valid ID reaches the object layer, which denies access here.
			{versionID: "00000000000000000000000000000001", expStatus: http.StatusForbidden, expCode: "AccessDenied"},
		} {
			t.Run(name+"/"+tc.versionID, func(t *testing.T) {
				expStatus, expCode := tc.expStatus, tc.expCode
				objectAPI := &fakeObjectLayer{err: apierr.CodeAccessDenied}
				target, header := req.target+tc.versionID, http.Header(nil)
				if req.header != nil {
					target, header = req.target, req.header(tc.versionID)
				}
				resp := serve(t, objectAPI, req.method, target, header, nil)
				require.Equal(t, expStatus, resp.StatusCode, resp.Body)
				if expCode != "" && req.method != http.MethodHead {
					require.Contains(t, resp.Body, "<Code>"+expCode+"</Code>")
				}
				require.Equal(t, expCode == "AccessDenied", len(objectAPI.Calls()) > 0, objectAPI.Calls())
			})
		}
	}
}

func TestDeleteObjectsVersionIDs(t *testing.T) {
	var got []objectlayer.ObjectToDelete
	objectAPI := &fakeObjectLayer{
		deleteObjects: func(_ context.Context, _ string, objects []objectlayer.ObjectToDelete, _ objectlayer.ObjectOptions) ([]objectlayer.DeletedObject, []objectlayer.DeleteObjectsError, error) {
			got = objects
			deleted := make([]objectlayer.DeletedObject, 0, len(objects))
			for _, object := range objects {
				deleted = append(deleted, objectlayer.DeletedObject{ObjectName: object.ObjectName, VersionID: object.VersionID})
			}
			return deleted, nil, nil
		},
	}

	body := []byte(`<Delete>` +
		`<Object><Key>latest</Key></Object>` +
		`<Object><Key>valid</Key><VersionId>00000000000000000000000000000001</VersionId></Object>` +
		`<Object><Key>null</Key><VersionId>null</VersionId></Object>` +
		`<Object><Key>dashed</Key><VersionId>00000000-0000-0000-0000-000000000001</VersionId></Object>` +
		`<Object><Key>garbage</Key><VersionId>garbage</VersionId></Object>` +
		`<Object><Key>empty</Key><VersionId></VersionId></Object>` +
		`<Object><Key>both</Key></Object>` +
		`<Object><Key>both</Key><VersionId></VersionId></Object>` +
		`</Delete>`)
	sum := md5.Sum(body)
	header := http.Header{"Content-Md5": {base64.StdEncoding.EncodeToString(sum[:])}}

	resp := serve(t, objectAPI, http.MethodPost, "/bucket?delete", header, body)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	// An empty VersionId isn't a missing one, so it doesn't delete the latest version.
	require.Equal(t, []objectlayer.ObjectToDelete{
		{ObjectName: "latest"},
		{ObjectName: "valid", VersionID: "00000000000000000000000000000001"},
		{ObjectName: "both"},
	}, got)
	require.Contains(t, resp.Body, "<Deleted><Key>latest</Key></Deleted>")
	require.Contains(t, resp.Body, "<Deleted><Key>valid</Key><VersionId>00000000000000000000000000000001</VersionId></Deleted>")
	require.Contains(t, resp.Body, "<Deleted><Key>both</Key></Deleted>")
	require.Contains(t, resp.Body, "<Error><Key>null</Key><VersionId>null</VersionId><Code>NotImplemented</Code>")
	// S3 reports an empty or malformed version ID as a version that doesn't exist.
	require.Contains(t, resp.Body, "<Error><Key>dashed</Key><VersionId>00000000-0000-0000-0000-000000000001</VersionId><Code>NoSuchVersion</Code><Message>The specified version does not exist.</Message></Error>")
	require.Contains(t, resp.Body, "<Error><Key>garbage</Key><VersionId>garbage</VersionId><Code>NoSuchVersion</Code>")
	// An empty VersionId is reported as an empty element, like S3 does.
	require.Contains(t, resp.Body, "<Error><Key>empty</Key><VersionId></VersionId><Code>NoSuchVersion</Code>")
	require.Contains(t, resp.Body, "<Error><Key>both</Key><VersionId></VersionId><Code>NoSuchVersion</Code>")
}

func TestDeleteObjectsOnlyFiltered(t *testing.T) {
	objectAPI := &fakeObjectLayer{
		deleteObjects: func(_ context.Context, _ string, objects []objectlayer.ObjectToDelete, _ objectlayer.ObjectOptions) ([]objectlayer.DeletedObject, []objectlayer.DeleteObjectsError, error) {
			if len(objects) == 0 {
				return nil, nil, errs.New("empty delete list")
			}
			return nil, nil, nil
		},
	}

	body := []byte(`<Delete>` +
		`<Object><Key>dashed</Key><VersionId>00000000-0000-0000-0000-000000000001</VersionId></Object>` +
		`<Object><Key>garbage</Key><VersionId>garbage</VersionId></Object>` +
		`</Delete>`)
	sum := md5.Sum(body)
	header := http.Header{"Content-Md5": {base64.StdEncoding.EncodeToString(sum[:])}}

	resp := serve(t, objectAPI, http.MethodPost, "/bucket?delete", header, body)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Empty(t, objectAPI.Calls())
	require.Contains(t, resp.Body, "<Error><Key>dashed</Key><VersionId>00000000-0000-0000-0000-000000000001</VersionId><Code>NoSuchVersion</Code>")
	require.Contains(t, resp.Body, "<Error><Key>garbage</Key><VersionId>garbage</VersionId><Code>NoSuchVersion</Code>")
}

// newDeleteObjectsLayer reports the version it removes even when none was requested, like the
// object layers do.
func newDeleteObjectsLayer() *fakeObjectLayer {
	return &fakeObjectLayer{
		deleteObjects: func(_ context.Context, _ string, objects []objectlayer.ObjectToDelete, _ objectlayer.ObjectOptions) ([]objectlayer.DeletedObject, []objectlayer.DeleteObjectsError, error) {
			deleted := make([]objectlayer.DeletedObject, 0, len(objects))
			for _, object := range objects {
				if object.VersionID == "" {
					deleted = append(deleted, objectlayer.DeletedObject{ObjectName: object.ObjectName, VersionID: "removed", DeleteMarker: true, DeleteMarkerVersionID: "marker"})
				} else {
					deleted = append(deleted, objectlayer.DeletedObject{ObjectName: object.ObjectName, VersionID: object.VersionID})
				}
			}
			return deleted, nil, nil
		},
	}
}

// TestDeleteObjectsLikeS3 checks the responses that S3 returned for the same requests.
func TestDeleteObjectsLikeS3(t *testing.T) {
	deleteObjects := func(objectAPI objectlayer.ObjectLayer, body string, header http.Header) response {
		header = header.Clone()
		if header == nil {
			header = http.Header{}
		}
		header.Set("Content-Md5", base64MD5([]byte(body)))
		return serve(t, objectAPI, http.MethodPost, "/bucket?delete", header, []byte(body))
	}

	t.Run("refused", func(t *testing.T) {
		for _, tt := range []struct{ name, body, code string }{
			{"no Key", "<Delete><Object></Object></Delete>", "MalformedXML"},
			{"two Keys", "<Delete><Object><Key>a</Key><Key>b</Key></Object></Delete>", "MalformedXML"},
			{"two VersionIds", "<Delete><Object><Key>a</Key><VersionId>null</VersionId><VersionId>null</VersionId></Object></Delete>", "MalformedXML"},
			{"two Quiets", "<Delete><Quiet>true</Quiet><Quiet>false</Quiet><Object><Key>a</Key></Object></Delete>", "MalformedXML"},
			{"unknown element in Object", "<Delete><Object><Key>a</Key><Foo>x</Foo></Object></Delete>", "MalformedXML"},
			{"unknown element in Delete", "<Delete><Foo>x</Foo><Object><Key>a</Key></Object></Delete>", "MalformedXML"},
			{"empty Key", "<Delete><Object><Key>a</Key></Object><Object><Key></Key></Object></Delete>", "UserKeyMustBeSpecified"},
			// S3 checks the whole document's structure before the entries.
			{"empty Key, then no Key", "<Delete><Object><Key></Key></Object><Object></Object></Delete>", "MalformedXML"},
			{"ETag condition, then unknown element", "<Delete><Object><Key>a</Key><ETag>x</ETag></Object><Object><Key>b</Key><Foo>x</Foo></Object></Delete>", "MalformedXML"},
			{"two ETags", "<Delete><Object><Key>a</Key><ETag>x</ETag><ETag>y</ETag></Object></Delete>", "MalformedXML"},
			// Text in the elements that only hold elements, but not whitespace.
			{"text in Delete", "<Delete>hi<Object><Key>a</Key></Object></Delete>", "MalformedXML"},
			{"text after the objects", "<Delete><Object><Key>a</Key></Object>hi</Delete>", "MalformedXML"},
			{"text in Object", "<Delete><Object>hi<Key>a</Key></Object></Delete>", "MalformedXML"},
			{"cdata in Delete", "<Delete><![CDATA[hi]]><Object><Key>a</Key></Object></Delete>", "MalformedXML"},
			{"entity in Delete", "<Delete>&amp;<Object><Key>a</Key></Object></Delete>", "MalformedXML"},
			{"non-breaking space in Delete", "<Delete>\u00a0<Object><Key>a</Key></Object></Delete>", "MalformedXML"},
			// Size and LastModifiedTime are only allowed in directory buckets.
			{"Size", "<Delete><Object><Key>a</Key><Size>1</Size></Object></Delete>", "MalformedXML"},
			{"empty Size", "<Delete><Object><Key>a</Key><Size></Size></Object></Delete>", "MalformedXML"},
			{"LastModifiedTime", "<Delete><Object><Key>a</Key><LastModifiedTime>2020-01-01T00:00:00Z</LastModifiedTime></Object></Delete>", "MalformedXML"},
			{"Size, then empty Key", "<Delete><Object><Key>a</Key><Size>1</Size></Object><Object><Key></Key></Object></Delete>", "MalformedXML"},
			{"empty Key, then Size", "<Delete><Object><Key></Key></Object><Object><Key>a</Key><Size>1</Size></Object></Delete>", "MalformedXML"},
			{"ETag condition, then empty Key", "<Delete><Object><Key>a</Key><ETag>x</ETag></Object><Object><Key></Key></Object></Delete>", "UserKeyMustBeSpecified"},
		} {
			t.Run(tt.name, func(t *testing.T) {
				objectAPI := newDeleteObjectsLayer()
				resp := deleteObjects(objectAPI, tt.body, nil)
				require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
				require.Contains(t, resp.Body, "<Code>"+tt.code+"</Code>")
				require.Empty(t, objectAPI.Calls())
			})
		}
	})

	t.Run("wrong root element and a key over 1024 bytes", func(t *testing.T) {
		// Unlike S3, a long key is left to the object layer, which may accept it.
		long := strings.Repeat("k", 1025)
		resp := deleteObjects(newDeleteObjectsLayer(), "<Remove><Object><Key>"+long+"</Key></Object></Remove>", nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		require.Contains(t, resp.Body, "<Deleted><Key>"+long+"</Key>")
	})

	t.Run("quiet", func(t *testing.T) {
		for value, quiet := range map[string]bool{"true": true, "True": true, "TRUE": true, "1": false, "false": false, "maybe": false, "": false} {
			resp := deleteObjects(newDeleteObjectsLayer(), "<Delete><Quiet>"+value+"</Quiet><Object><Key>a</Key></Object></Delete>", nil)
			require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
			require.Equal(t, !quiet, strings.Contains(resp.Body, "<Deleted>"), value)
		}
	})

	// S3 reports an empty or blank ETag as an error of the entry, before the version ID is checked
	// and with the version ID that was requested, even an empty one. Only the first of the entries
	// for the same key and version is evaluated.
	t.Run("empty ETag", func(t *testing.T) {
		const message = "<Code>InvalidArgument</Code><Message>The value provided for the ETag field cannot be empty for this API.</Message></Error>"
		for _, tt := range []struct{ name, object, want string }{
			{"empty", "<Key>a</Key><ETag></ETag>", "<Error><Key>a</Key>" + message},
			{"self-closed", "<Key>a</Key><ETag/>", "<Error><Key>a</Key>" + message},
			{"blank", "<Key>a</Key><ETag> </ETag>", "<Error><Key>a</Key>" + message},
			{"empty version", "<Key>a</Key><ETag></ETag><VersionId></VersionId>", "<Error><Key>a</Key><VersionId></VersionId>" + message},
			{"malformed version", "<Key>a</Key><VersionId>garbage</VersionId><ETag></ETag>", "<Error><Key>a</Key><VersionId>garbage</VersionId>" + message},
			{"null version", "<Key>a</Key><ETag></ETag><VersionId>null</VersionId>", "<Error><Key>a</Key><VersionId>null</VersionId>" + message},
		} {
			t.Run(tt.name, func(t *testing.T) {
				objectAPI := newDeleteObjectsLayer()
				resp := deleteObjects(objectAPI, "<Delete><Object>"+tt.object+"</Object></Delete>", nil)
				require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
				require.Contains(t, resp.Body, tt.want)
				require.Empty(t, objectAPI.Calls())
			})
		}

		resp := deleteObjects(newDeleteObjectsLayer(), "<Delete><Quiet>true</Quiet><Object><Key>a</Key><ETag></ETag></Object><Object><Key>b</Key></Object></Delete>", nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		require.Contains(t, resp.Body, "<Error><Key>a</Key>"+message)
		require.NotContains(t, resp.Body, "<Deleted>")

		resp = deleteObjects(newDeleteObjectsLayer(), "<Delete><Object><Key>a</Key><ETag></ETag></Object><Object><Key>a</Key></Object></Delete>", nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		require.Contains(t, resp.Body, "<Error><Key>a</Key>"+message)
		require.NotContains(t, resp.Body, "<Deleted>")

		resp = deleteObjects(newDeleteObjectsLayer(), "<Delete><Object><Key>a</Key></Object><Object><Key>a</Key><ETag></ETag></Object></Delete>", nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		require.Contains(t, resp.Body, "<Deleted><Key>a</Key>")
		require.NotContains(t, resp.Body, "<Error>")
	})

	t.Run("whitespace between the elements", func(t *testing.T) {
		resp := deleteObjects(newDeleteObjectsLayer(), "<Delete>\n\t <!-- c --><Object> <Key>a</Key>\r\n<![CDATA[ ]]></Object>\n</Delete>", nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		require.Contains(t, resp.Body, "<Deleted><Key>a</Key>")
	})

	t.Run("version IDs and element order", func(t *testing.T) {
		resp := deleteObjects(newDeleteObjectsLayer(), "<Delete><Object><Key>a</Key></Object><Object><Key>b</Key><VersionId>00000000000000000000000000000001</VersionId></Object></Delete>", nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		// The removed version is only reported when it was requested.
		require.Contains(t, resp.Body, "<Deleted><Key>a</Key><DeleteMarker>true</DeleteMarker><DeleteMarkerVersionId>marker</DeleteMarkerVersionId></Deleted>")
		require.Contains(t, resp.Body, "<Deleted><Key>b</Key><VersionId>00000000000000000000000000000001</VersionId></Deleted>")
	})

}

func TestUnauthenticatedRequestValidation(t *testing.T) {
	sse := http.Header{"X-Amz-Server-Side-Encryption": {"AES128"}}
	storageClass := http.Header{"X-Amz-Storage-Class": {"GLACIER"}}
	for _, tt := range []struct {
		method, target string
		header         http.Header
		body           string
	}{
		{http.MethodPut, "/bucket", http.Header{"X-Amz-Bucket-Object-Lock-Enabled": {"invalid"}}, ""},
		{http.MethodPost, "/bucket", http.Header{"Content-Type": {"multipart/form-data; boundary=x"}, "X-Amz-Server-Side-Encryption": {"AES128"}},
			"--x\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\nkey\r\n" +
				"--x\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n\r\ndata\r\n--x--\r\n"},
		{http.MethodPut, "/bucket/key", sse, ""},
		{http.MethodPut, "/bucket/key", storageClass, ""},
		{http.MethodPost, "/bucket/key?uploads", sse, ""},
		{http.MethodPost, "/bucket/key?uploads", storageClass, ""},
		{http.MethodPut, "/bucket/key", http.Header{"X-Amz-Copy-Source": {"/bucket/src"}, "X-Amz-Server-Side-Encryption": {"AES128"}}, ""},
		{http.MethodPut, "/bucket/key?partNumber=1&uploadId=x", sse, ""},
		{http.MethodPut, "/bucket/key?partNumber=1&uploadId=x", http.Header{"X-Amz-Copy-Source": {"/bucket/src"}, "X-Amz-Server-Side-Encryption-Customer-Algorithm": {"AES256"}}, ""},
		{http.MethodGet, "/bucket/key", sse, ""},
		{http.MethodHead, "/bucket/key", sse, ""},
	} {
		t.Run(fmt.Sprint(tt.method, " ", tt.target, " ", tt.header), func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tt.method, tt.target, strings.NewReader(tt.body))
			req.Header = tt.header.Clone()

			rec := httptest.NewRecorder()
			newTestRouter(&fakeObjectLayer{}).ServeHTTP(rec, req)
			require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
		})
	}
}

// TestMissingContentSHA256 checks that a SigV4 request without X-Amz-Content-Sha256 gets S3's
// error, which names the header, even when it also has a header it doesn't sign.
func TestMissingContentSHA256(t *testing.T) {
	const missing = "<Code>InvalidRequest</Code><Message>Missing required header for this request: x-amz-content-sha256</Message>"
	router := newTestRouter(&fakeObjectLayer{})

	for _, tt := range []struct {
		name   string
		modify func(r *http.Request)
		status int
		want   string
	}{
		{"signed but missing", func(r *http.Request) {
			r.Header.Del("X-Amz-Content-Sha256")
		}, http.StatusBadRequest, missing},
		{"missing, with an unsigned x-amz header", func(r *http.Request) {
			r.Header.Del("X-Amz-Content-Sha256")
			r.Header.Set("X-Amz-Meta-Foo", "bar")
		}, http.StatusBadRequest, missing},
		{"present, with an unsigned x-amz header", func(r *http.Request) {
			r.Header.Set("X-Amz-Meta-Foo", "bar")
		}, http.StatusForbidden, "<Code>AccessDenied</Code>"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/bucket/key", nil)
			signV4(req, nil, time.Now())
			tt.modify(req)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			require.Equal(t, tt.status, rec.Code, rec.Body.String())
			require.Contains(t, rec.Body.String(), tt.want)
		})
	}
}
