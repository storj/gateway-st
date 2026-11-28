// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package api_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/iotest"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"storj.io/gateway/api"
	"storj.io/gateway/api/apierr"
	"storj.io/gateway/api/objectlayer"
)

func TestErrorLogsRequestID(t *testing.T) {
	core, logs := observer.New(zap.ErrorLevel)
	objectAPI := &fakeObjectLayer{
		listBuckets: func(context.Context) ([]objectlayer.BucketInfo, error) {
			return nil, errors.New("unexpected")
		},
	}
	router := mux.NewRouter()
	api.New(objectAPI, testCredentialsProvider{}, api.Config{}, api.WithLogger(api.NewZapLogger(zap.New(core)))).RegisterHandlers(router)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	signV4(req, nil, time.Now())
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())

	requestID := rec.Header().Get("X-Amz-Request-Id")
	require.NotEmpty(t, requestID)
	require.NotZero(t, logs.Len())
	for _, entry := range logs.All() {
		require.Equal(t, requestID, entry.ContextMap()["amz_request_id"], entry.Message)
		require.Equal(t, "ListBuckets", entry.ContextMap()["operation"], entry.Message)
	}
}

// TestClientAbortIsLoggedAtDebug checks that a client going away while receiving an object is
// logged, but not as a failure of the server.
func TestClientAbortIsLoggedAtDebug(t *testing.T) {
	core, logs := observer.New(zap.DebugLevel)
	objInfo := objectlayer.ObjectInfo{Bucket: "bucket", Name: "key", Size: 10, ETag: "etag"}
	objectAPI := &fakeObjectLayer{
		getObjectNInfo: func(_ context.Context, _, _ string, _ *objectlayer.HTTPRangeSpec, _ http.Header, _ objectlayer.LockType, opts objectlayer.ObjectOptions) (*objectlayer.GetObjectReader, error) {
			return objectlayer.NewGetObjectReader(iotest.ErrReader(context.Canceled), objInfo, opts, func() {})
		},
	}
	router := mux.NewRouter()
	api.New(objectAPI, testCredentialsProvider{}, api.Config{}, api.WithLogger(api.NewZapLogger(zap.New(core)))).RegisterHandlers(router)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/bucket/key", nil)
	signV4(req, nil, time.Now())
	router.ServeHTTP(httptest.NewRecorder(), req)

	entries := logs.All()
	require.Len(t, entries, 1)
	require.Equal(t, zapcore.DebugLevel, entries[0].Level)
	var logged error
	for _, field := range entries[0].Context {
		if field.Key == "error" {
			logged, _ = field.Interface.(error)
		}
	}
	require.ErrorIs(t, logged, context.Canceled)
}

// recordedRequest is what recordingRequestInfo is told about a request.
type recordedRequest struct {
	id, operation, bucket, object, errorCode string
	err                                      error
	// routed is how many times Routed was called.
	routed int
}

type recordedRequestKey struct{}

// recordingRequestInfo records what it's told in the recordedRequest in the request's context.
type recordingRequestInfo struct{}

func record(r *http.Request) *recordedRequest {
	return r.Context().Value(recordedRequestKey{}).(*recordedRequest)
}

func (recordingRequestInfo) Started(r *http.Request, requestID string) {
	record(r).id = requestID
}

func (recordingRequestInfo) Routed(r *http.Request, details api.RequestDetails) {
	rec := record(r)
	rec.operation, rec.bucket, rec.object = details.Operation, details.Bucket, details.Object
	rec.routed++
}

func (recordingRequestInfo) Failed(r *http.Request, errorCode string, err error) {
	rec := record(r)
	rec.errorCode, rec.err = errorCode, err
}

// TestRequestInfo checks that the API tells RequestInfo about each request once.
func TestRequestInfo(t *testing.T) {
	objectAPI := &fakeObjectLayer{
		getBucketLocation: func(ctx context.Context, bucket string) (string, error) {
			return "", objectlayer.BucketNotFound{Bucket: bucket}
		},
	}
	// Middleware that limits PutObject, like edge's concurrency limiter.
	var s3API *api.API
	s3API = api.New(objectAPI, testCredentialsProvider{}, api.Config{}, api.WithRequestInfo(recordingRequestInfo{}), api.WithMiddleware(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if api.Operation(r) == "PutObject" {
				s3API.WriteErrorResponse(w, r, apierr.Response{Code: "SlowDown", HTTPStatusCode: http.StatusTooManyRequests})
				return
			}
			next.ServeHTTP(w, r)
		})
	}))
	router := mux.NewRouter()
	s3API.RegisterHandlers(router)

	serve := func(req *http.Request) (*recordedRequest, *httptest.ResponseRecorder) {
		rec := &recordedRequest{}
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, req.WithContext(context.WithValue(req.Context(), recordedRequestKey{}, rec)))
		require.Equal(t, recorder.Header().Get("X-Amz-Request-Id"), rec.id)
		return rec, recorder
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/bucket?location", nil)
	signV4(req, nil, time.Now())
	rec, recorder := serve(req)
	require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
	require.Equal(t, 1, rec.routed)
	require.Equal(t, "GetBucketLocation", rec.operation)
	require.Equal(t, "bucket", rec.bucket)
	require.Equal(t, "NoSuchBucket", rec.errorCode)
	require.ErrorAs(t, rec.err, new(objectlayer.BucketNotFound))

	// An unsigned request fails before the object layer is called.
	rec, recorder = serve(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/bucket/key", nil))
	require.Equal(t, http.StatusForbidden, recorder.Code, recorder.Body.String())
	require.Equal(t, "GetObject", rec.operation)
	require.Equal(t, "bucket", rec.bucket)
	require.Equal(t, "key", rec.object)
	require.Equal(t, "AccessDenied", rec.errorCode)

	// A request that middleware answers is routed before it runs.
	req = httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/bucket/key", nil)
	req.Header.Set("Content-Length", "0")
	signV4(req, nil, time.Now())
	rec, recorder = serve(req)
	require.Equal(t, http.StatusTooManyRequests, recorder.Code, recorder.Body.String())
	require.Equal(t, "PutObject", rec.operation)
	require.Equal(t, "key", rec.object)
	require.Equal(t, "SlowDown", rec.errorCode)
	require.ErrorIs(t, rec.err, apierr.Response{Code: "SlowDown", HTTPStatusCode: http.StatusTooManyRequests})
	require.Equal(t, 1, rec.routed)

	// The bucket and object are reported unescaped.
	rec, recorder = serve(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/b%75cket/a%20key", nil))
	require.Equal(t, http.StatusForbidden, recorder.Code, recorder.Body.String())
	require.Equal(t, "bucket", rec.bucket)
	require.Equal(t, "a key", rec.object)
	require.Equal(t, 1, rec.routed)

	// A virtual-hosted-style request reports the bucket from the host.
	vhostAPI := api.New(objectAPI, testCredentialsProvider{}, api.Config{Domains: []string{"example.com"}}, api.WithRequestInfo(recordingRequestInfo{}))
	vhostRouter := mux.NewRouter()
	vhostAPI.RegisterHandlers(vhostRouter)
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://bucket.example.com/a%20key", nil)
	rec = &recordedRequest{}
	recorder = httptest.NewRecorder()
	vhostRouter.ServeHTTP(recorder, req.WithContext(context.WithValue(req.Context(), recordedRequestKey{}, rec)))
	require.Equal(t, http.StatusForbidden, recorder.Code, recorder.Body.String())
	require.Equal(t, "GetObject", rec.operation)
	require.Equal(t, "bucket", rec.bucket)
	require.Equal(t, "a key", rec.object)
	require.Equal(t, 1, rec.routed)

	// An unrouted request isn't routed.
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/bucket/key?torrent", nil)
	signV4(req, nil, time.Now())
	rec, recorder = serve(req)
	require.Equal(t, http.StatusMethodNotAllowed, recorder.Code, recorder.Body.String())
	require.Zero(t, rec.routed)
	require.Equal(t, "MethodNotAllowed", rec.errorCode)
}
