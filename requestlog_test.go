// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"storj.io/gateway/api"
	"storj.io/gateway/api/objectlayer"
)

func TestLogRequests(t *testing.T) {
	serve := func(handler http.HandlerFunc) (observer.LoggedEntry, *httptest.ResponseRecorder) {
		core, logs := observer.New(zap.DebugLevel)
		rec := httptest.NewRecorder()
		logRequests(zap.New(core), handler).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/bucket/key", nil))
		require.Equal(t, 1, logs.Len())
		return logs.All()[0], rec
	}

	var info requestInfo
	entry, _ := serve(func(w http.ResponseWriter, r *http.Request) {
		info.Started(r, "ID")
		info.Routed(r, api.RequestDetails{Operation: "GetObject", Bucket: "bucket", Object: "key"})
		info.Failed(r, "NoSuchKey", objectlayer.ObjectNotFound{Bucket: "bucket", Object: "key"})
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("body"))
	})
	require.Equal(t, zapcore.DebugLevel, entry.Level)
	require.Equal(t, "response", entry.Message)
	fields := entry.ContextMap()
	require.Equal(t, int64(http.StatusNotFound), fields["status"])
	require.Equal(t, int64(4), fields["response_size"])
	require.Equal(t, "ID", fields["amz_request_id"])
	require.Equal(t, "GetObject", fields["operation"])
	require.Equal(t, "bucket", fields["bucket"])
	require.Equal(t, "key", fields["object"])
	require.Equal(t, "NoSuchKey", fields["error_code"])
	require.Equal(t, objectlayer.ObjectNotFound{Bucket: "bucket", Object: "key"}.Error(), fields["error"])

	// A response without WriteHeader is 200, and the keep-alive of CompleteMultipartUpload can
	// flush it.
	entry, rec := serve(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("<"))
		w.(http.Flusher).Flush()
	})
	require.Equal(t, int64(http.StatusOK), entry.ContextMap()["status"])
	require.NotContains(t, entry.ContextMap(), "error_code")
	require.True(t, rec.Flushed)

	for status, level := range map[int]zapcore.Level{
		http.StatusNotImplemented:      zapcore.WarnLevel,
		http.StatusInternalServerError: zapcore.ErrorLevel,
		http.StatusServiceUnavailable:  zapcore.ErrorLevel,
	} {
		entry, _ := serve(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status) })
		require.Equal(t, level, entry.Level, status)
	}
}
