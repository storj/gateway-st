// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package main

import (
	"context"
	"net/http"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"storj.io/gateway/api"
)

type requestLogKey struct{}

// requestLog is what the api package tells requestInfo about a request, for its log line.
type requestLog struct {
	requestID, operation, bucket, object, errorCode string
	err                                             error
}

// requestInfo records what the api package learns about each request in its requestLog.
type requestInfo struct{}

// Started implements api.RequestInfo.
func (requestInfo) Started(r *http.Request, requestID string) {
	if log, ok := r.Context().Value(requestLogKey{}).(*requestLog); ok {
		log.requestID = requestID
	}
}

// Routed implements api.RequestInfo.
func (requestInfo) Routed(r *http.Request, details api.RequestDetails) {
	if log, ok := r.Context().Value(requestLogKey{}).(*requestLog); ok {
		log.operation, log.bucket, log.object = details.Operation, details.Bucket, details.Object
	}
}

// Failed implements api.RequestInfo.
func (requestInfo) Failed(r *http.Request, errorCode string, err error) {
	if log, ok := r.Context().Value(requestLogKey{}).(*requestLog); ok {
		log.errorCode, log.err = errorCode, err
	}
}

// logRequests logs a line for each request that next serves, with what requestInfo learns about
// it: at debug level, or warn for 501 Not Implemented and error for other server errors.
func logRequests(log *zap.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		var reqLog requestLog
		sw := &statusWriter{ResponseWriter: w}
		next.ServeHTTP(sw, r.WithContext(context.WithValue(r.Context(), requestLogKey{}, &reqLog)))

		status := sw.status
		if status == 0 {
			status = http.StatusOK
		}
		ce := log.Check(statusLevel(status), "response")
		if ce == nil {
			return
		}
		fields := []zapcore.Field{
			zap.String("method", r.Method),
			zap.Int("status", status),
			zap.Int64("response_size", sw.written),
			zap.Duration("duration", time.Since(start)),
			zap.String("amz_request_id", reqLog.requestID),
			zap.String("operation", reqLog.operation),
			zap.String("bucket", reqLog.bucket),
			zap.String("object", reqLog.object),
			zap.String("remote_addr", r.RemoteAddr),
			zap.String("user_agent", r.UserAgent()),
		}
		if reqLog.errorCode != "" {
			fields = append(fields, zap.String("error_code", reqLog.errorCode))
		}
		if reqLog.err != nil {
			fields = append(fields, zap.Error(reqLog.err))
		}
		ce.Write(fields...)
	})
}

func statusLevel(status int) zapcore.Level {
	switch {
	case status == http.StatusNotImplemented:
		return zapcore.WarnLevel
	case status >= 500:
		return zapcore.ErrorLevel
	default:
		return zapcore.DebugLevel
	}
}

// statusWriter records the status and size of a response.
type statusWriter struct {
	http.ResponseWriter
	status  int
	written int64
}

// WriteHeader implements http.ResponseWriter.
func (w *statusWriter) WriteHeader(status int) {
	// Informational responses, such as 100 Continue, come before the final one.
	if w.status == 0 && status >= 200 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

// Write implements http.ResponseWriter.
func (w *statusWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(p)
	w.written += int64(n)
	return n, err
}

// Flush implements http.Flusher, which the keep-alive of CompleteMultipartUpload needs.
func (w *statusWriter) Flush() {
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
