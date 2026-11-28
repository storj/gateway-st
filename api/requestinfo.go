// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package api

import (
	"context"
	"net/http"
)

// RequestInfo is told what the API learns about each request, so that code outside the API, such
// as logging middleware, can record it, for example in a value that it put in the request's
// context.
type RequestInfo interface {
	// Started is called with the request's ID before the request is routed.
	Started(r *http.Request, requestID string)
	// Routed is called once the request's operation, bucket and object are known, before
	// WithMiddleware's middleware runs. It isn't called for a request that isn't routed to an
	// operation.
	Routed(r *http.Request, details RequestDetails)
	// Failed is called with the code of the request's error response and the error that it
	// answers.
	Failed(r *http.Request, errorCode string, err error)
}

// WithRequestInfo returns an option for constructing an API that tells info about each request.
// Without it, nothing outside the API learns the requests' details, such as their error codes.
func WithRequestInfo(info RequestInfo) Option {
	return func(api *API) {
		api.requestInfo = info
	}
}

// RequestDetails are what a request is routed to.
type RequestDetails struct {
	// Operation is the S3 operation, such as GetObject.
	Operation string
	// Bucket is the bucket, unescaped if it's validly escaped.
	Bucket string
	// Object is the object key, unescaped if it's validly escaped.
	Object string
}

type nopRequestInfo struct{}

func (nopRequestInfo) Started(*http.Request, string) {}

func (nopRequestInfo) Routed(*http.Request, RequestDetails) {}

func (nopRequestInfo) Failed(*http.Request, string, error) {}

// logDetails are what the API's own logging records about a request.
type logDetails struct {
	id        string
	operation string
}

type logDetailsKey struct{}

func withLogDetails(ctx context.Context, details logDetails) context.Context {
	return context.WithValue(ctx, logDetailsKey{}, details)
}

func logDetailsFrom(ctx context.Context) (logDetails, bool) {
	details, ok := ctx.Value(logDetailsKey{}).(logDetails)
	return details, ok
}
