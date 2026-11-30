// Copyright (C) 2025 Storj Labs, Inc.
// See LICENSE for copying information.
// This file incorporates code from MinIO Cloud Storage and includes changes made by Storj Labs, Inc.

/*
 * MinIO Cloud Storage, (C) 2015-2020 MinIO, Inc.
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
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/amwolff/awsig"
	"github.com/gorilla/mux"

	"storj.io/gateway/api/apierr"
	"storj.io/gateway/api/objectlayer"
	"storj.io/minio/cmd"
	xhttp "storj.io/minio/cmd/http"
	"storj.io/minio/cmd/logger"
)

// Config contains configuration parameters for an API.
type Config struct {
	// Domains are the domains under which buckets are addressed in virtual-hosted-style requests.
	// When one domain is a subdomain of another, such as example.com and s3.example.com, the
	// longer one wins: b.s3.example.com addresses bucket b, so a bucket named b.s3 can't be
	// addressed under example.com.
	Domains []string

	// CORS is reported by GetBucketCors for every bucket, for a gateway that answers CORS requests
	// for all buckets itself, like edge does. Without it, GetBucketCors answers
	// NoSuchCORSConfiguration like S3 for a bucket without one.
	CORS *CORSConfiguration

	// SlowDownRetryAfter is sent, rounded up to whole seconds, in the Retry-After header of
	// SlowDown errors, which minio's handlers send STORJ_MINIO_RETRY_AFTER in. It isn't sent
	// when zero.
	SlowDownRetryAfter time.Duration
}

// CORSConfiguration is a bucket's Cross-Origin Resource Sharing configuration.
type CORSConfiguration struct {
	XMLName xml.Name   `xml:"http://s3.amazonaws.com/doc/2006-03-01/ CORSConfiguration"`
	Rules   []CORSRule `xml:"CORSRule"`
}

// CORSRule is a rule of a CORSConfiguration, whose elements S3 sends in this order.
type CORSRule struct {
	AllowedHeaders []string `xml:"AllowedHeader"`
	AllowedMethods []string `xml:"AllowedMethod"`
	AllowedOrigins []string `xml:"AllowedOrigin"`
	ExposeHeaders  []string `xml:"ExposeHeader"`
}

// AuthData contains additional auth data provided by awsig.CredentialsProvider.
type AuthData struct {
	AccessKeyID string
}

// API is an S3-compatible HTTP API.
type API struct {
	log       Logger
	objectAPI objectlayer.ObjectLayer
	verifier  verifier

	config         Config
	middleware     []mux.MiddlewareFunc
	anonymousReads bool
}

// New constructs a new S3-compatible HTTP API.
func New(objectAPI objectlayer.ObjectLayer, credsProvider awsig.CredentialsProvider[AuthData], config Config, opts ...Option) *API {
	v2v4 := awsig.NewV2V4(credsProvider, awsig.V4Config{
		Service:                "s3",
		SkipRegionVerification: true,
	})

	api := &API{
		objectAPI: objectAPI,
		verifier:  verifier{v2v4},
		config:    config,
	}

	for _, opt := range opts {
		opt(api)
	}
	if api.log == nil {
		api.log = nopLogger{}
	}

	return api
}

// verifier verifies request signatures. Its Verify refuses POST policy authentication, because
// awsig leaves the policy's expiration and conditions to the caller and only PostObjectHandler
// checks them. PostObjectHandler calls the embedded V2V4's Verify instead.
type verifier struct {
	*awsig.V2V4[AuthData]
}

// Verify verifies r like awsig.V2V4.Verify but fails for POST policy authentication.
func (v verifier) Verify(r *http.Request, virtualHostedBucket string) (awsig.VerifiedRequest[AuthData], error) {
	vr, err := v.V2V4.Verify(r, virtualHostedBucket)
	if err == nil && vr.PostForm() != nil {
		return nil, apierr.CodeAccessDenied
	}
	// S3 uses AuthorizationHeaderMalformed for Signature Version 4 only.
	if errors.Is(err, awsig.ErrAuthorizationHeaderMalformed) && strings.HasPrefix(r.Header.Get(xhttp.Authorization), "AWS ") {
		return nil, apierr.CodeAuthorizationHeaderMalformedV2
	}
	// S3 reports a missing X-Amz-Content-Sha256 before the signed headers and the signature, and
	// names it. awsig checks the signed headers first and reports both as MissingSecurityHeader.
	//
	// TODO: use an awsig error of its own for the missing header once there is one.
	if errors.Is(err, awsig.ErrMissingSecurityHeader) && strings.HasPrefix(r.Header.Get(xhttp.Authorization), "AWS4-HMAC-SHA256 ") &&
		len(r.Header.Values(xhttp.AmzContentSha256)) == 0 {
		return nil, apierr.CodeMissingContentSHA256
	}
	return vr, err
}

// Option is an option for constructing an API.
type Option func(*API)

// WithMiddleware adds middleware that runs for each routed request, after its request ID is set and
// before its handler. With Operation and WriteErrorResponse, it can limit some operations.
func WithMiddleware(middleware ...mux.MiddlewareFunc) Option {
	return func(api *API) {
		api.middleware = append(api.middleware, middleware...)
	}
}

// WithAnonymousReads lets requests without a signature run GetObject, HeadObject, ListObjects,
// ListObjectsV2, HeadBucket and GetBucketLocation, the operations minio's handlers allow anyone for
// a gateway serving a static website. Requests with a signature are still verified.
func WithAnonymousReads() Option {
	return func(api *API) {
		api.anonymousReads = true
	}
}

// verifyRead verifies r for an operation that WithAnonymousReads lets anyone run.
func (api *API) verifyRead(r *http.Request) error {
	if api.anonymousReads && isAnonymous(r) {
		return nil
	}
	_, err := api.verifier.Verify(r, getVirtualHostedBucket(r))
	return err
}

// verifyObjectRead is verifyRead for GetObject and HeadObject, which refuse response header
// overrides in unsigned requests before checking anything else, as S3 does whether or not anyone
// may read the object. Otherwise a public gateway would serve any object with any Content-Type,
// such as text/html, from its own domain.
func (api *API) verifyObjectRead(r *http.Request) error {
	if isAnonymous(r) {
		query := r.URL.Query()
		for param := range responseHeaderOverrides {
			if query.Has(param) {
				return apierr.CodeAnonymousResponseHeaders
			}
		}
	}
	return api.verifyRead(r)
}

// isAnonymous reports whether r has no signature, neither an Authorization header nor a presigned
// URL's query parameters. An empty Authorization header still counts as one, as in minio.
func isAnonymous(r *http.Request) bool {
	if _, ok := r.Header[xhttp.Authorization]; ok {
		return false
	}
	return !slices.ContainsFunc([]string{"X-Amz-Algorithm", "X-Amz-Credential", "X-Amz-Signature", "AWSAccessKeyId", "Signature"}, r.URL.Query().Has)
}

// ErrorCodeTag is the key of the tag of the request's ReqInfo that holds the code of its error
// response, such as NoSuchKey.
const ErrorCodeTag = "error_code"

// newContext fills in the request's ReqInfo for its operation and returns a context with it.
// cmd.NewContext would put a new ReqInfo in the context, which middleware outside the API couldn't
// read.
func newContext(r *http.Request, w http.ResponseWriter) context.Context {
	filled := logger.GetReqInfo(cmd.NewContext(r, w, Operation(r)))
	reqInfo := logger.GetReqInfo(r.Context())
	reqInfo.RemoteHost = filled.RemoteHost
	reqInfo.Host = filled.Host
	reqInfo.UserAgent = filled.UserAgent
	reqInfo.DeploymentID = filled.DeploymentID
	reqInfo.RequestID = filled.RequestID
	reqInfo.API = filled.API
	reqInfo.BucketName = filled.BucketName
	reqInfo.ObjectName = filled.ObjectName
	return logger.SetReqInfo(r.Context(), reqInfo)
}

// fillReqInfo fills in the request's ReqInfo before WithMiddleware's middleware runs, so that a
// request it answers, such as one it limits, has its operation, bucket and object too. Handlers fill
// it in again after unescapeBucket.
func fillReqInfo(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r.WithContext(newContext(r, w)))
	})
}

// Operation returns the S3 operation, such as GetObject, that r is routed to, or "" if it isn't
// routed to one, such as when its route only answers an error.
func Operation(r *http.Request) string {
	if route := mux.CurrentRoute(r); route != nil {
		return route.GetName()
	}
	return ""
}

// RegisterHandlers registers S3-compatible HTTP handlers on the provided router.
//
// Middleware outside the API that puts a ReqInfo from storj.io/minio/cmd/logger in the request's
// context can read it after the handler returns. The handlers fill it in, with the code of an
// error response in its ErrorCodeTag tag, and call the object layer with it.
func (api *API) RegisterHandlers(router *mux.Router) {
	// Like S3, ';' is part of a query key or value rather than a separator, but the Queries
	// matchers split on it, and url.ParseQuery, which awsig and the handlers use, drops pairs that
	// contain it. Middleware runs only after routing, so it's escaped by a matcher, which runs before
	// the matchers of the routes below. That doesn't change the signature, which is computed from
	// the decoded parameters.
	//
	// Headers that a SigV2 presigned URL carries in its query are restored before routing too,
	// because some routes match on headers and awsig only signs headers.
	apiRouter := router.MatcherFunc(escapeQuerySemicolons).MatcherFunc(restoreQueryHeaders).PathPrefix(cmd.SlashSeparator).Subrouter()
	// UseEncodedPath configures the router to match routes using the raw (percent-encoded) form of
	// the request path instead of the unescaped one. This is required because object keys which
	// are present in the URL may contain characters that, when decoded, break request routing.
	// For example, an object key may contain a newline character, which isn't matched by the
	// "." in regular expressions used for route matching. This would cause the the request to be
	// misrouted. (The MinIO issue suggests that more cases exist, but only the newline case has
	// been verified by us.)
	// See: https://github.com/minio/minio/issues/8950
	apiRouter.UseEncodedPath()
	// SkipClean disables path cleaning. This is required because signature verification must use
	// the raw path.
	// See: https://github.com/minio/minio/issues/3256
	// Cleaning happens in the ServeHTTP of the outermost router, so it must be disabled there too.
	router.SkipClean(true)
	apiRouter.SkipClean(true)

	apiRouter.Use(requestIDMiddleware, api.rejectMalformedQuery, fillReqInfo)
	apiRouter.Use(api.middleware...)

	// Middleware only runs for matched routes, so these handlers set the request ID themselves.
	router.NotFoundHandler = requestIDMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		api.writeErrorResponse(w, r, apierr.CodeOperationNotSupported)
	}))
	// TODO: OPTIONS requests (CORS preflight) get MethodNotAllowed. S3 answers them from the
	// bucket's CORS configuration, with 400 when there's none (ceph's test_cors_presigned_*). In
	// production, edge's CorsHandler answers them before this router.
	router.MethodNotAllowedHandler = requestIDMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		api.writeErrorResponse(w, r, apierr.CodeMethodNotAllowed)
	}))

	// Match the most specific domain first so that, with both example.com and s3.example.com
	// configured, b.s3.example.com addresses bucket b rather than b.s3. A host that is itself a
	// configured domain (s3.example.com) addresses no bucket. Host names are case-insensitive, and a
	// fully qualified one may end with a dot.
	domains := make([]string, len(api.config.Domains))
	for i, domain := range api.config.Domains {
		domains[i] = strings.ToLower(domain)
	}
	slices.SortFunc(domains, func(a, b string) int { return len(b) - len(a) })
	notDomain := func(r *http.Request, _ *mux.RouteMatch) bool {
		return !slices.Contains(domains, hostname(r))
	}

	type bucketSubrouter struct {
		*mux.Router
		vHost bool
	}
	var subrouters []bucketSubrouter
	for _, domain := range domains {
		// The domain is a case-insensitive pattern, because mux matches hosts case-sensitively.
		subrouter := apiRouter.Host("{bucket:.+}.{domain:" + caseInsensitivePattern(domain) + `\.?}`).MatcherFunc(notDomain).Subrouter()
		subrouter.Use(withVirtualHostedStyleMiddleware)
		subrouters = append(subrouters, bucketSubrouter{Router: subrouter, vHost: true})
	}
	// A virtual-hosted-style request that no route of its domain matches must not fall through to
	// path-style routing, where its path would address another bucket.
	notVirtualHosted := func(r *http.Request, _ *mux.RouteMatch) bool {
		return !isVirtualHostedHost(hostname(r), domains)
	}
	// Like S3, a path-style request whose path starts with an extra slash addresses an empty bucket
	// name, which is invalid. minio's handlers answered GET // with ListBuckets.
	apiRouter.PathPrefix("//").MatcherFunc(notVirtualHosted).HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		api.writeErrorResponse(w, r, objectlayer.BucketNameInvalid{})
	})
	pathStyleRouter := apiRouter.PathPrefix("/{bucket}").MatcherFunc(notVirtualHosted).Subrouter()
	pathStyleRouter.Use(api.unescapeBucket)
	subrouters = append(subrouters, bucketSubrouter{Router: pathStyleRouter})

	for _, subrouter := range subrouters {
		// Object-level operations
		objRouter := subrouter.Path("/{object:.+}").Subrouter()

		objRouter.Methods(http.MethodPut).Queries("acl", "").HandlerFunc(api.PutObjectAclHandler).Name("PutObjectAcl")
		objRouter.Methods(http.MethodPut).Queries("legal-hold", "").HandlerFunc(api.PutObjectLegalHoldHandler).Name("PutObjectLegalHold")
		objRouter.Methods(http.MethodPut).Queries("retention", "").HandlerFunc(api.PutObjectRetentionHandler).Name("PutObjectRetention")
		objRouter.Methods(http.MethodPut).Queries("tagging", "").HandlerFunc(api.PutObjectTaggingHandler).Name("PutObjectTagging")
		objRouter.Methods(http.MethodPut).Queries("partNumber", "", "uploadId", "").Headers(xhttp.AmzCopySource, "").HandlerFunc(api.UploadPartCopyHandler).Name("UploadPartCopy")
		objRouter.Methods(http.MethodPut).Queries("partNumber", "", "uploadId", "").HandlerFunc(api.UploadPartHandler).Name("UploadPart")
		objRouter.Methods(http.MethodPut).Queries("partNumber", "").HandlerFunc(api.errorHandler(apierr.CodePartNumberWithoutUploadID))
		objRouter.Methods(http.MethodPut).MatcherFunc(withoutSubresources()).Headers(xhttp.AmzCopySource, "").HandlerFunc(api.CopyObjectHandler).Name("CopyObject")
		objRouter.Methods(http.MethodPut).MatcherFunc(withoutSubresources()).HandlerFunc(api.PutObjectHandler).Name("PutObject")

		objRouter.Methods(http.MethodHead).HandlerFunc(api.HeadObjectHandler).Name("HeadObject")

		objRouter.Methods(http.MethodGet).Queries("uploadId", "").HandlerFunc(api.ListPartsHandler).Name("ListParts")
		objRouter.Methods(http.MethodGet).Queries("acl", "").HandlerFunc(api.GetObjectAclHandler).Name("GetObjectAcl")
		objRouter.Methods(http.MethodGet).Queries("attributes", "").HandlerFunc(api.GetObjectAttributesHandler).Name("GetObjectAttributes")
		objRouter.Methods(http.MethodGet).Queries("legal-hold", "").HandlerFunc(api.GetObjectLegalHoldHandler).Name("GetObjectLegalHold")
		objRouter.Methods(http.MethodGet).Queries("tagging", "").HandlerFunc(api.GetObjectTaggingHandler).Name("GetObjectTagging")
		objRouter.Methods(http.MethodGet).Queries("retention", "").HandlerFunc(api.GetObjectRetentionHandler).Name("GetObjectRetention")
		objRouter.Methods(http.MethodGet).MatcherFunc(withoutSubresources("partNumber")).HandlerFunc(api.GetObjectHandler).Name("GetObject")

		objRouter.Methods(http.MethodDelete).Queries("uploadId", "").HandlerFunc(api.AbortMultipartUploadHandler).Name("AbortMultipartUpload")
		objRouter.Methods(http.MethodDelete).Queries("tagging", "").HandlerFunc(api.DeleteObjectTaggingHandler).Name("DeleteObjectTagging")
		objRouter.Methods(http.MethodDelete).MatcherFunc(withoutSubresources()).HandlerFunc(api.DeleteObjectHandler).Name("DeleteObject")

		objRouter.Methods(http.MethodPost).Queries("uploads", "").HandlerFunc(api.CreateMultipartUploadHandler).Name("CreateMultipartUpload")
		objRouter.Methods(http.MethodPost).Queries("uploadId", "").HandlerFunc(api.CompleteMultipartUploadHandler).Name("CompleteMultipartUpload")

		// Like S3, an object's website subresource is its bucket's.
		subrouter.Methods(http.MethodGet).Queries("website", "").HandlerFunc(api.GetBucketWebsiteHandler).Name("GetBucketWebsite")
		subrouter.Methods(http.MethodDelete).Queries("website", "").HandlerFunc(api.DeleteBucketWebsiteHandler).Name("DeleteBucketWebsite")

		// Registered after the object-level operations so that they only match bucket-level requests.
		api.registerUnsupportedHandlers(subrouter.Router)

		// Bucket-level operations
		bucketRouter := subrouter.MatcherFunc(bucketPathMatcher(subrouter.vHost)).Subrouter()

		bucketRouter.Methods(http.MethodPost).Queries("uploads", "").HandlerFunc(api.errorHandler(apierr.CodeInvalidURI))
		bucketRouter.Methods(http.MethodPost).Queries("uploadId", "").HandlerFunc(api.errorHandler(apierr.CodeInvalidURI))
		bucketRouter.Queries("uploadId", "").HandlerFunc(api.errorHandler(apierr.CodeKeyMustBeSpecified))
		bucketRouter.Queries("partNumber", "").HandlerFunc(api.errorHandler(apierr.CodeKeyMustBeSpecified))

		bucketRouter.Methods(http.MethodPut).Queries("acl", "").HandlerFunc(api.PutBucketAclHandler).Name("PutBucketAcl")
		bucketRouter.Methods(http.MethodPut).Queries("notification", "").HandlerFunc(api.PutBucketNotificationConfigurationHandler).Name("PutBucketNotificationConfiguration")
		bucketRouter.Methods(http.MethodPut).Queries("object-lock", "").HandlerFunc(api.PutObjectLockConfigurationHandler).Name("PutObjectLockConfiguration")
		bucketRouter.Methods(http.MethodPut).Queries("tagging", "").HandlerFunc(api.PutBucketTaggingHandler).Name("PutBucketTagging")
		bucketRouter.Methods(http.MethodPut).Queries("versioning", "").HandlerFunc(api.PutBucketVersioningHandler).Name("PutBucketVersioning")
		bucketRouter.Methods(http.MethodPut).MatcherFunc(withoutSubresources()).HandlerFunc(api.CreateBucketHandler).Name("CreateBucket")

		bucketRouter.Methods(http.MethodHead).HandlerFunc(api.HeadBucketHandler).Name("HeadBucket")

		bucketRouter.Methods(http.MethodGet).Queries("accelerate", "").HandlerFunc(api.GetBucketAccelerateHandler).Name("GetBucketAccelerate")
		bucketRouter.Methods(http.MethodGet).Queries("acl", "").HandlerFunc(api.GetBucketAclHandler).Name("GetBucketAcl")
		bucketRouter.Methods(http.MethodGet).Queries("cors", "").HandlerFunc(api.GetBucketCorsHandler).Name("GetBucketCors")
		bucketRouter.Methods(http.MethodGet).Queries("location", "").HandlerFunc(api.GetBucketLocationHandler).Name("GetBucketLocation")
		bucketRouter.Methods(http.MethodGet).Queries("logging", "").HandlerFunc(api.GetBucketLoggingHandler).Name("GetBucketLogging")
		bucketRouter.Methods(http.MethodGet).Queries("notification", "").HandlerFunc(api.GetBucketNotificationConfigurationHandler).Name("GetBucketNotificationConfiguration")
		bucketRouter.Methods(http.MethodGet).Queries("object-lock", "").HandlerFunc(api.GetObjectLockConfigurationHandler).Name("GetObjectLockConfiguration")
		bucketRouter.Methods(http.MethodGet).Queries("policyStatus", "").HandlerFunc(api.GetBucketPolicyStatusHandler).Name("GetBucketPolicyStatus")
		bucketRouter.Methods(http.MethodGet).Queries("requestPayment", "").HandlerFunc(api.GetBucketRequestPaymentHandler).Name("GetBucketRequestPayment")
		bucketRouter.Methods(http.MethodGet).Queries("tagging", "").HandlerFunc(api.GetBucketTaggingHandler).Name("GetBucketTagging")
		bucketRouter.Methods(http.MethodGet).Queries("versioning", "").HandlerFunc(api.GetBucketVersioningHandler).Name("GetBucketVersioning")

		bucketRouter.Methods(http.MethodGet).HandlerFunc(api.ListMultipartUploadsHandler).Queries("uploads", "").Name("ListMultipartUploads")
		bucketRouter.Methods(http.MethodGet).HandlerFunc(api.ListObjectVersionsHandler).Queries("versions", "").Name("ListObjectVersions")
		// Like S3, only a list-type of exactly 2 selects ListObjectsV2, and any other value, even an
		// empty one, lists like ListObjects.
		bucketRouter.Methods(http.MethodGet).MatcherFunc(isListObjectsV2).HandlerFunc(api.ListObjectsV2Handler).Name("ListObjectsV2")
		bucketRouter.Methods(http.MethodGet).MatcherFunc(withoutSubresources("list-type")).HandlerFunc(api.ListObjectsHandler).Name("ListObjects")

		bucketRouter.Methods(http.MethodPost).MatcherFunc(withoutSubresources()).HeadersRegexp(xhttp.ContentType, "(?i)^multipart/form-data").HandlerFunc(api.PostObjectHandler).Name("PostObject")
		bucketRouter.Methods(http.MethodPost).Queries("delete", "").HandlerFunc(api.DeleteObjectsHandler).Name("DeleteObjects")

		bucketRouter.Methods(http.MethodDelete).Queries("tagging", "").HandlerFunc(api.DeleteBucketTaggingHandler).Name("DeleteBucketTagging")
		bucketRouter.Methods(http.MethodDelete).MatcherFunc(withoutSubresources()).HandlerFunc(api.DeleteBucketHandler).Name("DeleteBucket")
	}

	// Storj's extensions, which are routed before ListBuckets because their keys aren't S3
	// subresources.
	apiRouter.Methods(http.MethodGet).Path(cmd.SlashSeparator).MatcherFunc(notVirtualHosted).Queries("attribution", "").HandlerFunc(api.ListBucketsWithAttributionHandler).Name("ListBucketsWithAttribution")
	apiRouter.Methods(http.MethodGet).Path(cmd.SlashSeparator).MatcherFunc(notVirtualHosted).Queries("licenses", "").HandlerFunc(api.ListLicensesHandler).Name("ListLicenses")

	apiRouter.Methods(http.MethodGet).Path(cmd.SlashSeparator).MatcherFunc(notVirtualHosted).MatcherFunc(withoutSubresources()).HandlerFunc(api.ListBucketsHandler).Name("ListBuckets")
}

// isListObjectsV2 is a matcher for requests with a list-type of 2. Like S3, it only looks at the
// first list-type parameter.
func isListObjectsV2(r *http.Request, _ *mux.RouteMatch) bool {
	return r.URL.Query().Get("list-type") == "2"
}

// amzID2 is the header carrying the extended request ID.
const amzID2 = "x-amz-id-2"

// escapeQuerySemicolons is a matcher that always matches and escapes ';' in the query.
func escapeQuerySemicolons(r *http.Request, _ *mux.RouteMatch) bool {
	if strings.Contains(r.URL.RawQuery, ";") {
		r.URL.RawQuery = strings.ReplaceAll(r.URL.RawQuery, ";", "%3B")
	}
	return true
}

// restoreQueryHeaders is a matcher that always matches and, for a SigV2 presigned request, sets
// the x-amz-*, Content-Type and Content-MD5 headers that botocore's HmacV1QueryAuth moves into the
// query. S3 signs them like headers, but awsig only signs the request's headers, so restoring them
// before verification is what gets them signed. The handlers then use them as headers, such as by
// verifying Content-MD5 or rejecting x-amz-acl. A header that's already set isn't changed, and a
// key with several values or an invalid value is left alone: it stays unsigned in the query, where
// the handlers don't read it.
func restoreQueryHeaders(r *http.Request, _ *mux.RouteMatch) bool {
	if r.Header.Get(xhttp.Authorization) != "" {
		return true
	}
	query := r.URL.Query()
	if !query.Has("AWSAccessKeyId") || !query.Has("Signature") {
		return true
	}
	for key, values := range query {
		name := strings.ToLower(key)
		if !strings.HasPrefix(name, "x-amz-") && name != "content-type" && name != "content-md5" {
			continue
		}
		if len(values) != 1 || r.Header.Get(name) != "" || strings.ContainsFunc(values[0], func(c rune) bool {
			return c < ' ' && c != '\t' || c == 0x7f
		}) {
			continue
		}
		r.Header.Set(name, strings.TrimSpace(values[0]))
	}
	return true
}

// rejectMalformedQuery rejects requests whose query url.ParseQuery can't parse, such as ones with
// invalid escapes, so that the router's matchers and the handlers see the same parameters.
func (api *API) rejectMalformedQuery(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := url.ParseQuery(r.URL.RawQuery); err != nil {
			api.writeErrorResponse(w, r, apierr.CodeInvalidURI)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// unescapeBucket unescapes the bucket of path-style requests, which the router matches against the
// escaped path.
func (api *API) unescapeBucket(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		vars := mux.Vars(r)
		bucket, err := url.PathUnescape(vars["bucket"])
		if err != nil {
			api.writeErrorResponse(w, r, apierr.CodeInvalidURI)
			return
		}
		vars["bucket"] = bucket
		next.ServeHTTP(w, mux.SetURLVars(r, vars))
	})
}

func requestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var id [8]byte
		var hostID [32]byte
		_, _ = rand.Read(id[:]) // never returns an error
		_, _ = rand.Read(hostID[:])
		requestID := strings.ToUpper(hex.EncodeToString(id[:]))
		w.Header().Set(xhttp.AmzRequestID, requestID)
		w.Header().Set(amzID2, base64.StdEncoding.EncodeToString(hostID[:]))
		// Handlers log with the request, so the request ID must be in its context. A ReqInfo that
		// middleware outside the API put there is reused, so that it can read what handlers fill in.
		reqInfo := logger.GetReqInfo(r.Context())
		reqInfo.RequestID = requestID
		r = r.WithContext(logger.SetReqInfo(r.Context(), reqInfo))
		if r.Body != nil && r.Body != http.NoBody {
			body := &trackedBody{ReadCloser: r.Body, contentLength: r.ContentLength}
			r.Body = body
			w = &closeUnreadWriter{ResponseWriter: w, body: body}
		}
		next.ServeHTTP(w, r)
	})
}

// caseInsensitivePattern returns a regular expression that matches s case-insensitively. It spells
// out each letter as a character class instead of using (?i), because mux only ignores the port of
// a host when the host pattern has no ':'.
func caseInsensitivePattern(s string) string {
	var b strings.Builder
	for _, r := range s {
		if lower, upper := unicode.ToLower(r), unicode.ToUpper(r); lower != upper {
			b.WriteString("[")
			b.WriteRune(lower)
			b.WriteRune(upper)
			b.WriteString("]")
		} else {
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	return b.String()
}

// hostname returns the request's host name in lowercase, without the port and the trailing dot of
// a fully qualified name.
func hostname(r *http.Request) string {
	host := (&url.URL{Host: r.Host}).Hostname()
	return strings.TrimSuffix(strings.ToLower(host), ".")
}

// isVirtualHostedHost returns whether host, as returned by hostname, addresses a bucket as a
// subdomain of one of domains, which must be lowercase.
func isVirtualHostedHost(host string, domains []string) bool {
	if slices.Contains(domains, host) {
		return false
	}
	for _, domain := range domains {
		if strings.HasSuffix(host, "."+domain) {
			return true
		}
	}
	return false
}

// bucketPathMatcher matches requests whose path addresses a bucket rather than an object:
// "/" for virtual-hosted-style requests and "/bucket" or "/bucket/" for path-style ones.
func bucketPathMatcher(vHost bool) mux.MatcherFunc {
	return func(r *http.Request, _ *mux.RouteMatch) bool {
		p := r.URL.EscapedPath()
		if vHost {
			return p == "/"
		}
		return !strings.Contains(strings.TrimSuffix(strings.TrimPrefix(p, "/"), "/"), "/")
	}
}

// subresources are the S3 subresource query keys. A catch-all route must not serve a request
// carrying one it doesn't own: DELETE /bucket/key?retention must not delete the object.
// It's a deny-list because presigned URLs and SDKs add arbitrary parameters (X-Amz-*, x-id).
var subresources = []string{
	"acl", "attributes", "legal-hold", "retention", "tagging", "uploads", "uploadId", "partNumber",
	"versions", "versioning", "notification", "object-lock", "location", "policyStatus", "policy",
	"cors", "accelerate", "logging", "requestPayment", "lifecycle", "encryption", "replication",
	"website", "ownershipControls", "publicAccessBlock", "metrics", "analytics", "inventory",
	"intelligent-tiering", "restore", "select", "annotation", "renameObject", "metadataTable",
	"metadataConfiguration", "metadataInventoryTable", "metadataJournalTable",
	"metadataAnnotationTable", "abac", "session", "torrent", "list-type", "delete",
}

// withoutSubresources matches requests whose query has no subresource key other than owned.
// Requests it rejects fall through to the MethodNotAllowed or NotFound handler.
func withoutSubresources(owned ...string) mux.MatcherFunc {
	return func(r *http.Request, _ *mux.RouteMatch) bool {
		for key := range r.URL.Query() {
			if slices.Contains(subresources, key) && !slices.Contains(owned, key) {
				return false
			}
		}
		return true
	}
}

func (api *API) errorHandler(code apierr.Code) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		api.writeErrorResponse(w, r, code)
	}
}

type contextKey int

const isVHostKey contextKey = iota

func withVirtualHostedStyleMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := context.WithValue(r.Context(), isVHostKey, struct{}{})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func getVirtualHostedBucket(r *http.Request) string {
	if r.Context().Value(isVHostKey) != nil {
		return mux.Vars(r)["bucket"]
	}
	return ""
}

// WithVirtualHostedStyle returns a new context that indicates that the request is
// using a virtual-hosted-style URL, where the bucket name is part of the subdomain.
// This is intended to be used in tests.
func WithVirtualHostedStyle(ctx context.Context) context.Context {
	return context.WithValue(ctx, isVHostKey, struct{}{})
}

var unsupportedEndpoints = []struct {
	query   string
	methods []string
}{
	{
		query:   "encryption",
		methods: []string{http.MethodPut, http.MethodGet, http.MethodDelete},
	},
	{
		query:   "lifecycle",
		methods: []string{http.MethodPut, http.MethodGet, http.MethodDelete},
	},
	{
		query:   "policy",
		methods: []string{http.MethodPut, http.MethodGet, http.MethodDelete},
	},
	{
		query:   "replication",
		methods: []string{http.MethodPut, http.MethodGet, http.MethodDelete},
	},
	{
		query:   "website",
		methods: []string{http.MethodPut},
	},
	{
		query:   "ownershipControls",
		methods: []string{http.MethodPut, http.MethodGet, http.MethodDelete},
	},
	{
		query:   "publicAccessBlock",
		methods: []string{http.MethodPut, http.MethodGet, http.MethodDelete},
	},
	{
		query:   "metrics",
		methods: []string{http.MethodPut, http.MethodGet, http.MethodDelete},
	},
	{
		query:   "analytics",
		methods: []string{http.MethodPut, http.MethodGet, http.MethodDelete},
	},
	{
		query:   "inventory",
		methods: []string{http.MethodPut, http.MethodGet, http.MethodDelete},
	},
	{
		query:   "intelligent-tiering",
		methods: []string{http.MethodPut, http.MethodGet, http.MethodDelete},
	},
	{
		query:   "restore",
		methods: []string{http.MethodPost},
	},
	{
		query:   "select",
		methods: []string{http.MethodPost},
	},
	// GET requests for the following are served by dedicated handlers.
	{
		query:   "cors",
		methods: []string{http.MethodPut, http.MethodDelete},
	},
	{
		query:   "accelerate",
		methods: []string{http.MethodPut, http.MethodDelete},
	},
	{
		query:   "logging",
		methods: []string{http.MethodPut, http.MethodDelete},
	},
	{
		query:   "requestPayment",
		methods: []string{http.MethodPut, http.MethodDelete},
	},
	{
		query:   "metadataTable",
		methods: []string{http.MethodPost, http.MethodDelete},
	},
	{
		query:   "metadataConfiguration",
		methods: []string{http.MethodPost, http.MethodDelete},
	},
}

func (api *API) registerUnsupportedHandlers(router *mux.Router) {
	for _, endpoint := range unsupportedEndpoints {
		// The slice of methods is required to be cloned because the mux library
		// modifies it (specifically, it replaces each method with its uppercase form).
		// Concurrent tests may each call registerUnsupportedHandlers, and if one or
		// more modifies the same slice that the others access, a data race occurs.
		methods := slices.Clone(endpoint.methods)
		router.Methods(methods...).Queries(endpoint.query, "").HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			api.writeErrorResponse(w, r, apierr.CodeOperationNotSupported)
		})
	}
}
