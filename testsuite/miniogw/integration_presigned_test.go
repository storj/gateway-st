// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package miniogw_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base64"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"
	"github.com/zeebo/errs"
	"go.uber.org/zap"

	"storj.io/common/macaroon"
	"storj.io/common/testcontext"
	"storj.io/common/testrand"
	"storj.io/storj/private/testplanet"
)

// TestPresignedObject checks presigned URLs against what S3 answered to the same requests.
func TestPresignedObject(t *testing.T) {
	runIntegrationTest(t, presignedPlanetConfig, func(ctx *testcontext.Context, t *testing.T, planet *testplanet.Planet, gw *testGateway) {
		client := gw.client(t)

		bucket, lockBucket := testrand.BucketName(), testrand.BucketName()
		require.NoError(t, createBucket(ctx, client, bucket, false, false))
		require.NoError(t, createBucket(ctx, client, lockBucket, true, true))

		for _, presigner := range presigners(ctx, t, client) {
			version := string(presigner.version())
			t.Run(version, func(t *testing.T) {
				testPresigned(ctx, t, presignedTest{
					client:     client,
					served:     gw.kind,
					bucket:     bucket,
					lockBucket: lockBucket,
					prefix:     version + "/",
					presigner:  presigner,
				})
			})
		}
	})
}

// presignedPlanetConfig is the testplanet of the presigned URL tests. Its API keys allow object lock.
var presignedPlanetConfig = testplanet.Config{
	SatelliteCount: 1, StorageNodeCount: 0, UplinkCount: 1,
	Reconfigure: testplanet.Reconfigure{
		Uplink: func(log *zap.Logger, index int, config *testplanet.UplinkConfig) {
			config.APIKeyVersion = macaroon.APIKeyVersionObjectLock
		},
	},
}

// presignedTest is what testPresigned checks.
type presignedTest struct {
	// client reads and writes the objects that the URLs don't.
	client *s3.Client
	// served is the handler set that serves the URLs.
	served     gatewayKind
	bucket     string
	lockBucket string // with object lock enabled
	// prefix starts every key.
	prefix    string
	presigner presigner
}

// testPresigned checks the URLs that tc.presigner signs.
func testPresigned(ctx context.Context, t *testing.T, tc presignedTest) {
	client, served, bucket, lockBucket, prefix, presigner := tc.client, tc.served, tc.bucket, tc.lockBucket, tc.prefix, tc.presigner
	isV4 := presigner.version() == sigV4

	presign := func(t *testing.T, in presignInput) presignedRequest {
		if in.bucket == "" {
			in.bucket = bucket
		}
		if in.expires == 0 {
			in.expires = time.Hour
		}
		return presigner.presign(ctx, t, in)
	}
	putPhoto := func(key string) presignInput {
		return presignInput{method: http.MethodPut, key: key, header: http.Header{
			"Content-Type":      {"image/jpeg"},
			"X-Amz-Meta-Camera": {"front-door"},
		}}
	}
	get := func(key string) presignInput {
		return presignInput{method: http.MethodGet, key: key}
	}

	requireOK := func(t *testing.T, resp httpResponse) {
		t.Helper()
		require.Equal(t, http.StatusOK, resp.status, string(resp.body))
	}
	requireNoObject := func(t *testing.T, bucket, key string) {
		t.Helper()
		_, err := getObject(ctx, client, bucket, key, "")
		requireS3Error(t, err, http.StatusNotFound, "NoSuchKey")
	}
	putPlain := func(t *testing.T, key string, data []byte) {
		t.Helper()
		_, err := putObject(ctx, client, bucket, key, bytes.NewReader(data))
		require.NoError(t, err)
	}

	t.Run("round trip", func(t *testing.T) {
		key, data := prefix+"round-trip", testrand.BytesInt(100)

		resp := sendPresigned(ctx, t, presign(t, putPhoto(key)), data)
		requireOK(t, resp)
		etag := quotedMD5(data)
		require.Equal(t, etag, resp.header.Get("ETag"))

		resp = sendPresigned(ctx, t, presign(t, get(key)), nil)
		requireOK(t, resp)
		require.Equal(t, data, resp.body)
		require.Equal(t, etag, resp.header.Get("ETag"))
		require.Equal(t, "image/jpeg", resp.header.Get("Content-Type"))
		require.Equal(t, "front-door", resp.header.Get("X-Amz-Meta-Camera"))
	})

	t.Run("expired", func(t *testing.T) {
		key := prefix + "expired"
		in := putPhoto(key)
		in.clockOffset, in.expires = -2*time.Hour, time.Hour
		resp := sendPresigned(ctx, t, presign(t, in), testrand.BytesInt(100))
		requireErrorResponse(t, resp, http.StatusForbidden, "AccessDenied")
		requireNoObject(t, bucket, key)

		putPlain(t, key, testrand.BytesInt(100))
		in = get(key)
		in.clockOffset, in.expires = -2*time.Hour, time.Hour
		resp = sendPresigned(ctx, t, presign(t, in), nil)
		requireErrorResponse(t, resp, http.StatusForbidden, "AccessDenied")
	})

	// The signer's clock can be off from the gateway's. S3 refuses a V4 URL dated more than 15
	// minutes ahead even within its expiry. A V2 URL only says when it expires.
	t.Run("clock skew", func(t *testing.T) {
		key := prefix + "skew"
		putPlain(t, key, testrand.BytesInt(100))

		for _, tc := range []struct {
			offset time.Duration
			valid  bool
		}{
			{offset: 14 * time.Minute, valid: true},
			{offset: 16 * time.Minute, valid: !isV4},
			{offset: -time.Hour, valid: true},
		} {
			in := get(key)
			in.clockOffset, in.expires = tc.offset, 2*time.Hour
			resp := sendPresigned(ctx, t, presign(t, in), nil)
			if tc.valid {
				require.Equal(t, http.StatusOK, resp.status, "offset %s: %s", tc.offset, resp.body)
			} else {
				requireErrorResponse(t, resp, http.StatusForbidden, "AccessDenied")
			}
		}
	})

	t.Run("signature mismatch", func(t *testing.T) {
		key := prefix + "bad-signature"
		put := presign(t, putPhoto(key))
		put.tamper(t)
		resp := sendPresigned(ctx, t, put, testrand.BytesInt(100))
		requireErrorResponse(t, resp, http.StatusForbidden, "SignatureDoesNotMatch")
		requireNoObject(t, bucket, key)

		putPlain(t, key, testrand.BytesInt(100))
		get := presign(t, get(key))
		get.tamper(t)
		resp = sendPresigned(ctx, t, get, nil)
		requireErrorResponse(t, resp, http.StatusForbidden, "SignatureDoesNotMatch")
	})

	t.Run("signed header changed", func(t *testing.T) {
		key := prefix + "changed-header"
		put := presign(t, putPhoto(key))
		put.header.Set("Content-Type", "text/html")
		resp := sendPresigned(ctx, t, put, testrand.BytesInt(100))
		requireErrorResponse(t, resp, http.StatusForbidden, "SignatureDoesNotMatch")
		requireNoObject(t, bucket, key)
	})

	// A URL signs only some of the headers sent with it. S3 refuses x-amz-* headers that a V4 URL
	// doesn't sign, and a V2 URL signs Content-Type and every x-amz-* header sent, but other headers
	// can be added.
	t.Run("unsigned headers", func(t *testing.T) {
		retainUntil := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
		for _, unsigned := range []struct {
			name   string
			header http.Header
		}{
			{name: "metadata", header: http.Header{"X-Amz-Meta-Extra": {"a"}}},
			{name: "tagging", header: http.Header{"X-Amz-Tagging": {"a=b"}}},
			{name: "retention", header: http.Header{
				"X-Amz-Object-Lock-Mode":              {"COMPLIANCE"},
				"X-Amz-Object-Lock-Retain-Until-Date": {retainUntil},
			}},
			{name: "legal-hold", header: http.Header{"X-Amz-Object-Lock-Legal-Hold": {"ON"}}},
		} {
			key := prefix + "unsigned-" + unsigned.name
			in := putPhoto(key)
			in.bucket = lockBucket
			put := presign(t, in)
			maps.Copy(put.header, unsigned.header)
			resp := sendPresigned(ctx, t, put, testrand.BytesInt(100))
			switch {
			case !isV4:
				requireErrorResponse(t, resp, http.StatusForbidden, "SignatureDoesNotMatch")
				requireNoObject(t, lockBucket, key)
			case served == binaryGateway:
				// minio's handlers apply x-amz-* headers that a V4 URL doesn't sign, so a URL's holder
				// can lock the object.
				require.Equal(t, http.StatusOK, resp.status, "%s: %s", unsigned.name, resp.body)
			default:
				requireErrorResponse(t, resp, http.StatusForbidden, "AccessDenied")
				requireNoObject(t, lockBucket, key)
			}
		}

		key, data := prefix+"unsigned-cache-control", testrand.BytesInt(100)
		put := presign(t, putPhoto(key))
		put.header.Set("Cache-Control", "no-cache")
		requireOK(t, sendPresigned(ctx, t, put, data))
		head, err := headObject(ctx, client, bucket, key, "")
		require.NoError(t, err)
		require.Equal(t, "no-cache", aws.ToString(head.CacheControl))

		get := presign(t, get(key))
		get.header.Set("Range", "bytes=0-4")
		resp := sendPresigned(ctx, t, get, nil)
		require.Equal(t, http.StatusPartialContent, resp.status, string(resp.body))
		require.Equal(t, data[:5], resp.body)

		key = prefix + "unsigned-content-type"
		put = presign(t, presignInput{method: http.MethodPut, key: key})
		put.header.Set("Content-Type", "text/csv")
		resp = sendPresigned(ctx, t, put, testrand.BytesInt(100))
		if isV4 {
			requireOK(t, resp)
			head, err := headObject(ctx, client, bucket, key, "")
			require.NoError(t, err)
			require.Equal(t, "text/csv", aws.ToString(head.ContentType))
		} else {
			requireErrorResponse(t, resp, http.StatusForbidden, "SignatureDoesNotMatch")
			requireNoObject(t, bucket, key)
		}
	})

	// response-* parameters override the headers of a GET's response, such as to download an object
	// under another filename.
	t.Run("response overrides", func(t *testing.T) {
		key := prefix + "overrides"
		requireOK(t, sendPresigned(ctx, t, presign(t, putPhoto(key)), testrand.BytesInt(100)))

		overrides := url.Values{
			"response-cache-control":       {"no-cache"},
			"response-content-disposition": {`attachment; filename="photo.jpg"`},
			"response-content-encoding":    {"identity"},
			"response-content-language":    {"mi"},
			"response-content-type":        {"text/csv"},
			"response-expires":             {"Wed, 21 Oct 2026 07:28:00 GMT"},
		}
		in := get(key)
		in.query = overrides
		resp := sendPresigned(ctx, t, presign(t, in), nil)
		requireOK(t, resp)
		for name, values := range overrides {
			require.Equal(t, values[0], resp.header.Get(strings.TrimPrefix(name, "response-")), name)
		}
		head, err := headObject(ctx, client, bucket, key, "")
		require.NoError(t, err)
		require.Equal(t, "image/jpeg", aws.ToString(head.ContentType))

		// A V4 URL signs its whole query. A V2 URL signs only the subresources, such as versionId,
		// and the overrides.
		for _, tc := range []struct {
			param  string
			signed bool
		}{
			{param: "response-content-type=text%2Fcsv", signed: true},
			{param: "versionId=null", signed: true},
			{param: "foo=bar", signed: isV4},
		} {
			get := presign(t, get(key))
			get.url += "&" + tc.param
			resp := sendPresigned(ctx, t, get, nil)
			if tc.signed {
				requireErrorResponse(t, resp, http.StatusForbidden, "SignatureDoesNotMatch")
			} else {
				require.Equal(t, http.StatusOK, resp.status, "%s: %s", tc.param, resp.body)
			}
		}
	})

	t.Run("keys", func(t *testing.T) {
		for _, name := range []string{"a b", "a+b", "a=b&c", "a%b", "a%20b", "ü", "🙂", "a//b", "~!*'()$,;:@", "x?y#z", "tab\tkey"} {
			key, data := prefix+"keys/"+name, testrand.BytesInt(100)
			resp := sendPresigned(ctx, t, presign(t, presignInput{method: http.MethodPut, key: key}), data)
			require.Equal(t, http.StatusOK, resp.status, "%q: %s", name, resp.body)
			resp = sendPresigned(ctx, t, presign(t, get(key)), nil)
			require.Equal(t, http.StatusOK, resp.status, "%q: %s", name, resp.body)
			require.Equal(t, data, resp.body, name)
		}
	})

	// A gateway can be reached by more than one hostname, such as after a domain change.
	t.Run("host changed", func(t *testing.T) {
		key, data := prefix+"changed-host", testrand.BytesInt(100)
		withOtherHost := func(req presignedRequest) presignedRequest {
			req.host = "gateway.example.test"
			return req
		}

		// The URLs are path-style, so V2 doesn't sign the host. A virtual-hosted V2 URL signs the
		// bucket that the host names.
		resp := sendPresigned(ctx, t, withOtherHost(presign(t, putPhoto(key))), data)
		if isV4 {
			requireErrorResponse(t, resp, http.StatusForbidden, "SignatureDoesNotMatch")
			requireNoObject(t, bucket, key)
			putPlain(t, key, data)
		} else {
			requireOK(t, resp)
		}

		resp = sendPresigned(ctx, t, withOtherHost(presign(t, get(key))), nil)
		if isV4 {
			requireErrorResponse(t, resp, http.StatusForbidden, "SignatureDoesNotMatch")
		} else {
			requireOK(t, resp)
			require.Equal(t, data, resp.body)
		}
	})
}

// presigners returns a presigner of each signature version for client's gateway.
func presigners(ctx context.Context, t *testing.T, client *s3.Client) []presigner {
	credentials, err := client.Options().Credentials.Retrieve(ctx)
	require.NoError(t, err)
	return []presigner{
		sigV4Presigner{client: s3.NewPresignClient(client)},
		sigV2Presigner{endpoint: *client.Options().BaseEndpoint, credentials: credentials},
	}
}

// signatureVersion is a version of AWS's request signatures.
type signatureVersion string

const (
	sigV2 signatureVersion = "v2"
	sigV4 signatureVersion = "v4"
)

// presigner signs URLs for objects with one signature version.
type presigner interface {
	version() signatureVersion
	presign(ctx context.Context, t *testing.T, in presignInput) presignedRequest
}

// presignInput is what a presigner signs.
type presignInput struct {
	method string
	bucket string
	key    string
	// header has the headers to sign: for a PUT, Content-Type and X-Amz-Meta-*.
	header http.Header
	// query has the response-* overrides to sign for a GET.
	query url.Values
	// expires is how long the URL is valid for after it's signed.
	expires time.Duration
	// clockOffset is how far the signer's clock is ahead of the gateway's.
	clockOffset time.Duration
}

// presignedRequest is a request signed in its URL, with the signed headers that it must send.
type presignedRequest struct {
	method         string
	url            string
	host           string // sent instead of the URL's host, if set
	header         http.Header
	signatureParam string
}

// tamper replaces the first character of the signature with another of both hex and base64.
func (req *presignedRequest) tamper(t *testing.T) {
	u, err := url.Parse(req.url)
	require.NoError(t, err)
	query := u.Query()
	signature := []byte(query.Get(req.signatureParam))
	require.NotEmpty(t, signature)
	if signature[0] == '0' {
		signature[0] = '1'
	} else {
		signature[0] = '0'
	}
	query.Set(req.signatureParam, string(signature))
	u.RawQuery = query.Encode()
	req.url = u.String()
}

// sendPresigned sends a presigned request with body, like a client that was handed it would.
func sendPresigned(ctx context.Context, t *testing.T, presigned presignedRequest, body []byte) httpResponse {
	t.Helper()

	req, err := http.NewRequestWithContext(ctx, presigned.method, presigned.url, bytes.NewReader(body))
	require.NoError(t, err)
	maps.Copy(req.Header, presigned.header)
	if presigned.host != "" {
		req.Host = presigned.host
	}

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	respBody, err := io.ReadAll(resp.Body)
	require.NoError(t, errs.Combine(err, resp.Body.Close()))
	return httpResponse{status: resp.StatusCode, header: resp.Header, body: respBody}
}

// sigV4Presigner presigns with aws-sdk-go-v2.
type sigV4Presigner struct {
	client *s3.PresignClient
}

func (sigV4Presigner) version() signatureVersion { return sigV4 }

func (p sigV4Presigner) presign(ctx context.Context, t *testing.T, in presignInput) presignedRequest {
	opts := func(o *s3.PresignOptions) {
		o.Expires = in.expires
		if in.clockOffset != 0 {
			o.Presigner = skewedClock{presigner: o.Presigner, offset: in.clockOffset}
		}
	}

	var req *v4.PresignedHTTPRequest
	var err error
	switch in.method {
	case http.MethodPut:
		input := s3.PutObjectInput{Bucket: new(in.bucket), Key: new(in.key)}
		for name, values := range in.header {
			switch {
			case name == "Content-Type":
				input.ContentType = new(values[0])
			case strings.HasPrefix(name, "X-Amz-Meta-"):
				if input.Metadata == nil {
					input.Metadata = make(map[string]string)
				}
				input.Metadata[strings.TrimPrefix(name, "X-Amz-Meta-")] = values[0]
			default:
				t.Fatalf("can't sign %s", name)
			}
		}
		req, err = p.client.PresignPutObject(ctx, &input, opts)
	case http.MethodGet:
		input := s3.GetObjectInput{Bucket: new(in.bucket), Key: new(in.key)}
		for name, values := range in.query {
			switch name {
			case "response-cache-control":
				input.ResponseCacheControl = new(values[0])
			case "response-content-disposition":
				input.ResponseContentDisposition = new(values[0])
			case "response-content-encoding":
				input.ResponseContentEncoding = new(values[0])
			case "response-content-language":
				input.ResponseContentLanguage = new(values[0])
			case "response-content-type":
				input.ResponseContentType = new(values[0])
			case "response-expires":
				expires, err := http.ParseTime(values[0])
				require.NoError(t, err)
				input.ResponseExpires = &expires
			default:
				t.Fatalf("can't sign %s", name)
			}
		}
		req, err = p.client.PresignGetObject(ctx, &input, opts)
	default:
		t.Fatalf("can't presign %s", in.method)
	}
	require.NoError(t, err)
	return sdkPresigned(req)
}

// sdkPresigned returns a request that aws-sdk-go-v2 presigned.
func sdkPresigned(req *v4.PresignedHTTPRequest) presignedRequest {
	header := req.SignedHeader.Clone()
	// net/http sends the URL's host.
	header.Del("Host")
	return presignedRequest{method: req.Method, url: req.URL, header: header, signatureParam: "X-Amz-Signature"}
}

// skewedClock presigns with a clock that's offset ahead of the gateway's.
type skewedClock struct {
	presigner s3.HTTPPresignerV4
	offset    time.Duration
}

func (s skewedClock) PresignHTTP(ctx context.Context, credentials aws.Credentials, r *http.Request, payloadHash, service, region string, signingTime time.Time, optFns ...func(*v4.SignerOptions)) (string, http.Header, error) {
	return s.presigner.PresignHTTP(ctx, credentials, r, payloadHash, service, region, signingTime.Add(s.offset), optFns...)
}

// sigV2Presigner presigns path-style URLs with SigV2 query authentication, which aws-sdk-go-v2
// doesn't support. It signs the headers as headers rather than moving them to the query like
// botocore.
type sigV2Presigner struct {
	endpoint    string
	credentials aws.Credentials
}

func (sigV2Presigner) version() signatureVersion { return sigV2 }

func (p sigV2Presigner) presign(ctx context.Context, t *testing.T, in presignInput) presignedRequest {
	header := in.header.Clone()
	if header == nil {
		header = http.Header{}
	}

	var amzHeaders []string
	for name, values := range header {
		if name := strings.ToLower(name); strings.HasPrefix(name, "x-amz-") {
			amzHeaders = append(amzHeaders, name+":"+strings.Join(values, ",")+"\n")
		}
	}
	slices.Sort(amzHeaders)

	resource := "/" + in.bucket + "/" + escapeKey(in.key)
	if len(in.query) > 0 {
		var overrides []string
		for _, name := range slices.Sorted(maps.Keys(in.query)) {
			overrides = append(overrides, name+"="+in.query.Get(name))
		}
		resource += "?" + strings.Join(overrides, "&")
	}

	expiresAt := strconv.FormatInt(time.Now().Add(in.clockOffset+in.expires).Unix(), 10)
	mac := hmac.New(sha1.New, []byte(p.credentials.SecretAccessKey))
	mac.Write([]byte(in.method + "\n" + header.Get("Content-MD5") + "\n" + header.Get("Content-Type") + "\n" +
		expiresAt + "\n" + strings.Join(amzHeaders, "") + resource))

	query := url.Values{
		"AWSAccessKeyId": {p.credentials.AccessKeyID},
		"Expires":        {expiresAt},
		"Signature":      {base64.StdEncoding.EncodeToString(mac.Sum(nil))},
	}
	maps.Copy(query, in.query)
	return presignedRequest{
		method:         in.method,
		url:            p.endpoint + "/" + in.bucket + "/" + escapeKey(in.key) + "?" + query.Encode(),
		header:         header,
		signatureParam: "Signature",
	}
}

// escapeKey escapes key for a URL path like S3 clients do: everything but unreserved characters
// and slashes.
func escapeKey(key string) string {
	var b strings.Builder
	for _, c := range []byte(key) {
		if 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z' || '0' <= c && c <= '9' || strings.IndexByte("-_.~/", c) >= 0 {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}
