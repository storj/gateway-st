// Copyright (C) 2019 Storj Labs, Inc.
// See LICENSE for copying information.

package miniogw_test

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amwolff/awsig"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"github.com/zeebo/errs"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"

	"storj.io/common/base58"
	"storj.io/common/grant"
	"storj.io/common/macaroon"
	"storj.io/common/memory"
	"storj.io/common/processgroup"
	"storj.io/common/testcontext"
	"storj.io/common/testrand"
	"storj.io/common/uuid"
	"storj.io/gateway/api"
	"storj.io/gateway/miniogw"
	"storj.io/gateway/miniogw/minioobjectlayer"
	"storj.io/storj/private/testplanet"
	"storj.io/uplink"
)

func TestUploadDownload(t *testing.T) {
	runIntegrationTest(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 4, UplinkCount: 1,
		NonParallel: true,
	}, func(ctx *testcontext.Context, t *testing.T, planet *testplanet.Planet, gw *testGateway) {
		client := gw.client(t)
		var err error

		{ // normal upload
			bucket := "bucket"

			require.NoError(t, createBucket(ctx, client, bucket, false, false))

			// generate enough data for a remote segment
			data := testrand.BytesInt(5000)
			objectName := "testdata"

			expectedMetadata := map[string]string{
				"foo": "bar",
			}
			_, err = client.PutObject(ctx, &s3.PutObjectInput{
				Bucket:   new(bucket),
				Key:      new(objectName),
				Body:     bytes.NewReader(data),
				Metadata: expectedMetadata,
			})
			require.NoError(t, err)

			object, err := headObject(ctx, client, bucket, objectName, "")
			require.NoError(t, err)
			// TODO figure out why it returns "Foo:bar", instead "foo:bar"
			require.EqualValues(t, map[string]string{
				"Foo": "bar",
			}, userMetadata(object.ResultMetadata))

			bytes, err := getObjectData(ctx, client, bucket, objectName, "")
			require.NoError(t, err)

			require.Equal(t, data, bytes)
		}

		{ // multipart upload
			bucket := "bucket-multipart"

			require.NoError(t, createBucket(ctx, client, bucket, false, false))

			// minimum single part size is 5mib
			size := 8 * memory.MiB
			data := testrand.Bytes(size)
			objectName := "testdata"
			partSize := 5 * memory.MiB

			part1MD5 := md5.Sum(data[:partSize])
			part2MD5 := md5.Sum(data[partSize:])
			parts := append([]byte{}, part1MD5[:]...)
			parts = append(parts, part2MD5[:]...)
			partsMD5 := md5.Sum(parts)
			expectedETag := hex.EncodeToString(partsMD5[:]) + "-2"

			expectedMetadata := map[string]string{
				"foo": "bar",
			}
			_, err = putObjectMultipart(ctx, client, &s3.CreateMultipartUploadInput{
				Bucket:   new(bucket),
				Key:      new(objectName),
				Metadata: expectedMetadata,
			}, data[:partSize], data[partSize:])
			require.NoError(t, err)

			listing, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
				Bucket:    new(bucket),
				Delimiter: new("/"),
			})
			require.NoError(t, err)
			for _, message := range listing.Contents {
				require.Equal(t, objectName, aws.ToString(message.Key))
				require.NotEmpty(t, aws.ToString(message.ETag))

				// The ETag is quoted.
				// Remove the potential quote from either end.
				etag := strings.TrimPrefix(aws.ToString(message.ETag), `"`)
				etag = strings.TrimSuffix(etag, `"`)

				require.Equal(t, expectedETag, etag)
				break
			}

			object, err := headObject(ctx, client, bucket, objectName, "")
			require.NoError(t, err)
			// TODO figure out why it returns "Foo:bar", instead "foo:bar"
			require.EqualValues(t, map[string]string{
				"Foo": "bar",
			}, userMetadata(object.ResultMetadata))

			bytes, err := getObjectData(ctx, client, bucket, objectName, "")
			require.NoError(t, err)

			require.Equal(t, data, bytes)
		}
	})
}

// TestCompleteMultipartUploadRetry checks that completing an upload again with the same parts
// succeeds, which clients rely on when the response to the first completion is lost.
func TestCompleteMultipartUploadRetry(t *testing.T) {
	runIntegrationTest(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 1, UplinkCount: 1,
	}, func(ctx *testcontext.Context, t *testing.T, planet *testplanet.Planet, gw *testGateway) {
		client := gw.client(t)
		bucket := testrand.BucketName()
		require.NoError(t, createBucket(ctx, client, bucket, false, false))

		// Versioning exposes the committed version's stream ID, which the retry compares.
		require.NoError(t, putBucketVersioning(ctx, client, bucket, types.BucketVersioningStatusEnabled))

		key := "retried"
		created, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: new(bucket), Key: new(key)})
		require.NoError(t, err)

		// Every part but the last needs the minimum part size.
		datas := [][]byte{testrand.Bytes(5 * memory.MiB), testrand.BytesInt(100)}
		var completed []types.CompletedPart
		for i, data := range datas {
			partNumber := int32(i + 1)
			part, err := client.UploadPart(ctx, &s3.UploadPartInput{
				Bucket:     new(bucket),
				Key:        new(key),
				UploadId:   created.UploadId,
				PartNumber: new(partNumber),
				Body:       bytes.NewReader(data),
			})
			require.NoError(t, err)
			completed = append(completed, types.CompletedPart{ETag: part.ETag, PartNumber: new(partNumber)})
		}

		completeUpload := func(uploadID string, parts []types.CompletedPart) (*s3.CompleteMultipartUploadOutput, error) {
			return client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
				Bucket:          new(bucket),
				Key:             new(key),
				UploadId:        new(uploadID),
				MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
			})
		}

		first, err := completeUpload(aws.ToString(created.UploadId), completed)
		require.NoError(t, err)

		// The satellite forgets the upload once it commits it, so the retry is answered from the
		// object that the parts complete.
		second, err := completeUpload(aws.ToString(created.UploadId), completed)
		require.NoError(t, err)
		require.Equal(t, aws.ToString(first.ETag), aws.ToString(second.ETag))

		// Another upload of the same key with the same parts is not the upload that completed, even
		// though the parts compute the object's ETag: its stream ID names another version.
		other, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: new(bucket), Key: new(key)})
		require.NoError(t, err)
		for i, data := range datas {
			partNumber := int32(i + 1)
			_, err := client.UploadPart(ctx, &s3.UploadPartInput{
				Bucket:     new(bucket),
				Key:        new(key),
				UploadId:   other.UploadId,
				PartNumber: new(partNumber),
				Body:       bytes.NewReader(data),
			})
			require.NoError(t, err)
		}
		_, err = client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
			Bucket:   new(bucket),
			Key:      new(key),
			UploadId: other.UploadId,
		})
		require.NoError(t, err)
		_, err = completeUpload(aws.ToString(other.UploadId), completed)
		requireS3Error(t, err, http.StatusNotFound, "NoSuchUpload")

		// A completion with parts the object doesn't have is still NoSuchUpload.
		_, err = completeUpload(aws.ToString(created.UploadId), completed[:1])
		requireS3Error(t, err, http.StatusNotFound, "NoSuchUpload")
	})
}

// TestWebsite tests the gateway binary's static website hosting, and that it sets its user agent on
// the buckets it creates.
func TestWebsite(t *testing.T) {
	testplanet.Run(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 4, UplinkCount: 1,
		NonParallel: true,
	}, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		gw := newTestGateway(t, ctx, planet, binaryGateway)
		defer gw.close(t)

		access := planet.Uplinks[0].Access[planet.Satellites[0].ID()]
		address, accessKey, secretKey := gw.serve(t, access)
		websiteAddress := gw.serveBinary(t, access, accessKey, secretKey, "--website")

		client := createS3Client(address, accessKey, secretKey)

		bucket, objectName := "bucket", "testdata"
		require.NoError(t, createBucket(ctx, client, bucket, false, false))
		// generate enough data for a remote segment
		data := testrand.BytesInt(5000)
		_, err := putObject(ctx, client, bucket, objectName, bytes.NewReader(data))
		require.NoError(t, err)

		// Without --website, the content can't be accessed as a static website.
		for _, path := range []string{bucket, bucket + "/" + objectName} {
			response, err := httpGet(ctx, fmt.Sprintf("http://%s/%s", address, path))
			require.NoError(t, err)
			require.Equal(t, http.StatusForbidden, response.StatusCode)
			require.NoError(t, response.Body.Close())
		}

		response, err := httpGet(ctx, fmt.Sprintf("http://%s/%s", websiteAddress, bucket))
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, response.StatusCode)
		require.NoError(t, response.Body.Close())

		response, err = httpGet(ctx, fmt.Sprintf("http://%s/%s/%s", websiteAddress, bucket, objectName))
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, response.StatusCode)
		readData, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		require.Equal(t, data, readData)
		require.NoError(t, response.Body.Close())

		info, err := planet.Satellites[0].DB.Buckets().GetBucket(ctx, []byte(bucket), planet.Uplinks[0].Projects[0].ID)
		require.NoError(t, err)
		require.Contains(t, string(info.UserAgent), "Zenko")
	})
}

// gatewayKind is an S3 gateway implementation that the integration tests run against.
type gatewayKind string

const (
	// binaryGateway is the gateway binary: minio's handlers over miniogw.
	binaryGateway gatewayKind = "binary"
	// apiGateway is the api package over miniogw.
	apiGateway gatewayKind = "api"
)

// testGateway serves a gatewayKind for a testplanet satellite. Some of the tests that use it are
// ported from storj/edge's testsuite/server. Unlike there, they don't use authservice: each client
// gets its own gateway for the access grant it uses.
type testGateway struct {
	kind   gatewayKind
	ctx    *testcontext.Context
	planet *testplanet.Planet
	exe    string                       // binaryGateway
	flags  []string                     // binaryGateway
	env    []string                     // binaryGateway
	layer  minioobjectlayer.ObjectLayer // apiGateway
	config api.Config                   // apiGateway

	stops []func() error
}

// runIntegrationTest runs test against each gatewayKind, with a planet configured by planetConfig.
func runIntegrationTest(t *testing.T, planetConfig testplanet.Config, test func(ctx *testcontext.Context, t *testing.T, planet *testplanet.Planet, gw *testGateway), opts ...gatewayOption) {
	for _, kind := range []gatewayKind{binaryGateway, apiGateway} {
		t.Run(string(kind), func(t *testing.T) {
			testplanet.Run(t, planetConfig, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
				gw := newTestGateway(t, ctx, planet, kind, opts...)
				defer gw.close(t)

				test(ctx, t, planet, gw)
			})
		})
	}
}

// newTestGateway returns a testGateway of kind for planet. Its close must be called when the test
// returns rather than in a cleanup, because testplanet waits for the gateways' goroutines before the
// test's cleanups would run.
func newTestGateway(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet, kind gatewayKind, opts ...gatewayOption) *testGateway {
	var options gatewayOptions
	for _, opt := range opts {
		opt(&options)
	}

	gw := &testGateway{kind: kind, ctx: ctx, planet: planet}
	// Store checksums where the satellite allows them, like a deployment configured for them.
	checksums := planet.Satellites[0].Config.Metainfo.ChecksumsEnabled
	switch kind {
	case binaryGateway:
		gw.exe = ctx.CompileAt("../..", "storj.io/gateway")
		if checksums {
			gw.flags = append(gw.flags, "--s3.object-checksums")
		}
		if options.uploadPartCopy {
			gw.flags = append(gw.flags, "--s3.upload-part-copy.enable")
		}
		if options.domain != "" {
			gw.env = append(gw.env, "MINIO_DOMAIN="+options.domain)
		}
	case apiGateway:
		var uploadPartCopy miniogw.UploadPartCopyConfig
		if options.uploadPartCopy {
			uploadPartCopy = miniogw.UploadPartCopyConfig{Enable: true, EnabledCombinations: []string{"*:*"}}
		}
		// The gateway binary's defaults, so that both kinds of gateway behave alike.
		layer, err := miniogw.NewStorjGateway(miniogw.S3CompatibilityConfig{
			MaxKeysLimit:             1000,
			MaxKeysExhaustiveLimit:   100000,
			MaxUploadsLimit:          1000,
			MinPartSize:              5 << 20,
			DeleteObjectsConcurrency: 100,
			ObjectChecksums:          checksums,
			DefaultChecksumAlgorithm: "CRC64NVME",
			UploadPartCopy:           uploadPartCopy,
		}).NewObjectLayer()
		require.NoError(t, err)
		gw.layer = layer
		if options.domain != "" {
			gw.config.Domains = []string{options.domain}
		}
	}
	return gw
}

// gatewayOptions are the settings that gatewayOption changes.
type gatewayOptions struct {
	uploadPartCopy bool
	domain         string
}

// gatewayOption changes a test gateway from the gateway binary's defaults.
type gatewayOption func(*gatewayOptions)

// withUploadPartCopy enables UploadPartCopy, which the gateway disables by default.
func withUploadPartCopy(o *gatewayOptions) { o.uploadPartCopy = true }

// withDomain serves virtual-hosted-style requests to buckets under domain, as edge does.
func withDomain(domain string) gatewayOption {
	return func(o *gatewayOptions) { o.domain = domain }
}

// close stops the gateways.
func (gw *testGateway) close(t *testing.T) {
	for _, stop := range gw.stops {
		require.NoError(t, stop())
	}
	if gw.layer != nil {
		require.NoError(t, gw.layer.Shutdown(gw.ctx))
	}
}

// serve starts a gateway for access and returns its address with the credentials that sign for it.
func (gw *testGateway) serve(t *testing.T, access *uplink.Access) (address, accessKey, secretKey string) {
	accessKey, secretKey = base58.Encode(testrand.BytesInt(20)), base58.Encode(testrand.BytesInt(20))
	return gw.serveWith(t, access, accessKey, secretKey), accessKey, secretKey
}

// serveWith starts a gateway for access with credentials and returns its address.
func (gw *testGateway) serveWith(t *testing.T, access *uplink.Access, accessKey, secretKey string) string {
	if gw.kind == binaryGateway {
		return gw.serveBinary(t, access, accessKey, secretKey, gw.flags...)
	}

	project, err := gw.planet.Uplinks[0].Config.OpenProject(gw.ctx, access)
	require.NoError(t, err)

	router := mux.NewRouter()
	api.New(gw.layer, credentialsProvider{accessKey: secretKey}, gw.config,
		api.WithLogger(api.NewZapLogger(gw.planet.Log().Named("api")))).RegisterHandlers(router)
	// miniogw finds the project in the request's context, like edge's middleware puts it.
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		router.ServeHTTP(w, r.WithContext(miniogw.WithCredentials(r.Context(), project, miniogw.CredentialsInfo{Access: access})))
	})

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := &http.Server{Handler: handler}
	gw.ctx.Go(func() error {
		if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	gw.stops = append(gw.stops, func() error {
		return errors.Join(server.Shutdown(context.Background()), project.Close())
	})
	return listener.Addr().String()
}

// serveBinary starts the gateway binary with flags for access and returns its address.
func (gw *testGateway) serveBinary(t *testing.T, access *uplink.Access, accessKey, secretKey string, flags ...string) string {
	serialized, err := access.Serialize()
	require.NoError(t, err)

	// freeAddress releases the address before the gateway binds it, so another test can take it in
	// between. The gateway is started again on another address then.
	for attempt := 1; ; attempt++ {
		address := freeAddress(t)
		client := createS3Client(address, accessKey, secretKey)

		gateway, err := startGateway(t, gw.ctx, client, gw.exe, serialized, address, accessKey, secretKey, gw.env, flags...)
		if errAddressInUse.Has(err) && attempt < 3 {
			continue
		}
		require.NoError(t, err)
		gw.stops = append(gw.stops, func() error {
			processgroup.Kill(gateway)
			return nil
		})
		return address
	}
}

// client returns an S3 client of a gateway for the uplink's access to the satellite.
func (gw *testGateway) client(t *testing.T) *s3.Client {
	return gw.clientFor(t, gw.planet.Uplinks[0].Access[gw.planet.Satellites[0].ID()])
}

// clientFor returns an S3 client of a gateway for access.
func (gw *testGateway) clientFor(t *testing.T, access *uplink.Access) *s3.Client {
	address, accessKey, secretKey := gw.serve(t, access)
	if gw.kind == binaryGateway {
		return createS3Client(address, accessKey, secretKey, func(o *s3.Options) {
			o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
				return stack.Build.Add(middleware.BuildMiddlewareFunc("binaryCompatibility", binaryCompatibility), middleware.After)
			})
		})
	}
	return createS3Client(address, accessKey, secretKey)
}

// binaryCompatibility works around the gateway binary's minio handlers not supporting what
// aws-sdk-go-v2 sends, so that the tests still cover the rest of the binary. The handlers of
// DeleteObjects, PutObjectRetention and PutObjectLegalHold require Content-MD5, where the SDK sends
// an x-amz-checksum-* header instead, and GetObjectAttributes reads only the first of the
// x-amz-object-attributes lines that the SDK sends.
func binaryCompatibility(ctx context.Context, in middleware.BuildInput, next middleware.BuildHandler) (middleware.BuildOutput, middleware.Metadata, error) {
	req, ok := in.Request.(*smithyhttp.Request)
	if !ok {
		return next.HandleBuild(ctx, in)
	}
	switch awsmiddleware.GetOperationName(ctx) {
	case "DeleteObjects", "PutObjectRetention", "PutObjectLegalHold":
		body, err := io.ReadAll(req.GetStream())
		if err != nil {
			return middleware.BuildOutput{}, middleware.Metadata{}, err
		}
		sum := md5.Sum(body)
		req.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(sum[:]))
		if in.Request, err = req.SetStream(bytes.NewReader(body)); err != nil {
			return middleware.BuildOutput{}, middleware.Metadata{}, err
		}
	case "GetObjectAttributes":
		req.Header.Set("X-Amz-Object-Attributes", strings.Join(req.Header.Values("X-Amz-Object-Attributes"), ","))
	}
	return next.HandleBuild(ctx, in)
}

// userMetadata returns the user metadata of a response by the names of its x-amz-meta-* headers,
// which net/http canonicalizes, without the prefix. aws-sdk-go-v2 lowercases the names instead.
func userMetadata(metadata middleware.Metadata) map[string]string {
	resp, ok := awsmiddleware.GetRawResponse(metadata).(*smithyhttp.Response)
	if !ok {
		return nil
	}
	const prefix = "X-Amz-Meta-"
	userMetadata := map[string]string{}
	for name, values := range resp.Header {
		if strings.HasPrefix(name, prefix) {
			userMetadata[name[len(prefix):]] = values[0]
		}
	}
	return userMetadata
}

// freeAddress returns a local address that was free when it was checked.
func freeAddress(t *testing.T) string {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	return address
}

// credentialsProvider maps access key IDs to secret access keys.
type credentialsProvider map[string]string

func (c credentialsProvider) Provide(_ context.Context, accessKeyID string) (string, api.AuthData, error) {
	secret, ok := c[accessKeyID]
	if !ok {
		return "", api.AuthData{}, awsig.ErrInvalidAccessKeyID
	}
	return secret, api.AuthData{AccessKeyID: accessKeyID}, nil
}

// grantAccess returns an access grant for apiKey with encAccess.
func grantAccess(t *testing.T, satelliteAddr string, apiKey *macaroon.APIKey, encAccess *grant.EncryptionAccess) *uplink.Access {
	serialized, err := (&grant.Access{SatelliteAddress: satelliteAddr, APIKey: apiKey, EncAccess: encAccess}).Serialize()
	require.NoError(t, err)
	access, err := uplink.ParseAccess(serialized)
	require.NoError(t, err)
	return access
}

func httpGet(ctx context.Context, url string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	return http.DefaultClient.Do(req)
}

func startGateway(t *testing.T, ctx *testcontext.Context, client *s3.Client, exe, access, address, accessKey, secretKey string, env []string, moreFlags ...string) (*exec.Cmd, error) {
	args := append([]string{"run",
		"--config-dir", ctx.Dir("gateway", accessKey),
		"--access", access,
		"--server.address", address,
		"--minio.access-key", accessKey,
		"--minio.secret-key", secretKey,
		"--client.user-agent", "Zenko",
	}, moreFlags...)

	gateway := exec.Command(exe, args...)
	gateway.Env = append(os.Environ(), env...)
	processgroup.Setup(gateway)

	log := zaptest.NewLogger(t)
	var addressInUse atomic.Bool
	gateway.Stdout = io.MultiWriter(logWriter{log.Named("gateway:stdout")}, addressInUseWriter{&addressInUse})
	gateway.Stderr = io.MultiWriter(logWriter{log.Named("gateway:stderr")}, addressInUseWriter{&addressInUse})

	err := gateway.Start()
	if err != nil {
		return nil, err
	}

	err = waitToStart(ctx, client, address, 5*time.Second, addressInUse.Load)
	if err != nil {
		if addressInUse.Load() {
			err = errAddressInUse.New("%w", err)
		}
		return nil, errs.Combine(err, gateway.Process.Kill())
	}

	return gateway, nil
}

// waitToStart will monitor starting when we are able to start the process. It stops waiting once
// failed reports true.
func waitToStart(ctx context.Context, client *s3.Client, address string, maxStartupWait time.Duration, failed func() bool) error {
	start := time.Now()
	for {
		if failed() {
			return fmt.Errorf("%s: the gateway failed to start", address)
		}
		// A short timeout, so that a server that took the address and doesn't answer can't stall
		// the wait.
		probeCtx, cancel := context.WithTimeout(ctx, time.Second)
		_, err := client.ListBuckets(probeCtx, &s3.ListBucketsInput{})
		cancel()
		if err == nil {
			return nil
		}

		// wait a bit before retrying to reduce load
		time.Sleep(50 * time.Millisecond)

		if time.Since(start) > maxStartupWait {
			return fmt.Errorf("%s did not start in required time %v", address, maxStartupWait)
		}
	}
}

// errAddressInUse is returned by startGateway when the gateway couldn't bind its address.
var errAddressInUse = errs.Class("address already in use")

// addressInUseWriter records whether the gateway reported that its address is taken, which
// minio's handlers report on stdout and the api package's server on stderr.
type addressInUseWriter struct{ seen *atomic.Bool }

func (w addressInUseWriter) Write(p []byte) (n int, err error) {
	if bytes.Contains(p, []byte("address already in use")) || bytes.Contains(p, []byte("port is already in use")) {
		w.seen.Store(true)
	}
	return len(p), nil
}

type logWriter struct{ log *zap.Logger }

func (log logWriter) Write(p []byte) (n int, err error) {
	log.log.Debug(string(p))
	return len(p), nil
}

func createBucket(ctx context.Context, client *s3.Client, bucket string, versioningEnabled, lockEnabled bool) error {
	_, err := client.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket:                     new(bucket),
		ObjectLockEnabledForBucket: new(lockEnabled),
	})
	if err != nil {
		return err
	}

	if versioningEnabled {
		return putBucketVersioning(ctx, client, bucket, types.BucketVersioningStatusEnabled)
	}

	return nil
}

// putBucketVersioning sets the versioning status of a bucket.
func putBucketVersioning(ctx context.Context, client *s3.Client, bucket string, status types.BucketVersioningStatus) error {
	_, err := client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket:                  new(bucket),
		VersioningConfiguration: &types.VersioningConfiguration{Status: status},
	})
	return err
}

func putObject(ctx context.Context, client *s3.Client, bucket, key string, body io.ReadSeeker) (*s3.PutObjectOutput, error) {
	return client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: new(bucket),
		Key:    new(key),
		Body:   body,
	})
}

func getObject(ctx context.Context, client *s3.Client, bucket, key, versionID string) (*s3.GetObjectOutput, error) {
	input := s3.GetObjectInput{
		Bucket: new(bucket),
		Key:    new(key),
	}
	if versionID != "" {
		input.VersionId = new(versionID)
	}
	return client.GetObject(ctx, &input)
}

func headObject(ctx context.Context, client *s3.Client, bucket, key, versionID string) (*s3.HeadObjectOutput, error) {
	input := s3.HeadObjectInput{
		Bucket: new(bucket),
		Key:    new(key),
	}
	if versionID != "" {
		input.VersionId = new(versionID)
	}
	return client.HeadObject(ctx, &input)
}

// getObjectData returns the data of a version, or of the latest version if versionID is empty.
func getObjectData(ctx context.Context, client *s3.Client, bucket, key, versionID string) (_ []byte, err error) {
	resp, err := getObject(ctx, client, bucket, key, versionID)
	if err != nil {
		return nil, err
	}
	defer func() { err = errs.Combine(err, resp.Body.Close()) }()
	return io.ReadAll(resp.Body)
}

// putObjectMultipart uploads an object in a multipart upload created with input, with a part for
// each of parts. The parts are uploaded with input's checksum algorithm.
func putObjectMultipart(ctx context.Context, client *s3.Client, input *s3.CreateMultipartUploadInput, parts ...[]byte) (*s3.CompleteMultipartUploadOutput, error) {
	upload, err := client.CreateMultipartUpload(ctx, input)
	if err != nil {
		return nil, err
	}

	var completed []types.CompletedPart
	for i, part := range parts {
		partNumber := int32(i + 1)
		resp, err := client.UploadPart(ctx, &s3.UploadPartInput{
			Bucket:            input.Bucket,
			Key:               input.Key,
			UploadId:          upload.UploadId,
			PartNumber:        new(partNumber),
			Body:              bytes.NewReader(part),
			ChecksumAlgorithm: input.ChecksumAlgorithm,
		})
		if err != nil {
			return nil, err
		}
		completed = append(completed, types.CompletedPart{
			ETag:              resp.ETag,
			PartNumber:        new(partNumber),
			ChecksumCRC32:     resp.ChecksumCRC32,
			ChecksumCRC32C:    resp.ChecksumCRC32C,
			ChecksumCRC64NVME: resp.ChecksumCRC64NVME,
			ChecksumSHA1:      resp.ChecksumSHA1,
			ChecksumSHA256:    resp.ChecksumSHA256,
		})
	}

	return client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          input.Bucket,
		Key:             input.Key,
		UploadId:        upload.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
	})
}

func getObjectAttributes(ctx context.Context, client *s3.Client, bucket, key, versionID string, attributes []types.ObjectAttributes) (*s3.GetObjectAttributesOutput, error) {
	input := s3.GetObjectAttributesInput{
		Bucket:           new(bucket),
		Key:              new(key),
		ObjectAttributes: attributes,
	}
	if versionID != "" {
		input.VersionId = new(versionID)
	}
	return client.GetObjectAttributes(ctx, &input)
}

// copySource returns the x-amz-copy-source of a version, or of the latest version if versionID is
// empty. S3 refuses an empty versionId.
func copySource(bucket, key, versionID string) string {
	if versionID == "" {
		return bucket + "/" + key
	}
	return bucket + "/" + key + "?versionId=" + versionID
}

func copyObject(ctx context.Context, client *s3.Client, sourceBucket, sourceKey, sourceVersionID, destBucket, destKey string) (*s3.CopyObjectOutput, error) {
	return client.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket:     new(destBucket),
		Key:        new(destKey),
		CopySource: new(copySource(sourceBucket, sourceKey, sourceVersionID)),
	})
}

func deleteObject(ctx context.Context, client *s3.Client, bucket, key, versionID string) error {
	input := s3.DeleteObjectInput{
		Bucket: new(bucket),
		Key:    new(key),
	}
	if versionID != "" {
		input.VersionId = new(versionID)
	}
	_, err := client.DeleteObject(ctx, &input)
	return err
}

// createS3Client returns a client of a gateway at gatewayAddr with aws-sdk-go-v2's default settings,
// so it sends what current SDKs send, such as flexible checksums instead of Content-MD5.
func createS3Client(gatewayAddr, accessKeyID, secretKey string, optFns ...func(*s3.Options)) *s3.Client {
	return s3.New(s3.Options{
		Region:       "global",
		Credentials:  credentials.NewStaticCredentialsProvider(accessKeyID, secretKey, ""),
		BaseEndpoint: new("http://" + gatewayAddr),
		UsePathStyle: true,
	}, optFns...)
}

func errorCode(err error) string {
	if apiErr, ok := errors.AsType[smithy.APIError](err); ok {
		return apiErr.ErrorCode()
	}
	return ""
}

func statusCode(err error) int {
	if respErr, ok := errors.AsType[*awshttp.ResponseError](err); ok {
		return respErr.HTTPStatusCode()
	}
	return 0
}

func requireS3Error(t *testing.T, err error, status int, code string) {
	require.Error(t, err)
	require.Equal(t, status, statusCode(err))
	require.Equal(t, code, errorCode(err))
}

// httpResponse is a response with its body read, so that no unclosed *http.Response escapes the
// helper that sent the request.
type httpResponse struct {
	status int
	header http.Header
	body   []byte
}

// requireErrorResponse requires a response to be the S3 error code with status.
func requireErrorResponse(t *testing.T, resp httpResponse, status int, code string) {
	t.Helper()

	require.Equal(t, status, resp.status, string(resp.body))
	var s3Err struct{ Code string }
	require.NoError(t, xml.Unmarshal(resp.body, &s3Err), string(resp.body))
	require.Equal(t, code, s3Err.Code)
}

// quotedMD5 returns the ETag of an object with data uploaded in one request.
func quotedMD5(data []byte) string {
	sum := md5.Sum(data)
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

func randomVersionID() string {
	version := testrand.UUID()
	binary.BigEndian.PutUint64(version[:8], uint64(rand.Uint32()))
	return hex.EncodeToString(version.Bytes())
}

// TestPublicProjectID checks that the gateway binary knows the public ID of the project of its access
// grant, which UploadPartCopy's enabled combinations can name.
func TestPublicProjectID(t *testing.T) {
	testplanet.Run(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 0, UplinkCount: 1,
	}, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		gw := newTestGateway(t, ctx, planet, binaryGateway)
		defer gw.close(t)

		access := planet.Uplinks[0].Access[planet.Satellites[0].ID()]
		publicProjectID := planet.Uplinks[0].Projects[0].PublicID

		for _, handlers := range []struct {
			name  string
			flags []string
		}{
			{name: "minio"},
			{name: "api", flags: []string{"--new-api"}},
		} {
			for _, combination := range []struct {
				projectID uuid.UUID
				enabled   bool
			}{
				{projectID: publicProjectID, enabled: true},
				{projectID: testrand.UUID(), enabled: false},
			} {
				t.Run(fmt.Sprintf("%s/%t", handlers.name, combination.enabled), func(t *testing.T) {
					accessKey, secretKey := base58.Encode(testrand.BytesInt(20)), base58.Encode(testrand.BytesInt(20))
					address := gw.serveBinary(t, access, accessKey, secretKey, append([]string{
						"--s3.upload-part-copy.enable",
						"--s3.upload-part-copy.enabled-combinations", combination.projectID.String() + ":*",
					}, handlers.flags...)...)
					client := createS3Client(address, accessKey, secretKey)

					bucket := testrand.BucketName()
					require.NoError(t, createBucket(ctx, client, bucket, false, false))
					_, err := putObject(ctx, client, bucket, "source", bytes.NewReader([]byte("data")))
					require.NoError(t, err)

					upload, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: new(bucket), Key: new("destination")})
					require.NoError(t, err)

					_, err = client.UploadPartCopy(ctx, &s3.UploadPartCopyInput{
						Bucket:     new(bucket),
						Key:        new("destination"),
						UploadId:   upload.UploadId,
						PartNumber: new(int32(1)),
						CopySource: new(copySource(bucket, "source", "")),
					})
					if combination.enabled {
						require.NoError(t, err)
					} else {
						requireS3Error(t, err, http.StatusNotImplemented, "NotImplemented")
					}
				})
			}
		}
	})
}
