// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package miniogw_test

// The tests in this file check that the two handler sets work interchangeably: what one writes,
// starts or signs a URL for, the other reads, continues and accepts the same. Edge needs this while
// a rolling deploy switches it from minio's handlers to the api package.
//
// TODO: remove this file once the minio fork goes away.

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"mime/multipart"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"
	"github.com/zeebo/errs"
	"go.uber.org/zap"

	"storj.io/common/base58"
	"storj.io/common/macaroon"
	"storj.io/common/memory"
	"storj.io/common/testcontext"
	"storj.io/common/testrand"
	"storj.io/storj/private/testplanet"
	"storj.io/storj/satellite"
	"storj.io/uplink"
)

// handlerPairs pairs each handler set with the other one.
var handlerPairs = [][2]gatewayKind{{binaryGateway, apiGateway}, {apiGateway, binaryGateway}}

// runAcrossHandlers runs test with a client of each handler set, both serving the project of
// planet's uplink.
func runAcrossHandlers(t *testing.T, planetConfig testplanet.Config, test func(ctx *testcontext.Context, t *testing.T, clients map[gatewayKind]*s3.Client), opts ...gatewayOption) {
	testplanet.Run(t, planetConfig, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		gateways, closeGateways := newTestGateways(t, ctx, planet, opts...)
		defer closeGateways()
		clients := make(map[gatewayKind]*s3.Client)
		for kind, gw := range gateways {
			clients[kind] = gw.client(t)
		}
		test(ctx, t, clients)
	})
}

// newTestGateways returns a gateway of each handler set for planet, and a function that closes
// them, which must be called when the test returns, like testGateway.close.
func newTestGateways(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet, opts ...gatewayOption) (map[gatewayKind]*testGateway, func()) {
	gateways := make(map[gatewayKind]*testGateway)
	for _, kind := range []gatewayKind{binaryGateway, apiGateway} {
		gateways[kind] = newTestGateway(t, ctx, planet, kind, opts...)
	}
	return gateways, func() {
		for _, gw := range gateways {
			gw.close(t)
		}
	}
}

// objectLockPlanetConfig is a testplanet whose API keys allow object lock.
var objectLockPlanetConfig = testplanet.Config{
	SatelliteCount: 1, StorageNodeCount: 0, UplinkCount: 1,
	Reconfigure: testplanet.Reconfigure{
		Uplink: func(log *zap.Logger, index int, config *testplanet.UplinkConfig) {
			config.APIKeyVersion = macaroon.APIKeyVersionObjectLock
		},
	},
}

// TestPresignedObjectAcrossHandlers checks that URLs presigned for either handler set work the same
// when the other serves them, like URLs that clients were handed before edge switched handler sets.
func TestPresignedObjectAcrossHandlers(t *testing.T) {
	testplanet.Run(t, presignedPlanetConfig, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		access := planet.Uplinks[0].Access[planet.Satellites[0].ID()]
		accessKey, secretKey := base58.Encode(testrand.BytesInt(20)), base58.Encode(testrand.BytesInt(20))

		gateways, closeGateways := newTestGateways(t, ctx, planet)
		defer closeGateways()
		addresses := make(map[gatewayKind]string)
		clients := make(map[gatewayKind]*s3.Client)
		for kind, gw := range gateways {
			addresses[kind] = gw.serveWith(t, access, accessKey, secretKey)
			clients[kind] = createS3Client(addresses[kind], accessKey, secretKey)
		}

		bucket, lockBucket := testrand.BucketName(), testrand.BucketName()
		require.NoError(t, createBucket(ctx, clients[apiGateway], bucket, false, false))
		require.NoError(t, createBucket(ctx, clients[apiGateway], lockBucket, true, true))

		for _, pair := range handlerPairs {
			signer, server := pair[0], pair[1]
			for _, presigner := range presigners(ctx, t, clients[signer]) {
				version := string(presigner.version())
				t.Run(version+" signed for "+string(signer)+", served by "+string(server), func(t *testing.T) {
					testPresigned(ctx, t, presignedTest{
						client:     clients[server],
						served:     server,
						bucket:     bucket,
						lockBucket: lockBucket,
						prefix:     version + "/" + string(signer) + "/",
						presigner:  servedBy{presigner: presigner, address: addresses[server]},
					})
				})
			}
		}
	})
}

// servedBy sends the URLs that presigner signs to the gateway at address instead, with the host
// that they were signed for.
type servedBy struct {
	presigner
	address string
}

func (p servedBy) presign(ctx context.Context, t *testing.T, in presignInput) presignedRequest {
	req := p.presigner.presign(ctx, t, in)
	u, err := url.Parse(req.url)
	require.NoError(t, err)
	req.host, u.Host = u.Host, p.address
	req.url = u.String()
	return req
}

// TestMetadataAcrossHandlers checks that objects uploaded through either handler set read back the
// same through the other. minio's handlers store the standard headers under lowercase keys and the
// api package under canonical ones, and objects that minio's handlers wrote stay that way once the
// api package serves them.
func TestMetadataAcrossHandlers(t *testing.T) {
	runAcrossHandlers(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 0, UplinkCount: 1,
	}, func(ctx *testcontext.Context, t *testing.T, clients map[gatewayKind]*s3.Client) {
		bucket := testrand.BucketName()
		require.NoError(t, createBucket(ctx, clients[apiGateway], bucket, false, false))

		for _, pair := range handlerPairs {
			writer, reader := pair[0], pair[1]
			writeMetadataObjects(ctx, t, clients[writer], bucket, "-"+string(writer))
			for _, operation := range metadataOperations {
				require.Equal(t, wantMetadata(operation, writer, reader), readMetadata(ctx, t, clients[reader], bucket, operation+"-"+string(writer)),
					"%s written by %s, read by %s", operation, writer, reader)
			}
		}
	})
}

// TestUploadDownloadAcrossHandlers checks that objects uploaded through either handler set download
// the same through the other.
func TestUploadDownloadAcrossHandlers(t *testing.T) {
	runAcrossHandlers(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 1, UplinkCount: 1,
	}, func(ctx *testcontext.Context, t *testing.T, clients map[gatewayKind]*s3.Client) {
		bucket := testrand.BucketName()
		require.NoError(t, createBucket(ctx, clients[apiGateway], bucket, false, false))

		objects := []struct {
			name  string
			parts [][]byte
		}{
			// Enough data for a remote segment.
			{name: "single", parts: [][]byte{testrand.BytesInt(5000)}},
			{name: "multipart", parts: [][]byte{testrand.Bytes(5 * memory.MiB), testrand.Bytes(3 * memory.MiB)}},
		}

		for _, pair := range handlerPairs {
			writer, reader := clients[pair[0]], clients[pair[1]]
			for _, object := range objects {
				key := object.name + "-" + string(pair[0])
				msg := object.name + " written by " + string(pair[0])

				var etag *string
				if len(object.parts) == 1 {
					out, err := putObject(ctx, writer, bucket, key, bytes.NewReader(object.parts[0]))
					require.NoError(t, err, msg)
					etag = out.ETag
				} else {
					out, err := putObjectMultipart(ctx, writer, &s3.CreateMultipartUploadInput{Bucket: new(bucket), Key: new(key)}, object.parts...)
					require.NoError(t, err, msg)
					etag = out.ETag
				}

				data := bytes.Join(object.parts, nil)
				got, err := getObject(ctx, reader, bucket, key, "")
				require.NoError(t, err, msg)
				body, err := io.ReadAll(got.Body)
				require.NoError(t, errs.Combine(err, got.Body.Close()), msg)
				require.Equal(t, data, body, msg)
				require.Equal(t, aws.ToString(etag), aws.ToString(got.ETag), msg)

				// A range across the end of the first part, cut short at the end of a single-part
				// object.
				start := len(object.parts[0]) - 100
				end := min(start+200, len(data))
				got, err = reader.GetObject(ctx, &s3.GetObjectInput{
					Bucket: new(bucket),
					Key:    new(key),
					Range:  new(fmt.Sprintf("bytes=%d-%d", start, end-1)),
				})
				require.NoError(t, err, msg)
				body, err = io.ReadAll(got.Body)
				require.NoError(t, errs.Combine(err, got.Body.Close()), msg)
				require.Equal(t, data[start:end], body, msg)
			}
		}
	})
}

// TestMultipartUploadAcrossHandlers checks multipart uploads that one handler set starts and the
// other continues, lists, and completes or aborts.
func TestMultipartUploadAcrossHandlers(t *testing.T) {
	runAcrossHandlers(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 1, UplinkCount: 1,
	}, func(ctx *testcontext.Context, t *testing.T, clients map[gatewayKind]*s3.Client) {
		bucket := testrand.BucketName()
		require.NoError(t, createBucket(ctx, clients[apiGateway], bucket, false, false))

		// Every part but the last needs the minimum part size.
		parts := [][]byte{testrand.Bytes(5 * memory.MiB), testrand.BytesInt(100)}

		for _, pair := range handlerPairs {
			starter, finisher := clients[pair[0]], clients[pair[1]]
			t.Run("started by "+string(pair[0]), func(t *testing.T) {
				key := "completed-" + string(pair[0])
				created, err := starter.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
					Bucket:      new(bucket),
					Key:         new(key),
					ContentType: new("text/plain"),
					Metadata:    map[string]string{"foo": "bar"},
				})
				require.NoError(t, err)

				var completed []types.CompletedPart
				for i, client := range []*s3.Client{starter, finisher} {
					partNumber := int32(i + 1)
					part, err := client.UploadPart(ctx, &s3.UploadPartInput{
						Bucket:     new(bucket),
						Key:        new(key),
						UploadId:   created.UploadId,
						PartNumber: new(partNumber),
						Body:       bytes.NewReader(parts[i]),
					})
					require.NoError(t, err)
					completed = append(completed, types.CompletedPart{
						ETag:              part.ETag,
						PartNumber:        new(partNumber),
						ChecksumCRC32:     part.ChecksumCRC32,
						ChecksumCRC64NVME: part.ChecksumCRC64NVME,
					})
				}

				uploads, err := finisher.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: new(bucket), Prefix: new(key)})
				require.NoError(t, err)
				require.Len(t, uploads.Uploads, 1)
				require.Equal(t, aws.ToString(created.UploadId), aws.ToString(uploads.Uploads[0].UploadId))

				listed, err := finisher.ListParts(ctx, &s3.ListPartsInput{Bucket: new(bucket), Key: new(key), UploadId: created.UploadId})
				require.NoError(t, err)
				require.Len(t, listed.Parts, 2)
				for i, part := range listed.Parts {
					require.Equal(t, aws.ToString(completed[i].ETag), aws.ToString(part.ETag))
					require.EqualValues(t, len(parts[i]), aws.ToInt64(part.Size))
				}

				out, err := finisher.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
					Bucket:          new(bucket),
					Key:             new(key),
					UploadId:        created.UploadId,
					MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
				})
				require.NoError(t, err)

				for _, client := range []*s3.Client{starter, finisher} {
					got, err := getObject(ctx, client, bucket, key, "")
					require.NoError(t, err)
					data, err := io.ReadAll(got.Body)
					require.NoError(t, errs.Combine(err, got.Body.Close()))
					require.Equal(t, bytes.Join(parts, nil), data)
					require.Equal(t, aws.ToString(out.ETag), aws.ToString(got.ETag))
					require.Equal(t, "text/plain", aws.ToString(got.ContentType))
					require.Equal(t, map[string]string{"foo": "bar"}, got.Metadata)
				}

				key = "aborted-" + string(pair[0])
				created, err = starter.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: new(bucket), Key: new(key)})
				require.NoError(t, err)
				_, err = starter.UploadPart(ctx, &s3.UploadPartInput{
					Bucket:     new(bucket),
					Key:        new(key),
					UploadId:   created.UploadId,
					PartNumber: new(int32(1)),
					Body:       bytes.NewReader(parts[1]),
				})
				require.NoError(t, err)
				_, err = finisher.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: new(bucket), Key: new(key), UploadId: created.UploadId})
				require.NoError(t, err)
				uploads, err = starter.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: new(bucket), Prefix: new(key)})
				require.NoError(t, err)
				require.Empty(t, uploads.Uploads)
			})
		}
	})
}

// TestUploadPartCopyAcrossHandlers checks parts that one handler set copies into a multipart upload
// that the other started, from an object that the other wrote.
func TestUploadPartCopyAcrossHandlers(t *testing.T) {
	runAcrossHandlers(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 0, UplinkCount: 1,
	}, func(ctx *testcontext.Context, t *testing.T, clients map[gatewayKind]*s3.Client) {
		bucket := testrand.BucketName()
		require.NoError(t, createBucket(ctx, clients[apiGateway], bucket, false, false))

		for _, pair := range handlerPairs {
			starter, copier := clients[pair[0]], clients[pair[1]]
			t.Run("started by "+string(pair[0]), func(t *testing.T) {
				source, key, data := "source-"+string(pair[0]), "copy-"+string(pair[0]), testrand.BytesInt(100)
				_, err := putObject(ctx, starter, bucket, source, bytes.NewReader(data))
				require.NoError(t, err)

				created, err := starter.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: new(bucket), Key: new(key)})
				require.NoError(t, err)
				part, err := copier.UploadPartCopy(ctx, &s3.UploadPartCopyInput{
					Bucket:     new(bucket),
					Key:        new(key),
					UploadId:   created.UploadId,
					PartNumber: new(int32(1)),
					CopySource: new(copySource(bucket, source, "")),
				})
				require.NoError(t, err)

				_, err = starter.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
					Bucket:   new(bucket),
					Key:      new(key),
					UploadId: created.UploadId,
					MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{
						ETag:              part.CopyPartResult.ETag,
						PartNumber:        new(int32(1)),
						ChecksumCRC32:     part.CopyPartResult.ChecksumCRC32,
						ChecksumCRC64NVME: part.CopyPartResult.ChecksumCRC64NVME,
					}}},
				})
				require.NoError(t, err)

				got, err := getObjectData(ctx, copier, bucket, key, "")
				require.NoError(t, err)
				require.Equal(t, data, got)
			})
		}
	}, withUploadPartCopy)
}

// TestListingAcrossHandlers checks listings whose first page one handler set answers and whose
// other pages the other one does.
func TestListingAcrossHandlers(t *testing.T) {
	runAcrossHandlers(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 0, UplinkCount: 1,
	}, func(ctx *testcontext.Context, t *testing.T, clients map[gatewayKind]*s3.Client) {
		client := clients[apiGateway]
		bucket := testrand.BucketName()
		require.NoError(t, createBucket(ctx, client, bucket, true, false))

		keys := []string{"a", "b", "c", "d", "e"}
		var versions []string
		for _, key := range keys {
			for range 2 {
				out, err := putObject(ctx, client, bucket, key, bytes.NewReader(testrand.BytesInt(10)))
				require.NoError(t, err)
				versions = append(versions, key+"@"+aws.ToString(out.VersionId))
			}
		}
		slices.Sort(versions)

		for _, key := range []string{"upload-a", "upload-a", "upload-b"} {
			_, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: new(bucket), Key: new(key)})
			require.NoError(t, err)
		}
		all, err := client.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: new(bucket)})
		require.NoError(t, err)
		var uploads []string
		for _, upload := range all.Uploads {
			uploads = append(uploads, aws.ToString(upload.Key)+"@"+aws.ToString(upload.UploadId))
		}
		require.Len(t, uploads, 3)

		created, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: new(bucket), Key: new("parts")})
		require.NoError(t, err)
		uploads = append(uploads, "parts@"+aws.ToString(created.UploadId))
		slices.Sort(uploads)
		var parts []string
		for partNumber := range int32(3) {
			out, err := client.UploadPart(ctx, &s3.UploadPartInput{
				Bucket:     new(bucket),
				Key:        new("parts"),
				UploadId:   created.UploadId,
				PartNumber: new(partNumber + 1),
				Body:       bytes.NewReader(testrand.BytesInt(10)),
			})
			require.NoError(t, err)
			parts = append(parts, aws.ToString(out.ETag))
		}

		for _, pair := range handlerPairs {
			first, rest := clients[pair[0]], clients[pair[1]]
			t.Run("first page by "+string(pair[0]), func(t *testing.T) {
				// Each listing asks for pages of one or two items, and lists through first until
				// the first page is done and through rest after. The keys are encrypted, so they
				// list in no particular order.

				input := s3.ListObjectsV2Input{Bucket: new(bucket), MaxKeys: new(int32(2))}
				var got []string
				for client := first; ; client = rest {
					page, err := client.ListObjectsV2(ctx, &input)
					require.NoError(t, err)
					for _, object := range page.Contents {
						got = append(got, aws.ToString(object.Key))
					}
					if !aws.ToBool(page.IsTruncated) {
						break
					}
					input.ContinuationToken = page.NextContinuationToken
				}
				slices.Sort(got)
				require.Equal(t, keys, got, "ListObjectsV2")

				inputV1 := s3.ListObjectsInput{Bucket: new(bucket), MaxKeys: new(int32(2))}
				got = nil
				for client := first; ; client = rest {
					page, err := client.ListObjects(ctx, &inputV1)
					require.NoError(t, err)
					for _, object := range page.Contents {
						got = append(got, aws.ToString(object.Key))
					}
					if !aws.ToBool(page.IsTruncated) {
						break
					}
					inputV1.Marker = page.Contents[len(page.Contents)-1].Key
				}
				slices.Sort(got)
				require.Equal(t, keys, got, "ListObjects")

				versionsInput := s3.ListObjectVersionsInput{Bucket: new(bucket), MaxKeys: new(int32(2))}
				got = nil
				for client := first; ; client = rest {
					page, err := client.ListObjectVersions(ctx, &versionsInput)
					require.NoError(t, err)
					for _, version := range page.Versions {
						got = append(got, aws.ToString(version.Key)+"@"+aws.ToString(version.VersionId))
					}
					if !aws.ToBool(page.IsTruncated) {
						break
					}
					versionsInput.KeyMarker, versionsInput.VersionIdMarker = page.NextKeyMarker, page.NextVersionIdMarker
				}
				slices.Sort(got)
				require.Equal(t, versions, got, "ListObjectVersions")

				uploadsInput := s3.ListMultipartUploadsInput{Bucket: new(bucket), MaxUploads: new(int32(1))}
				got = nil
				for client := first; ; client = rest {
					page, err := client.ListMultipartUploads(ctx, &uploadsInput)
					require.NoError(t, err)
					for _, upload := range page.Uploads {
						got = append(got, aws.ToString(upload.Key)+"@"+aws.ToString(upload.UploadId))
					}
					if !aws.ToBool(page.IsTruncated) {
						break
					}
					uploadsInput.KeyMarker, uploadsInput.UploadIdMarker = page.NextKeyMarker, page.NextUploadIdMarker
				}
				slices.Sort(got)
				require.Equal(t, uploads, got, "ListMultipartUploads")

				partsInput := s3.ListPartsInput{Bucket: new(bucket), Key: new("parts"), UploadId: created.UploadId, MaxParts: new(int32(1))}
				got = nil
				for client := first; ; client = rest {
					page, err := client.ListParts(ctx, &partsInput)
					require.NoError(t, err)
					for _, part := range page.Parts {
						got = append(got, aws.ToString(part.ETag))
					}
					if !aws.ToBool(page.IsTruncated) {
						break
					}
					partsInput.PartNumberMarker = page.NextPartNumberMarker
				}
				require.Equal(t, parts, got, "ListParts")
			})
		}
	})
}

// TestCopyObjectAcrossHandlers checks copies that one handler set makes of objects the other wrote,
// whose metadata minio's handlers store under lowercase keys and the api package under canonical
// ones.
func TestCopyObjectAcrossHandlers(t *testing.T) {
	runAcrossHandlers(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 0, UplinkCount: 1,
	}, func(ctx *testcontext.Context, t *testing.T, clients map[gatewayKind]*s3.Client) {
		bucket := testrand.BucketName()
		require.NoError(t, createBucket(ctx, clients[apiGateway], bucket, false, false))

		replaced := func(reader gatewayKind, tags map[string]string) storedMetadata {
			want := storedMetadata{
				ContentType:        "application/json",
				Metadata:           map[string]string{"new": "value"},
				Tags:               tags,
				TagCount:           int32(len(tags)),
				ListedStorageClass: types.ObjectStorageClassStandard,
			}
			// minio's handlers never report the tag count.
			if reader == binaryGateway {
				want.TagCount = 0
			}
			return want
		}

		for _, pair := range handlerPairs {
			writer, copier := pair[0], pair[1]
			t.Run("written by "+string(writer)+", copied by "+string(copier), func(t *testing.T) {
				suffix := "-" + string(writer)
				writeMetadataObjects(ctx, t, clients[writer], bucket, suffix)
				source := copySource(bucket, "put"+suffix, "")
				client := clients[copier]

				_, err := client.CopyObject(ctx, &s3.CopyObjectInput{Bucket: new(bucket), Key: new("copied" + suffix), CopySource: new(source)})
				require.NoError(t, err)

				_, err = client.CopyObject(ctx, &s3.CopyObjectInput{
					Bucket:            new(bucket),
					Key:               new("replaced" + suffix),
					CopySource:        new(source),
					MetadataDirective: types.MetadataDirectiveReplace,
					ContentType:       new("application/json"),
					Metadata:          map[string]string{"new": "value"},
				})
				require.NoError(t, err)

				_, err = client.CopyObject(ctx, &s3.CopyObjectInput{
					Bucket:           new(bucket),
					Key:              new("retagged" + suffix),
					CopySource:       new(source),
					TaggingDirective: types.TaggingDirectiveReplace,
					Tagging:          new("new=tag"),
				})
				require.NoError(t, err)

				// Copying an object onto itself is how clients change its metadata.
				_, err = client.CopyObject(ctx, &s3.CopyObjectInput{
					Bucket:            new(bucket),
					Key:               new("multipart" + suffix),
					CopySource:        new(copySource(bucket, "multipart"+suffix, "")),
					MetadataDirective: types.MetadataDirectiveReplace,
					ContentType:       new("application/json"),
					Metadata:          map[string]string{"new": "value"},
				})
				require.NoError(t, err)

				tags := map[string]string{"project": "x", "team": "y z"}
				for _, reader := range []gatewayKind{binaryGateway, apiGateway} {
					read := func(key string) storedMetadata {
						return readMetadata(ctx, t, clients[reader], bucket, key+suffix)
					}
					msg := "read by " + string(reader)

					require.Equal(t, wantMetadata("copy", copier, reader), read("copied"), msg)
					require.Equal(t, replaced(reader, tags), read("replaced"), msg)
					require.Equal(t, replaced(reader, tags), read("multipart"), msg)

					retagged := wantMetadata("copy", copier, reader)
					retagged.Tags = map[string]string{"new": "tag"}
					if reader == apiGateway {
						retagged.TagCount = 1
					}
					require.Equal(t, retagged, read("retagged"), msg)
				}
			})
		}
	})
}

// TestVersionsAcrossHandlers checks that version IDs and delete markers that one handler set
// returns work with the other.
func TestVersionsAcrossHandlers(t *testing.T) {
	runAcrossHandlers(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 0, UplinkCount: 1,
	}, func(ctx *testcontext.Context, t *testing.T, clients map[gatewayKind]*s3.Client) {
		bucket := testrand.BucketName()
		require.NoError(t, createBucket(ctx, clients[apiGateway], bucket, true, false))

		for _, pair := range handlerPairs {
			writer, reader := clients[pair[0]], clients[pair[1]]
			t.Run("written by "+string(pair[0]), func(t *testing.T) {
				key := "versioned-" + string(pair[0])
				data := [][]byte{[]byte("one"), []byte("two")}
				var versionIDs []string
				for _, d := range data {
					out, err := putObject(ctx, writer, bucket, key, bytes.NewReader(d))
					require.NoError(t, err)
					versionIDs = append(versionIDs, aws.ToString(out.VersionId))
				}

				for i, versionID := range versionIDs {
					got, err := getObjectData(ctx, reader, bucket, key, versionID)
					require.NoError(t, err)
					require.Equal(t, data[i], got)
					head, err := headObject(ctx, reader, bucket, key, versionID)
					require.NoError(t, err)
					require.Equal(t, versionID, aws.ToString(head.VersionId))
				}

				listed, err := reader.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: new(bucket), Prefix: new(key)})
				require.NoError(t, err)
				require.Len(t, listed.Versions, 2)
				require.Equal(t, versionIDs[1], aws.ToString(listed.Versions[0].VersionId))
				require.Equal(t, versionIDs[0], aws.ToString(listed.Versions[1].VersionId))

				deleted, err := writer.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: new(bucket), Key: new(key)})
				require.NoError(t, err)
				require.True(t, aws.ToBool(deleted.DeleteMarker))
				_, err = getObject(ctx, reader, bucket, key, "")
				requireS3Error(t, err, http.StatusNotFound, "NoSuchKey")
				listed, err = reader.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: new(bucket), Prefix: new(key)})
				require.NoError(t, err)
				require.Len(t, listed.DeleteMarkers, 1)
				require.Equal(t, aws.ToString(deleted.VersionId), aws.ToString(listed.DeleteMarkers[0].VersionId))

				// Removing the delete marker restores the latest version.
				require.NoError(t, deleteObject(ctx, reader, bucket, key, aws.ToString(deleted.VersionId)))
				got, err := getObjectData(ctx, writer, bucket, key, "")
				require.NoError(t, err)
				require.Equal(t, data[1], got)

				require.NoError(t, deleteObject(ctx, reader, bucket, key, versionIDs[0]))
				_, err = getObject(ctx, writer, bucket, key, versionIDs[0])
				if pair[0] == binaryGateway {
					// minio's handlers answer NoSuchKey, where S3 answers NoSuchVersion.
					requireS3Error(t, err, http.StatusNotFound, "NoSuchKey")
				} else {
					requireS3Error(t, err, http.StatusNotFound, "NoSuchVersion")
				}
			})
		}
	})
}

// TestObjectLockAndTaggingAcrossHandlers checks that the tags, retention and legal holds that one
// handler set puts on an object, the other reads and enforces.
func TestObjectLockAndTaggingAcrossHandlers(t *testing.T) {
	runAcrossHandlers(t, objectLockPlanetConfig, func(ctx *testcontext.Context, t *testing.T, clients map[gatewayKind]*s3.Client) {
		bucket := testrand.BucketName()
		require.NoError(t, createBucket(ctx, clients[apiGateway], bucket, true, true))

		retainUntil := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
		bypassDelete := func(client *s3.Client, key, versionID string) error {
			_, err := client.DeleteObject(ctx, &s3.DeleteObjectInput{
				Bucket:                    new(bucket),
				Key:                       new(key),
				VersionId:                 new(versionID),
				BypassGovernanceRetention: new(true),
			})
			return err
		}

		for _, pair := range handlerPairs {
			setter, enforcer := clients[pair[0]], clients[pair[1]]
			t.Run("set by "+string(pair[0]), func(t *testing.T) {
				key := "governed-" + string(pair[0])
				out, err := putObject(ctx, setter, bucket, key, bytes.NewReader(testrand.BytesInt(10)))
				require.NoError(t, err)
				versionID := aws.ToString(out.VersionId)

				tags := []types.Tag{{Key: new("a"), Value: new("1")}, {Key: new("b"), Value: new("2 3")}}
				_, err = setter.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{
					Bucket:  new(bucket),
					Key:     new(key),
					Tagging: &types.Tagging{TagSet: tags},
				})
				require.NoError(t, err)
				tagging, err := enforcer.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: new(bucket), Key: new(key)})
				require.NoError(t, err)
				require.Equal(t, map[string]string{"a": "1", "b": "2 3"}, tagSetToMap(tagging.TagSet))

				_, err = putObjectRetention(ctx, setter, bucket, key, lockModeGovernance, retainUntil, versionID)
				require.NoError(t, err)
				retention, err := getObjectRetention(ctx, enforcer, bucket, key, versionID)
				require.NoError(t, err)
				require.Equal(t, types.ObjectLockRetentionModeGovernance, retention.Retention.Mode)
				require.True(t, retainUntil.Equal(aws.ToTime(retention.Retention.RetainUntilDate)), "%s", retention.Retention.RetainUntilDate)
				requireS3Error(t, deleteObject(ctx, enforcer, bucket, key, versionID), http.StatusForbidden, "AccessDenied")

				_, err = putObjectLegalHold(ctx, setter, bucket, key, legalHoldOn, versionID)
				require.NoError(t, err)
				legalHold, err := getObjectLegalHold(ctx, enforcer, bucket, key, versionID)
				require.NoError(t, err)
				require.Equal(t, types.ObjectLockLegalHoldStatusOn, legalHold.LegalHold.Status)
				requireS3Error(t, bypassDelete(enforcer, key, versionID), http.StatusForbidden, "AccessDenied")

				_, err = putObjectLegalHold(ctx, enforcer, bucket, key, legalHoldOff, versionID)
				require.NoError(t, err)
				require.NoError(t, bypassDelete(setter, key, versionID))

				key = "compliance-" + string(pair[0])
				out, err = putObjectWithRetention(ctx, setter, bucket, key, lockModeCompliance, retainUntil)
				require.NoError(t, err)
				versionID = aws.ToString(out.VersionId)
				head, err := headObject(ctx, enforcer, bucket, key, versionID)
				require.NoError(t, err)
				require.Equal(t, types.ObjectLockModeCompliance, head.ObjectLockMode)
				require.True(t, retainUntil.Equal(aws.ToTime(head.ObjectLockRetainUntilDate)), "%s", head.ObjectLockRetainUntilDate)
				requireS3Error(t, bypassDelete(enforcer, key, versionID), http.StatusForbidden, "AccessDenied")
			})
		}
	})
}

// TestBucketSettingsAcrossHandlers checks that the bucket settings that one handler set writes, the
// other reads and applies.
func TestBucketSettingsAcrossHandlers(t *testing.T) {
	planetConfig := objectLockPlanetConfig
	planetConfig.Reconfigure.Satellite = func(log *zap.Logger, index int, config *satellite.Config) {
		config.Metainfo.BucketTaggingEnabled = true
	}
	runAcrossHandlers(t, planetConfig, func(ctx *testcontext.Context, t *testing.T, clients map[gatewayKind]*s3.Client) {
		for _, pair := range handlerPairs {
			writer, reader := clients[pair[0]], clients[pair[1]]
			t.Run("written by "+string(pair[0]), func(t *testing.T) {
				bucket := testrand.BucketName()
				require.NoError(t, createBucket(ctx, writer, bucket, false, false))

				for _, status := range []types.BucketVersioningStatus{types.BucketVersioningStatusEnabled, types.BucketVersioningStatusSuspended} {
					_, err := writer.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
						Bucket:                  new(bucket),
						VersioningConfiguration: &types.VersioningConfiguration{Status: status},
					})
					require.NoError(t, err)
					versioning, err := reader.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: new(bucket)})
					require.NoError(t, err)
					require.Equal(t, status, versioning.Status)
				}

				_, err := writer.PutBucketTagging(ctx, &s3.PutBucketTaggingInput{
					Bucket:  new(bucket),
					Tagging: &types.Tagging{TagSet: []types.Tag{{Key: new("a"), Value: new("1")}, {Key: new("b"), Value: new("2 3")}}},
				})
				require.NoError(t, err)
				tagging, err := reader.GetBucketTagging(ctx, &s3.GetBucketTaggingInput{Bucket: new(bucket)})
				require.NoError(t, err)
				require.Equal(t, map[string]string{"a": "1", "b": "2 3"}, tagSetToMap(tagging.TagSet))
				_, err = reader.DeleteBucketTagging(ctx, &s3.DeleteBucketTaggingInput{Bucket: new(bucket)})
				require.NoError(t, err)
				_, err = writer.GetBucketTagging(ctx, &s3.GetBucketTaggingInput{Bucket: new(bucket)})
				requireS3Error(t, err, http.StatusNotFound, "NoSuchTagSet")

				lockBucket := testrand.BucketName()
				require.NoError(t, createBucket(ctx, writer, lockBucket, true, true))
				rule := &types.ObjectLockRule{DefaultRetention: &types.DefaultRetention{
					Mode: types.ObjectLockRetentionModeGovernance,
					Days: new(int32(1)),
				}}
				_, err = putObjectLockConfiguration(ctx, writer, lockBucket, string(types.ObjectLockEnabledEnabled), rule)
				require.NoError(t, err)
				config, err := getObjectLockConfiguration(ctx, reader, lockBucket)
				require.NoError(t, err)
				require.Equal(t, types.ObjectLockEnabledEnabled, config.ObjectLockConfiguration.ObjectLockEnabled)
				require.Equal(t, rule, config.ObjectLockConfiguration.Rule)

				// The bucket's default retention applies to an object that the reader writes.
				out, err := putObject(ctx, reader, lockBucket, "defaulted", bytes.NewReader(testrand.BytesInt(10)))
				require.NoError(t, err)
				head, err := headObject(ctx, writer, lockBucket, "defaulted", aws.ToString(out.VersionId))
				require.NoError(t, err)
				require.Equal(t, types.ObjectLockModeGovernance, head.ObjectLockMode)
				require.WithinDuration(t, time.Now().Add(24*time.Hour), aws.ToTime(head.ObjectLockRetainUntilDate), time.Minute)
			})
		}
	})
}

// TestBucketNotificationsAcrossHandlers checks that the bucket notification configuration that one
// handler set writes, the other reads and replaces.
func TestBucketNotificationsAcrossHandlers(t *testing.T) {
	testplanet.Run(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 0, UplinkCount: 1,
		Reconfigure: eventingReconfigure,
	}, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		access := eventingAccess(ctx, t, planet)
		gateways, closeGateways := newTestGateways(t, ctx, planet)
		defer closeGateways()
		clients := make(map[gatewayKind]*s3.Client)
		for kind, gw := range gateways {
			clients[kind] = gw.clientFor(t, access)
		}

		for _, pair := range handlerPairs {
			writer, reader := clients[pair[0]], clients[pair[1]]
			t.Run("written by "+string(pair[0]), func(t *testing.T) {
				bucket := testrand.BucketName()
				require.NoError(t, createBucket(ctx, writer, bucket, false, false))

				get := func(client *s3.Client) []types.TopicConfiguration {
					out, err := client.GetBucketNotificationConfiguration(ctx, &s3.GetBucketNotificationConfigurationInput{Bucket: new(bucket)})
					require.NoError(t, err)
					return out.TopicConfigurations
				}
				put := func(client *s3.Client, config types.NotificationConfiguration) {
					_, err := client.PutBucketNotificationConfiguration(ctx, &s3.PutBucketNotificationConfigurationInput{
						Bucket:                    new(bucket),
						NotificationConfiguration: &config,
					})
					require.NoError(t, err)
				}

				config := topicNotification("uploads")
				put(writer, config)
				require.Equal(t, config.TopicConfigurations, get(reader))

				replacement := topicNotification("replacement")
				put(reader, replacement)
				require.Equal(t, replacement.TopicConfigurations, get(writer))

				put(reader, types.NotificationConfiguration{})
				require.Empty(t, get(writer))
			})
		}
	})
}

// TestAnswersAcrossHandlers compares how both handler sets answer the same requests, in the shapes
// that clients send to edge, which documents what stays the same for clients when edge switches
// from minio's handlers to the api package and what changes. The answers must be the same except
// for the known differences each request records, with why the api package's answer is kept over
// minio's. Where clients depend on minio's answer, the api package matches it instead, even where
// S3 answers otherwise, as with If-Match on writes and non-ASCII metadata.
func TestAnswersAcrossHandlers(t *testing.T) {
	planetConfig := objectLockPlanetConfig
	// Every part of a multipart upload but the last needs the minimum part size, which makes a
	// remote segment.
	planetConfig.StorageNodeCount = 1
	// Both handler sets create buckets in the same project.
	planetConfig.Reconfigure.Satellite = func(log *zap.Logger, index int, config *satellite.Config) {
		config.Metainfo.ProjectLimits.MaxBuckets = 100
	}
	testplanet.Run(t, planetConfig, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		access := planet.Uplinks[0].Access[planet.Satellites[0].ID()]
		credentials := aws.Credentials{AccessKeyID: base58.Encode(testrand.BytesInt(20)), SecretAccessKey: base58.Encode(testrand.BytesInt(20))}
		gateways, closeGateways := newTestGateways(t, ctx, planet, withDomain(answersDomain))
		defer closeGateways()
		addresses := make(map[gatewayKind]string)
		for kind, gw := range gateways {
			addresses[kind] = gw.serveWith(t, access, credentials.AccessKeyID, credentials.SecretAccessKey)
		}
		// Each grant's gateways serve the same project with an access grant restricted to it.
		grantAddresses := map[accessGrant]map[gatewayKind]string{fullGrant: addresses}
		for grant, permission := range map[accessGrant]uplink.Permission{
			readOnlyGrant:   {AllowDownload: true, AllowList: true},
			uploadOnlyGrant: {AllowUpload: true},
			noDeleteGrant:   {AllowDownload: true, AllowUpload: true, AllowList: true},
		} {
			restricted, err := access.Share(permission)
			require.NoError(t, err)
			grantAddresses[grant] = make(map[gatewayKind]string)
			for kind, gw := range gateways {
				grantAddresses[grant][kind] = gw.serveWith(t, restricted, credentials.AccessKeyID, credentials.SecretAccessKey)
			}
		}
		// The binary serves both handler sets with its CORS handling, as edge serves both behind one
		// CORS handler, where the api package alone answers no CORS headers.
		binaryAddresses := map[gatewayKind]string{
			binaryGateway: addresses[binaryGateway],
			apiGateway:    gateways[binaryGateway].serveBinary(t, access, credentials.AccessKeyID, credentials.SecretAccessKey, append(gateways[binaryGateway].flags, "--new-api")...),
		}
		client := createS3Client(addresses[apiGateway], credentials.AccessKeyID, credentials.SecretAccessKey)

		const bucket, versioned, locked = "plain", "versioned", "locked"
		require.NoError(t, createBucket(ctx, client, bucket, false, false))
		require.NoError(t, createBucket(ctx, client, versioned, true, false))
		require.NoError(t, createBucket(ctx, client, locked, true, true))

		// Keys that listings must encode or escape.
		for _, key := range []string{"a b", "a+b", "a%b", "ü", "tab\tkey", `x&<>"'`, "dir/one", "dir/sub/two", "dir/sub/three", "dir/päth", "trailing/", "zz"} {
			_, err := putObject(ctx, client, bucket, key, bytes.NewReader([]byte("data")))
			require.NoError(t, err)
		}
		_, err := client.PutObject(ctx, &s3.PutObjectInput{
			Bucket:             new(bucket),
			Key:                new("meta"),
			Body:               bytes.NewReader([]byte("hello world")),
			ContentType:        new("text/plain"),
			CacheControl:       new("max-age=60"),
			ContentDisposition: new(`attachment; filename="a b.txt"`),
			ContentEncoding:    new("identity"),
			ContentLanguage:    new("en-NZ"),
			Expires:            new(time.Date(2026, time.October, 21, 7, 28, 0, 0, time.UTC)),
			Metadata:           map[string]string{"foo": "bar", "Mixed-Case": "Value"},
		})
		require.NoError(t, err)
		_, err = client.PutObject(ctx, &s3.PutObjectInput{Bucket: new(bucket), Key: new("tagged"), Body: bytes.NewReader([]byte("x")), Tagging: new("a=1&b=2")})
		require.NoError(t, err)
		_, err = client.PutObject(ctx, &s3.PutObjectInput{Bucket: new(bucket), Key: new("unicode-metadata"), Body: bytes.NewReader([]byte("x")), Metadata: map[string]string{"name": "ünï"}})
		require.NoError(t, err)
		_, err = putObjectMultipart(ctx, client, &s3.CreateMultipartUploadInput{Bucket: new(bucket), Key: new("multipart")}, testrand.Bytes(5*memory.MiB), []byte("tail"))
		require.NoError(t, err)

		var versionIDs []string
		for range 3 {
			out, err := putObject(ctx, client, versioned, "key", bytes.NewReader([]byte("version")))
			require.NoError(t, err)
			versionIDs = append(versionIDs, aws.ToString(out.VersionId))
		}
		_, err = client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: new(versioned), Key: new("deleted")})
		require.NoError(t, err)
		// A version under a prefix, for listings with a delimiter.
		_, err = putObject(ctx, client, versioned, "dir/one", bytes.NewReader([]byte("version")))
		require.NoError(t, err)

		_, err = putObjectWithRetention(ctx, client, locked, "retained", lockModeGovernance, time.Now().Add(time.Hour).Truncate(time.Second))
		require.NoError(t, err)
		held, err := putObject(ctx, client, locked, "held", bytes.NewReader([]byte("x")))
		require.NoError(t, err)
		_, err = putObjectLegalHold(ctx, client, locked, "held", legalHoldOn, aws.ToString(held.VersionId))
		require.NoError(t, err)

		query := func(pairs ...string) url.Values {
			values := url.Values{}
			for i := 0; i < len(pairs); i += 2 {
				values.Set(pairs[i], pairs[i+1])
			}
			return values
		}
		object := func(bucket, key string) string { return "/" + bucket + "/" + escapeKey(key) }
		ownerWithoutFetchOwner := answerDifferences{
			// minio's handlers list owners without fetch-owner, which S3 only lists with it. Clients
			// that need owners ask for them with fetch-owner, as S3 requires.
			"/ListBucketResult/Contents/Owner/ID": {binaryGateway: ownerID},
		}
		// minio's handlers add elements that S3 doesn't have, which clients written for S3 don't
		// read.
		versionElements := answerDifferences{
			"/ListVersionsResult/Version/IsDeleteMarker": {binaryGateway: "false"},
		}
		versionAndMarkerElements := versionElements.and(answerDifferences{
			"/ListVersionsResult/DeleteMarker/IsDeleteMarker": {binaryGateway: "true"},
			"/ListVersionsResult/DeleteMarker/ETag":           {binaryGateway: ""},
			"/ListVersionsResult/DeleteMarker/Size":           {binaryGateway: "0"},
			"/ListVersionsResult/DeleteMarker/StorageClass":   {binaryGateway: "STANDARD"},
		})
		tagCount := answerDifferences{
			// minio's handlers don't report the tag count, which S3 does. An added header breaks no
			// client.
			"X-Amz-Tagging-Count": {apiGateway: "2"},
		}

		written := []string{
			// Each handler set writes its own objects, a moment apart.
			"Last-Modified", "/CopyObjectResult/LastModified", "/ListPartsResult/Part/LastModified",
		}
		const hello = "hello world"
		helloETag := `"5eb63bbbe01eeed093cb22bb8f5acdc3"`
		helloSHA256 := sha256.Sum256([]byte(hello))
		helloCRC32C := base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, crc32.Checksum([]byte(hello), crc32.MakeTable(crc32.Castagnoli))))
		// Clients that send Content-MD5 on every request send this one without a body.
		const emptyMD5 = "1B2M2Y8AsgTpgAmY7PhCfg=="
		retainUntil := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
		// S3 answers the date with milliseconds.
		retainUntilMillis := strings.TrimSuffix(retainUntil, "Z") + ".000Z"
		retention := `<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>` + retainUntil + `</RetainUntilDate></Retention>`
		accessDeniedMessage := answerDifferences{
			// minio's handlers end the message with a full stop, unlike S3. Clients go by the error
			// code, not its message.
			"/Error/Message": {binaryGateway: "Access Denied.", apiGateway: "Access Denied"},
		}
		storageClass := answerDifferences{
			// minio's handlers answer the default storage class, which S3 leaves out and clients
			// read as STANDARD.
			"X-Amz-Storage-Class": {binaryGateway: "STANDARD"},
		}
		// minio's handlers answer 10000 as the default limit, where S3 answers 1000, and leave out
		// the uploads' owner and storage class. Clients page by IsTruncated and the markers, and no
		// production listing without a limit came near 1000 uploads.
		uploadLimit := answerDifferences{
			"/ListMultipartUploadsResult/MaxUploads": {binaryGateway: "10000", apiGateway: "1000"},
		}
		uploadElements := uploadLimit.and(answerDifferences{
			"/ListMultipartUploadsResult/Upload/Initiator/ID": {binaryGateway: "", apiGateway: ownerID},
			"/ListMultipartUploadsResult/Upload/Owner/ID":     {binaryGateway: "", apiGateway: ownerID},
			"/ListMultipartUploadsResult/Upload/StorageClass": {binaryGateway: "", apiGateway: "STANDARD"},
		})
		// minio's handlers answer display names, which the api package leaves out because they
		// only repeat the owner's ID.
		partNames := answerDifferences{
			"/ListPartsResult/Initiator/DisplayName": {binaryGateway: ownerID},
			"/ListPartsResult/Owner/DisplayName":     {binaryGateway: ownerID},
		}
		partElements := partNames.and(answerDifferences{
			// minio's handlers answer 10000 as the default limit, where S3 answers 1000. Clients
			// page by IsTruncated and the part number marker, and no production listing without a
			// limit came near 1000 parts.
			"/ListPartsResult/MaxParts": {binaryGateway: "10000", apiGateway: "1000"},
		})
		notSupportedMessage := answerDifferences{
			// Neither supports it, and they word that differently. Clients go by the error code.
			"/Error/Message": {binaryGateway: "A header you provided implies functionality that is not implemented", apiGateway: "The specified operation is not supported."},
		}
		aclElements := answerDifferences{
			// minio's handlers answer the policy as plain text, without the owner's ID. The api
			// package answers it like S3, as XML with the owner, which is what SDKs parse.
			"Content-Type":                  {binaryGateway: "text/plain; charset=utf-8", apiGateway: "application/xml"},
			"Accept-Ranges":                 {apiGateway: "bytes"},
			"/AccessControlPolicy/Owner/ID": {binaryGateway: "", apiGateway: ownerID},
			"/AccessControlPolicy/AccessControlList/Grant/Grantee/ID": {apiGateway: ownerID},
		}
		// failedCondition is what differs when a condition fails: S3 names it, in an added element.
		failedCondition := func(name string) answerDifferences {
			return answerDifferences{"/Error/Condition": {apiGateway: name}}
		}
		deniedVersionID := answerDifferences{
			// minio's handlers answer an empty version ID with each entry they can't delete, which
			// clients don't read.
			"/DeleteResult/Error/VersionId": {binaryGateway: ""},
		}
		completeCacheControl := answerDifferences{
			// minio's handlers answer Cache-Control: no-cache, which S3 and the api package leave
			// out. It only kept proxies from buffering the answer.
			"Cache-Control": {binaryGateway: "no-cache"},
		}
		// continued lists a page of three keys of the bucket and then the rest from its
		// continuation token, each with the query pairs. Each handler set continues from its own
		// token.
		continued := func(name string, auth sameAnswerAuth, differs answerDifferences, pairs ...string) sameAnswerCase {
			first, rest := query(append([]string{"list-type", "2"}, pairs...)...), query(append([]string{"list-type", "2", "continuation-token", "{token}"}, pairs...)...)
			first.Set("max-keys", "3")
			return sameAnswerCase{name: name, request: sameAnswerRequest{path: "/" + bucket, query: first, auth: auth, captures: map[string]string{"{token}": "/ListBucketResult/NextContinuationToken"}},
				differs: differs, then: []sameAnswerStep{{request: sameAnswerRequest{path: "/" + bucket, query: rest, auth: auth}, differs: differs}}}
		}
		// withUpload starts a multipart upload of key in the bucket, takes the steps, which can
		// name the upload's {uploadId}, and aborts it.
		withUpload := func(name, key string, steps ...sameAnswerStep) sameAnswerCase {
			return sameAnswerCase{name: name, request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, key), query: query("uploads", ""),
				captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}},
				then: append(steps, sameAnswerStep{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, key), query: query("uploadId", "{uploadId}")}})}
		}
		part := func(key string, request sameAnswerRequest) sameAnswerRequest {
			request.method, request.path, request.body = http.MethodPut, object(bucket, key), hello
			request.query = query("partNumber", "1", "uploadId", "{uploadId}")
			return request
		}
		head := func(path string) sameAnswerStep {
			return sameAnswerStep{request: sameAnswerRequest{method: http.MethodHead, path: path}, varies: written}
		}
		headWith := func(path string, differs answerDifferences) sameAnswerStep {
			step := head(path)
			step.differs = differs
			return step
		}
		putHello := func(path string) sameAnswerStep {
			return sameAnswerStep{request: sameAnswerRequest{method: http.MethodPut, path: path, body: hello, contentMD5: true}}
		}

		for _, tc := range []sameAnswerCase{
			// ListObjectsV2 as minio-go, rclone, boto3 and aws-sdk-go-v2 send it.
			{name: "ListObjectsV2 like minio-go", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "delimiter", "/", "encoding-type", "url", "fetch-owner", "true", "prefix", "")}},
			{name: "ListObjectsV2 like minio-go, prefix", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "delimiter", "/", "encoding-type", "url", "fetch-owner", "true", "prefix", "dir/")}},
			{name: "ListObjectsV2 like rclone", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "delimiter", "/", "encoding-type", "url", "max-keys", "1000", "prefix", "")}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 recursive, encoded", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "encoding-type", "url", "max-keys", "1000", "prefix", "")}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 recursive", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "prefix", "")}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 max-keys", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "encoding-type", "url", "max-keys", "2")}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 start-after", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "encoding-type", "url", "start-after", "dir/sub/two")}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 prefix ending mid-name", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "delimiter", "/", "encoding-type", "url", "prefix", "dir/su")}},
			{name: "ListObjectsV2 other delimiter", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "delimiter", "-", "encoding-type", "url")}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 prefix with a space", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "encoding-type", "url", "prefix", "a ")}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 missing bucket", request: sameAnswerRequest{path: "/missing", query: query("list-type", "2")}},

			// ListObjects as rclone, boto3, aws-sdk-go and Veeam send it.
			{name: "ListObjects prefix", request: sameAnswerRequest{path: "/" + bucket, query: query("delimiter", "/", "max-keys", "1000", "prefix", "dir/")}},
			{name: "ListObjects encoded", request: sameAnswerRequest{path: "/" + bucket, query: query("delimiter", "/", "encoding-type", "url", "prefix", "")}},
			{name: "ListObjects like Veeam", request: sameAnswerRequest{path: "/" + bucket, query: query("delimiter", "/", "max-keys", "1000")}},
			{name: "ListObjects marker", request: sameAnswerRequest{path: "/" + bucket, query: query("marker", "dir/one", "encoding-type", "url")}},
			{name: "ListObjects truncated without delimiter", request: sameAnswerRequest{path: "/" + bucket, query: query("max-keys", "2", "encoding-type", "url")}, differs: answerDifferences{
				// minio's handlers answer NextMarker without a delimiter, which S3 only answers
				// with one. Clients continue from the last key instead, as SDKs and rclone do.
				"/ListBucketResult/NextMarker": {binaryGateway: "dir/sub/three"},
			}},

			// ListObjectVersions as Veeam sends it.
			{name: "ListObjectVersions", request: sameAnswerRequest{path: "/" + versioned, query: query("versions", "", "prefix", "")}, differs: versionAndMarkerElements},
			{name: "ListObjectVersions encoded", request: sameAnswerRequest{path: "/" + versioned, query: query("versions", "", "encoding-type", "url")}, differs: versionAndMarkerElements},
			{name: "ListObjectVersions markers", request: sameAnswerRequest{path: "/" + versioned, query: query("versions", "", "prefix", "key", "key-marker", "key", "version-id-marker", versionIDs[1])}, differs: versionElements},
			{name: "ListObjectVersions max-keys", request: sameAnswerRequest{path: "/" + versioned, query: query("versions", "", "max-keys", "1")}, differs: versionElements},

			{name: "HEAD", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "a b")}},
			{name: "GET", request: sameAnswerRequest{path: object(bucket, "a b")}},
			{name: "HEAD headers", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta")}},
			{name: "GET headers", request: sameAnswerRequest{path: object(bucket, "meta")}},
			{name: "HEAD tagged", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "tagged")}, differs: tagCount},
			// S3 RFC 2047 encodes the value, but rclone writes back what it reads without decoding
			// it, so both answer it as it's stored.
			{name: "HEAD non-ASCII metadata", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "unicode-metadata")}},
			{name: "GET range", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"Range": {"bytes=0-4"}}}},
			{name: "GET suffix range", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"Range": {"bytes=-3"}}}},
			{name: "GET open range", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"Range": {"bytes=6-"}}}},
			// S3 ignores a range without its unit and answers the whole object.
			{name: "GET range without its unit like ktor-client", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"Range": {"0-0"}}}},
			{name: "GET unsatisfiable range", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"Range": {"bytes=100-200"}}}, differs: answerDifferences{
				// minio's handlers answer the object's headers with the error, and S3 answers
				// the object's size and the range instead. Clients treat the 416 as an error and
				// don't read the object's headers from it.
				"Cache-Control":                {binaryGateway: "max-age=60"},
				"Content-Disposition":          {binaryGateway: `attachment; filename="a b.txt"`},
				"Content-Encoding":             {binaryGateway: "identity"},
				"Content-Language":             {binaryGateway: "en-NZ"},
				"Etag":                         {binaryGateway: helloETag},
				"Expires":                      {binaryGateway: "Wed, 21 Oct 2026 07:28:00 GMT"},
				"Last-Modified":                {binaryGateway: anyValue},
				"X-Amz-Meta-Foo":               {binaryGateway: "bar"},
				"X-Amz-Meta-Mixed-Case":        {binaryGateway: "Value"},
				"X-Amz-Object-Lock-Legal-Hold": {binaryGateway: "OFF"},
				"/Error/ActualObjectSize":      {apiGateway: "11"},
				"/Error/RangeRequested":        {apiGateway: "bytes=100-200"},
			}},
			{name: "GET If-None-Match", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"If-None-Match": {`"5eb63bbbe01eeed093cb22bb8f5acdc3"`}}}},
			{name: "GET If-Match mismatch", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"If-Match": {`"other"`}}}, differs: answerDifferences{
				// S3 names the condition that failed, in an added element, and unlike minio's
				// handlers, doesn't answer the object's ETag and Last-Modified with the error.
				"/Error/Condition": {apiGateway: "If-Match"},
				"Etag":             {binaryGateway: helloETag},
				"Last-Modified":    {binaryGateway: anyValue},
			}},
			{name: "GET If-Modified-Since in the future", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"If-Modified-Since": {time.Now().Add(time.Hour).UTC().Format(http.TimeFormat)}}}, statuses: map[gatewayKind]int{
				// S3 ignores a date in the future, so a client with a skewed clock gets the object
				// instead of a 304 for a copy it may not have.
				binaryGateway: http.StatusNotModified,
				apiGateway:    http.StatusOK,
			}},
			{name: "GET response overrides", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("response-content-type", "a/b", "response-cache-control", "no-cache")}},
			{name: "HEAD multipart", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "multipart")}},
			{name: "HEAD part", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "multipart"), query: query("partNumber", "1")}, differs: answerDifferences{
				// S3 answers the part's range and the object's part count, in added headers.
				"Content-Range":        {apiGateway: "bytes 0-5242879/5242884"},
				"X-Amz-Mp-Parts-Count": {apiGateway: "2"},
			}},
			{name: "HEAD missing key", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "missing")}},
			{name: "GET missing key", request: sameAnswerRequest{path: object(bucket, "missing")}},
			{name: "HEAD missing bucket", request: sameAnswerRequest{method: http.MethodHead, path: object("missing", "key")}},
			{name: "GET missing bucket", request: sameAnswerRequest{path: object("missing", "key")}},

			{name: "HEAD latest version", request: sameAnswerRequest{method: http.MethodHead, path: object(versioned, "key")}},
			{name: "HEAD version", request: sameAnswerRequest{method: http.MethodHead, path: object(versioned, "key"), query: query("versionId", versionIDs[0])}},
			{name: "HEAD delete marker", request: sameAnswerRequest{method: http.MethodHead, path: object(versioned, "deleted")}},
			{name: "GET delete marker", request: sameAnswerRequest{path: object(versioned, "deleted")}},
			{name: "HEAD retained", request: sameAnswerRequest{method: http.MethodHead, path: object(locked, "retained")}},
			{name: "HEAD legal hold", request: sameAnswerRequest{method: http.MethodHead, path: object(locked, "held")}},

			{name: "HeadBucket", request: sameAnswerRequest{method: http.MethodHead, path: "/" + bucket}, differs: answerDifferences{
				// S3 answers the bucket's region, in an added header.
				"X-Amz-Bucket-Region": {apiGateway: "us-east-1"},
			}},
			{name: "HeadBucket missing", request: sameAnswerRequest{method: http.MethodHead, path: "/missing"}},
			{name: "GetBucketLocation", request: sameAnswerRequest{path: "/" + bucket, query: query("location", "")}},
			{name: "GetBucketVersioning", request: sameAnswerRequest{path: "/" + versioned, query: query("versioning", "")}},
			{name: "ListBuckets", request: sameAnswerRequest{path: "/"}},

			{name: "unsigned", request: sameAnswerRequest{path: object(bucket, "meta"), auth: unsignedRequest}, differs: accessDeniedMessage},
			{name: "wrong secret", request: sameAnswerRequest{path: object(bucket, "meta"), auth: wrongSecret}},
			{name: "unknown access key", request: sameAnswerRequest{path: object(bucket, "meta"), auth: unknownAccessKey}, differs: answerDifferences{
				// The handler sets word the message differently, and neither like S3. Clients go by
				// the error code.
				"/Error/Message": {binaryGateway: "The Access Key Id you provided does not exist in our records.", apiGateway: "The access key ID that you provided does not exist in our records."},
			}},
			{name: "anonymous ListBuckets", request: sameAnswerRequest{path: "/", auth: unsignedRequest}, differs: accessDeniedMessage},
			{name: "anonymous ListObjectsV2", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2"), auth: unsignedRequest}, differs: accessDeniedMessage},

			// More reads as clients send them.
			{name: "GET like rclone", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("x-id", "GetObject")}},
			{name: "GET checksum mode", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("x-id", "GetObject"), header: http.Header{"X-Amz-Checksum-Mode": {"ENABLED"}}}},
			{name: "HEAD checksum mode", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), header: http.Header{"X-Amz-Checksum-Mode": {"ENABLED"}}}},
			{name: "GET If-Range current", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"Range": {"bytes=0-4"}, "If-Range": {helloETag}}}},
			{name: "GET If-Range stale", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"Range": {"bytes=0-4"}, "If-Range": {`"other"`}}}, statuses: map[gatewayKind]int{
				// S3 answers the whole object if it changed since the client's copy, where minio's
				// handlers answer a range of the changed object, which corrupts a resumed download.
				binaryGateway: http.StatusPartialContent,
				apiGateway:    http.StatusOK,
			}},
			{name: "GET If-Match and Range", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"If-Match": {helloETag}, "Range": {"bytes=0-4"}}}},
			{name: "GET If-Match stale and Range", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"If-Match": {`"other"`}, "Range": {"bytes=0-4"}}}, differs: answerDifferences{
				// S3 names the condition that failed, in an added element, and unlike minio's
				// handlers, doesn't answer the object's ETag and Last-Modified with the error.
				"/Error/Condition": {apiGateway: "If-Match"},
				"Etag":             {binaryGateway: helloETag},
				"Last-Modified":    {binaryGateway: anyValue},
			}},
			{name: "GET range with checksum mode like aws-sdk-ruby", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{
				"Range": {"bytes=0-4"}, "If-Match": {helloETag}, "X-Amz-Checksum-Mode": {"ENABLED"},
			}}},
			{name: "GET with other parameters", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("v", "1", "width", "200")}},
			{name: "HEAD version with checksum mode", request: sameAnswerRequest{method: http.MethodHead, path: object(versioned, "key"), query: query("versionId", versionIDs[0]), header: http.Header{"X-Amz-Checksum-Mode": {"ENABLED"}}}},
			{name: "GetObjectRetention without retention", request: sameAnswerRequest{path: object(locked, "held"), query: query("retention", "")}, differs: answerDifferences{
				// minio's handlers word the message differently from S3. Clients go by the error
				// code.
				"/Error/Message": {binaryGateway: "Object is missing retention configuration", apiGateway: "The specified object does not have a ObjectLock configuration"},
			}},
			// The satellite console reads both from buckets without object lock.
			{name: "GetObjectLegalHold without object lock like the satellite console", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("legal-hold", "")}},
			{name: "GetObjectRetention without object lock like the satellite console", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("retention", "")}},
			{name: "GetBucketTagging without tags", request: sameAnswerRequest{path: "/" + bucket, query: query("tagging", "")}},
			{name: "GetBucketOwnershipControls", request: sameAnswerRequest{path: "/" + bucket, query: query("ownershipControls", "")}, differs: answerDifferences{
				// Neither supports it, and they word that differently.
				"/Error/Message":    {binaryGateway: "A header you provided implies functionality that is not implemented", apiGateway: "The specified operation is not supported."},
				"/Error/BucketName": {apiGateway: "plain"},
			}},
			{name: "ListObjectsV2 with optional attributes", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "max-keys", "1000", "prefix", "dir/"), header: http.Header{"X-Amz-Optional-Object-Attributes": {"RestoreStatus"}}}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectVersions like boto3", request: sameAnswerRequest{path: "/" + versioned, query: query("versions", "", "encoding-type", "url", "max-keys", "2", "key-marker", "key", "version-id-marker", versionIDs[2])}, differs: versionElements},
			// Veeam's Microsoft 365 backups page through versions with a delimiter.
			{name: "ListObjectVersions with a delimiter like Veeam", request: sameAnswerRequest{path: "/" + versioned, query: query("versions", "", "delimiter", "/", "max-keys", "1000", "prefix", "")}, differs: versionAndMarkerElements},
			{name: "ListObjectVersions with a delimiter and markers like Veeam", request: sameAnswerRequest{path: "/" + versioned,
				query: query("versions", "", "delimiter", "/", "max-keys", "1000", "prefix", "", "key-marker", "key", "version-id-marker", versionIDs[1])}, differs: versionAndMarkerElements},
			{name: "SigV2 ListObjectVersions like Archiware", request: sameAnswerRequest{path: "/" + versioned, auth: sigV2Headers,
				query: query("versions", "", "delimiter", "/", "encoding-type", "url", "max-keys", "1000", "prefix", "")}, differs: versionAndMarkerElements},
			{name: "GET version", request: sameAnswerRequest{path: object(versioned, "key"), query: query("versionId", versionIDs[0])}},
			{name: "GET with Content-MD5 and Date like Acronis", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("x-id", "GetObject"),
				header: http.Header{"Content-Md5": {emptyMD5}, "Date": {time.Now().UTC().Format(http.TimeFormat)}, "Range": {"bytes=0-4"}}}},
			{name: "GET like aws-sdk-java v2", request: sameAnswerRequest{path: object(bucket, "meta"), auth: unsignedPayload,
				header: http.Header{"X-Amz-Te": {"append-md5"}, "X-Amz-Checksum-Crc32": {"AAAAAA=="}}}},
			// Browsers resume a download only if the object hasn't changed.
			{name: "GET If-Match, If-Unmodified-Since and open range like browsers", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{
				"If-Match": {helloETag}, "If-Unmodified-Since": {time.Now().Add(time.Hour).UTC().Format(http.TimeFormat)}, "Range": {"bytes=3-"},
			}}},
			{name: "HEAD range like minio-go", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), header: http.Header{"Range": {"bytes=0-4"}}}},
			{name: "ListBuckets max-buckets like Veeam", request: sameAnswerRequest{path: "/", query: query("max-buckets", "10000")}},
			{name: "ListMultipartUploads markers like rclone", request: sameAnswerRequest{path: "/" + bucket, query: query("uploads", "", "key-marker", "multipart", "upload-id-marker", "", "max-uploads", "1000", "prefix", "")}},
			{name: "SigV2 ListMultipartUploads like Archiware", request: sameAnswerRequest{path: "/" + bucket, query: query("uploads", "", "encoding-type", "url"), auth: sigV2Headers}, differs: uploadLimit},
			{name: "HEAD with Content-MD5 like minio-java", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), auth: unsignedPayload, header: http.Header{"Content-Md5": {emptyMD5}}}},
			{name: "GetObjectTagging like aws-sdk-cpp", request: sameAnswerRequest{path: object(bucket, "tagged"), query: query("tagging", ""),
				header: http.Header{"Content-Type": {"application/xml"}, "X-Amz-Api-Version": {"2006-03-01"}}}, differs: answerDifferences{
				// The handler sets answer the tags in different orders, and S3 in neither the
				// request's nor sorted. Clients read them by key.
				"/Tagging/TagSet/Tag/Key":   {binaryGateway: anyValue, apiGateway: anyValue},
				"/Tagging/TagSet/Tag/Value": {binaryGateway: anyValue, apiGateway: anyValue},
			}},
			{name: "ListMultipartUploads with delimiter", request: sameAnswerRequest{path: "/" + bucket, query: query("uploads", "", "delimiter", "/", "prefix", "dir/")}, differs: uploadLimit},
			{name: "GET If-None-Match and If-Modified-Since", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"If-None-Match": {helloETag}, "If-Modified-Since": {"Mon, 01 Jan 2024 00:00:00 GMT"}}}},
			{name: "HEAD like aws-sdk-java", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), header: http.Header{"Content-Type": {"application/octet-stream"}}}},
			{name: "GET like aws-sdk-cpp", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"Content-Type": {"application/xml"}, "X-Amz-Api-Version": {"2006-03-01"}, "Range": {"bytes=0-4"}}}},
			{name: "GetObjectACL", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("acl", "")}, differs: aclElements},
			{name: "GetBucketACL", request: sameAnswerRequest{path: "/" + bucket, query: query("acl", "")}, differs: aclElements},
			{name: "ListMultipartUploads", request: sameAnswerRequest{path: "/" + bucket, query: query("uploads", "")}, differs: uploadLimit},
			{name: "GetObjectLockConfiguration", request: sameAnswerRequest{path: "/" + locked, query: query("object-lock", "")}},
			{name: "GetObjectLockConfiguration without lock", request: sameAnswerRequest{path: "/" + bucket, query: query("object-lock", "")}},
			{name: "GetObjectLegalHold without a hold", request: sameAnswerRequest{path: object(locked, "retained"), query: query("legal-hold", "")}},
			{name: "ListMultipartUploads max-uploads like boto3", request: sameAnswerRequest{path: "/" + bucket, query: query("uploads", "", "max-uploads", "1000", "prefix", "dir/")}},
			{name: "GetBucketLocation like minio-go", request: sameAnswerRequest{path: "/" + bucket, query: query("location", ""), auth: unsignedPayload}},
			{name: "HeadBucket like aws-sdk-java", request: sameAnswerRequest{method: http.MethodHead, path: "/" + bucket, auth: unsignedPayload, header: http.Header{"Content-Type": {"application/octet-stream"}}},
				differs: answerDifferences{"X-Amz-Bucket-Region": {apiGateway: "us-east-1"}}},
			// aws-sdk-js on React Native sends If-Modified-Since with listings.
			{name: "ListObjectsV2 If-Modified-Since like aws-sdk-js on React Native", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "prefix", "dir/"),
				header: http.Header{"If-Modified-Since": {time.Now().Add(time.Hour).UTC().Format(http.TimeFormat)}}}, differs: ownerWithoutFetchOwner},
			// CS Browser reads bucket settings that neither handler set supports.
			{name: "GetBucketLogging like CS Browser", request: sameAnswerRequest{path: "/" + bucket, query: query("logging", "")}},
			{name: "GetBucketRequestPayment like CS Browser", request: sameAnswerRequest{path: "/" + bucket, query: query("requestPayment", "")}},
			{name: "GetBucketLifecycle like CS Browser", request: sameAnswerRequest{path: "/" + bucket, query: query("lifecycle", "")}, differs: notSupportedMessage},
			{name: "GetBucketReplication like CS Browser", request: sameAnswerRequest{path: "/" + bucket, query: query("replication", "")}, differs: notSupportedMessage},
			// The API keys don't allow bucket notifications.
			{name: "GetBucketNotification", request: sameAnswerRequest{path: "/" + bucket, query: query("notification", "")}, differs: accessDeniedMessage},
			{name: "ListBuckets like rclone", request: sameAnswerRequest{path: "/", query: query("x-id", "ListBuckets")}},
			{name: "ListBuckets with attribution", request: sameAnswerRequest{path: "/", query: query("attribution", "")}, differs: answerDifferences{
				// The api package answers an empty attribution for buckets without one, which
				// clients that read attributions treat as none.
				"/ListAllMyBucketsResult/Buckets/Bucket/Attribution": {apiGateway: ""},
			}},

			// Presigned URLs, and SigV2 headers as Syncovery, HyperBackup and Archiware send them.
			{name: "presigned GET", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("x-id", "GetObject", "response-content-disposition", `attachment; filename="x.txt"`), auth: presignedV4URL}},
			{name: "presigned GET range", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"Range": {"bytes=0-4"}, "If-Range": {helloETag}}, auth: presignedV4URL}},
			{name: "SigV2 presigned GET", request: sameAnswerRequest{path: object(bucket, "meta"), auth: presignedV2URL}},
			{name: "SigV2 presigned GET with response-content-type", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("response-content-type", "image/jpeg"), auth: presignedV2URL}},
			{name: "SigV2 presigned HEAD", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), auth: presignedV2URL}},
			// Browsers revalidate their cached copy through presigned URLs.
			{name: "presigned GET revalidated like a browser", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("x-id", "GetObject"), auth: presignedV4URL,
				header: http.Header{"If-None-Match": {helloETag}, "If-Modified-Since": {time.Now().UTC().Format(http.TimeFormat)}}}},
			{name: "SigV2 presigned GET revalidated like a browser", request: sameAnswerRequest{path: object(bucket, "meta"), auth: presignedV2URL,
				header: http.Header{"If-None-Match": {helloETag}, "If-Modified-Since": {time.Now().UTC().Format(http.TimeFormat)}}}},
			{name: "presigned GET with checksum mode like aws-sdk-js", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("x-amz-checksum-mode", "ENABLED", "x-id", "GetObject"), auth: presignedV4URL}},
			// Mobile apps list and delete through presigned URLs too, like CloudSync.
			{name: "presigned ListObjectsV2 like CloudSync", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "encoding-type", "url", "prefix", "dir/"), auth: presignedV4URL}, differs: ownerWithoutFetchOwner},
			// Listings, before the cases below write to the buckets.
			{name: "ListObjects delimiter and prefix like aws-sdk-go", request: sameAnswerRequest{path: "/" + bucket, query: query("delimiter", "/", "prefix", "dir/")}},
			{name: "ListObjects marker like rclone", request: sameAnswerRequest{path: "/" + bucket, query: query("delimiter", "/", "marker", "dir/", "max-keys", "1000", "prefix", "")}},
			{name: "ListObjects encoded like rclone", request: sameAnswerRequest{path: "/" + bucket, query: query("delimiter", "/", "encoding-type", "url", "max-keys", "1000", "prefix", "dir/")}},
			{name: "ListObjects marker without delimiter", request: sameAnswerRequest{path: "/" + bucket, query: query("marker", "dir/one", "max-keys", "1000", "prefix", "dir/")}},
			{name: "ListObjects delimiter and marker like aws-sdk-go", request: sameAnswerRequest{path: "/" + bucket, query: query("delimiter", "/", "marker", "a", "prefix", "")}},
			{name: "ListObjects max-keys and prefix like aws-sdk-go", request: sameAnswerRequest{path: "/" + bucket, query: query("max-keys", "1000", "prefix", "dir/")}},
			{name: "ListObjects encoded prefix like boto3", request: sameAnswerRequest{path: "/" + bucket, query: query("encoding-type", "url", "prefix", "dir/")}},
			{name: "SigV2 X-Amz-Date ListObjects like TntDrive", request: sameAnswerRequest{path: "/" + bucket, query: query("delimiter", "/", "max-keys", "1000", "prefix", "dir/"), auth: sigV2AmzDate}},
			{name: "ListObjectsV2 max-keys like aws-sdk-js", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "max-keys", "1000", "prefix", "dir/")}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 max-keys without prefix like aws-sdk-php", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "max-keys", "1000")}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 start-after like aws-sdk-php", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "max-keys", "1000", "prefix", "dir/", "start-after", "dir/one")}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 delimiter and max-keys like aws-sdk-php", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "delimiter", "/", "max-keys", "1000", "prefix", "")}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 unsigned", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "delimiter", "/", "prefix", ""), auth: unsignedPayload}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 like mc", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "delimiter", "/", "encoding-type", "url", "fetch-owner", "true", "max-keys", "1000", "prefix", "")}},
			{name: "presigned ListObjectsV2 like node", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "prefix", "dir/"), auth: presignedV4URL}, differs: ownerWithoutFetchOwner},
			continued("ListObjectsV2 continued like rclone", signedPayload, ownerWithoutFetchOwner, "encoding-type", "url", "max-keys", "1000", "prefix", ""),
			continued("ListObjectsV2 continued with a delimiter like rclone", signedPayload, ownerWithoutFetchOwner, "delimiter", "/", "encoding-type", "url", "max-keys", "1000", "prefix", ""),
			continued("ListObjectsV2 continued like aws-sdk-go-v2", signedPayload, ownerWithoutFetchOwner, "delimiter", "/", "encoding-type", "url", "prefix", ""),
			continued("ListObjectsV2 continued like minio-go", signedPayload, nil, "delimiter", "/", "encoding-type", "url", "fetch-owner", "true", "prefix", ""),
			continued("ListObjectsV2 continued without a delimiter", signedPayload, ownerWithoutFetchOwner, "encoding-type", "url", "prefix", ""),
			continued("ListObjectsV2 continued like aws-sdk-ruby", signedPayload, ownerWithoutFetchOwner, "prefix", ""),
			continued("ListObjectsV2 continued with a delimiter", signedPayload, ownerWithoutFetchOwner, "delimiter", "/", "prefix", ""),
			continued("ListObjectsV2 continued like aws-cli", signedPayload, ownerWithoutFetchOwner, "encoding-type", "url", "max-keys", "1000"),
			continued("ListObjectsV2 continued like aiobotocore", signedPayload, ownerWithoutFetchOwner, "encoding-type", "url"),
			continued("ListObjectsV2 continued unsigned like aws-sdk-java", unsignedPayload, ownerWithoutFetchOwner, "max-keys", "1000", "prefix", ""),
			continued("ListObjectsV2 continued like aws-sdk-dotnet", signedPayload, ownerWithoutFetchOwner, "max-keys", "1000", "prefix", ""),
			continued("ListObjectsV2 continued without a prefix", signedPayload, ownerWithoutFetchOwner),
			continued("presigned ListObjectsV2 continued like okhttp", presignedV4URL, ownerWithoutFetchOwner, "encoding-type", "url", "prefix", ""),
			{name: "ListObjectVersions with a delimiter without max-keys like Veeam", request: sameAnswerRequest{path: "/" + versioned, query: query("versions", "", "delimiter", "/", "prefix", "")}, differs: versionAndMarkerElements},
			{name: "SigV2 ListObjectVersions with markers like Archiware", request: sameAnswerRequest{path: "/" + versioned, auth: sigV2Headers, query: query("versions", "", "delimiter", "/", "encoding-type", "url",
				"key-marker", "key", "max-keys", "1000", "prefix", "", "version-id-marker", versionIDs[1])}, differs: versionAndMarkerElements},

			{name: "ListObjects prefix like aws-sdk-dotnet", request: sameAnswerRequest{path: "/" + bucket, query: query("prefix", "dir/")}},
			{name: "ListObjects encoded unsigned like aws-sdk-java", request: sameAnswerRequest{path: "/" + bucket, query: query("encoding-type", "url"), auth: unsignedPayload}},
			{name: "ListObjects encoded marker like HyperBackup", request: sameAnswerRequest{path: "/" + bucket, query: query("encoding-type", "url", "marker", "dir/one", "prefix", "dir/")}},
			{name: "ListObjects encoded max-keys like aws-sdk-php", request: sameAnswerRequest{path: "/" + bucket, query: query("encoding-type", "url", "max-keys", "1000", "prefix", "dir/")}},
			{name: "ListObjects encoded marker with a delimiter like Mountain Duck", request: sameAnswerRequest{path: "/" + bucket,
				query: query("delimiter", "/", "encoding-type", "url", "marker", "dir/", "max-keys", "1000", "prefix", "")}},
			{name: "ListObjectsV2 unsigned like minio-py", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "delimiter", "/", "encoding-type", "url", "max-keys", "1000", "prefix", ""),
				auth: unsignedPayload}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 delimiter without prefix", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "delimiter", "/")}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 with Content-MD5 like Xen Orchestra", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "delimiter", "/", "prefix", ""),
				header: http.Header{"Content-Md5": {emptyMD5}}}, differs: ownerWithoutFetchOwner},
			continued("SigV2 ListObjectsV2 continued like Syncovery", sigV2Headers, ownerWithoutFetchOwner),
			continued("ListObjectsV2 continued with max-keys like aws-sdk-js", signedPayload, ownerWithoutFetchOwner, "max-keys", "1000"),
			continued("ListObjectsV2 continued unsigned like aws-sdk-cpp", unsignedPayload, ownerWithoutFetchOwner, "prefix", ""),
			continued("ListObjectsV2 continued with a delimiter and max-keys like aws-sdk-js", signedPayload, ownerWithoutFetchOwner, "delimiter", "/", "max-keys", "1000", "prefix", ""),
			{name: "ListObjectVersions like mc", request: sameAnswerRequest{path: "/" + versioned,
				query: query("versions", "", "delimiter", "/", "encoding-type", "url", "key-marker", "key", "prefix", "", "version-id-marker", versionIDs[1])}, differs: versionAndMarkerElements},
			{name: "ListObjectVersions markers without prefix like boto3", request: sameAnswerRequest{path: "/" + versioned,
				query: query("versions", "", "encoding-type", "url", "key-marker", "key", "version-id-marker", versionIDs[1])}, differs: versionAndMarkerElements},
			{name: "GetObjectRetention version unsigned like aws-sdk-cpp", request: sameAnswerRequest{path: object(locked, "held"), query: query("retention", "", "versionId", aws.ToString(held.VersionId)), auth: unsignedPayload},
				differs: answerDifferences{"/Error/Message": {binaryGateway: "Object is missing retention configuration", apiGateway: "The specified object does not have a ObjectLock configuration"}}},
			{name: "GetObjectLegalHold version like the satellite console", request: sameAnswerRequest{path: object(locked, "held"), query: query("legal-hold", "", "versionId", aws.ToString(held.VersionId))}},

			{name: "ListObjectsV2 unsigned like aws-sdk-js v2", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "prefix", "dir/"), auth: unsignedPayload}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 encoded unsigned like boto3", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "encoding-type", "url", "max-keys", "1000"), auth: unsignedPayload},
				differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 encoded without prefix like boto3", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "encoding-type", "url")}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 start-after like minio-go", request: sameAnswerRequest{path: "/" + bucket,
				query: query("list-type", "2", "delimiter", "/", "encoding-type", "url", "fetch-owner", "true", "prefix", "", "start-after", "dir/")}},
			{name: "ListObjectsV2 start-after without max-keys like aws-sdk-js", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "prefix", "dir/", "start-after", "dir/one")},
				differs: ownerWithoutFetchOwner},
			{name: "ListObjectsV2 delimiter and max-keys without prefix like Veeam", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "delimiter", "/", "max-keys", "1000")},
				differs: ownerWithoutFetchOwner},
			{name: "ListObjects unsigned like aws-sdk-cpp", request: sameAnswerRequest{path: "/" + bucket, query: query("delimiter", "/", "max-keys", "1000", "prefix", "dir/"), auth: unsignedPayload}},
			{name: "SigV2 ListObjects max-keys like UpdraftPlus", request: sameAnswerRequest{path: "/" + bucket, query: query("max-keys", "1000"), auth: sigV2Headers}},
			{name: "ListObjects max-keys like UpdraftPlus", request: sameAnswerRequest{path: "/" + bucket, query: query("max-keys", "1000")}},
			{name: "ListBuckets unsigned like minio-js", request: sameAnswerRequest{path: "/", auth: unsignedPayload}},
			{name: "ListObjectVersions encoded with a delimiter like RustFS", request: sameAnswerRequest{path: "/" + versioned,
				query: query("versions", "", "delimiter", "/", "encoding-type", "url", "max-keys", "1000", "prefix", "")}, differs: versionAndMarkerElements},
			{name: "ListObjectVersions with a delimiter and markers without max-keys like Veeam", request: sameAnswerRequest{path: "/" + versioned,
				query: query("versions", "", "delimiter", "/", "key-marker", "key", "prefix", "", "version-id-marker", versionIDs[1])}, differs: versionAndMarkerElements},
			{name: "ListObjectVersions markers like rclone", request: sameAnswerRequest{path: "/" + versioned,
				query: query("versions", "", "key-marker", "key", "max-keys", "1000", "prefix", "", "version-id-marker", versionIDs[1])}, differs: versionAndMarkerElements},
			{name: "ListObjectVersions with governance bypass like rclone", request: sameAnswerRequest{path: "/" + versioned, header: http.Header{"X-Amz-Bypass-Governance-Retention": {"true"}},
				query: query("versions", "", "encoding-type", "url", "key-marker", "key", "max-keys", "1000", "prefix", "", "version-id-marker", versionIDs[1])}, differs: versionAndMarkerElements},
			{name: "ListObjectVersions encoded markers with a prefix like boto3", request: sameAnswerRequest{path: "/" + versioned,
				query: query("versions", "", "encoding-type", "url", "key-marker", "key", "prefix", "", "version-id-marker", versionIDs[1])}, differs: versionAndMarkerElements},
			{name: "ListObjectVersions max-keys and prefix like Veeam", request: sameAnswerRequest{path: "/" + versioned, query: query("versions", "", "max-keys", "1000", "prefix", "")}, differs: versionAndMarkerElements},
			{name: "presigned ListMultipartUploads", request: sameAnswerRequest{path: "/" + bucket, query: query("uploads", "", "encoding-type", "url", "max-uploads", "1000", "prefix", "dir/"), auth: presignedV4URL}},

			{name: "SigV2 ListObjectsV2 max-keys like Jersey", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "delimiter", "/", "max-keys", "1000", "prefix", ""), auth: sigV2Headers},
				differs: ownerWithoutFetchOwner},

			{name: "presigned DeleteObject like okhttp", request: putHello(object(bucket, "presigned-delete-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "presigned-delete-{kind}"), auth: presignedV4URL}},
				head(object(bucket, "presigned-delete-{kind}")),
			}},
			// Shared download links that expired or lost their signature, as browsers resume them.
			{name: "presigned GET expired", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("response-content-disposition", `attachment; filename="x.txt"`),
				header: http.Header{"Range": {"bytes=0-4"}}, auth: expiredPresignedV4URL}},
			{name: "presigned GET without a signature", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("response-content-disposition", `attachment; filename="x.txt"`),
				header: http.Header{"Range": {"bytes=0-4"}}, auth: presignedV4URLWithoutSignature}, statuses: map[gatewayKind]int{
				// minio's handlers answer AuthorizationQueryParametersError like S3, where the api
				// package answers SignatureDoesNotMatch. Both refuse the request.
				binaryGateway: http.StatusBadRequest,
				apiGateway:    http.StatusForbidden,
			}},
			{name: "SigV2 HEAD", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), auth: sigV2Headers}},
			{name: "SigV2 GET", request: sameAnswerRequest{path: object(bucket, "meta"), auth: sigV2Headers}},
			{name: "SigV2 ListObjects", request: sameAnswerRequest{path: "/" + bucket, query: query("delimiter", "/", "prefix", "dir/"), auth: sigV2Headers}},
			{name: "SigV2 ListObjectsV2", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2"), auth: sigV2Headers}, differs: ownerWithoutFetchOwner},
			{name: "SigV2 ListBuckets", request: sameAnswerRequest{path: "/", auth: sigV2Headers}},
			{name: "SigV2 HEAD like Iperius", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), auth: sigV2Headers, header: http.Header{"X-Amz-S3-Version": {"2006-03-01"}}}},
			{name: "SigV2 GetObjectACL like Transmit", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("acl", ""), auth: sigV2Headers}, differs: aclElements},
			{name: "SigV2 GetObjectLockConfiguration like BackupExec", request: sameAnswerRequest{path: "/" + locked, query: query("object-lock", ""), auth: sigV2Headers, header: http.Header{"Accept": {"*/*"}}},
				statuses: map[gatewayKind]int{
					// minio's handlers leave object-lock out of the SigV2 signature, which S3 signs, so
					// every such request from BackupExec fails on them.
					binaryGateway: http.StatusForbidden,
					apiGateway:    http.StatusOK,
				}},
			{name: "SigV2 ListObjects like Mountain Duck", request: sameAnswerRequest{path: "/" + bucket, query: query("delimiter", "/", "encoding-type", "url", "max-keys", "1000", "prefix", ""), auth: sigV2Headers}},
			{name: "SigV2 ListMultipartUploads like Mountain Duck", request: sameAnswerRequest{path: "/" + bucket, query: query("uploads", "", "delimiter", "/", "prefix", ""), auth: sigV2Headers}, differs: uploadLimit},
			{name: "SigV2 HeadBucket", request: sameAnswerRequest{method: http.MethodHead, path: "/" + bucket, auth: sigV2Headers}, differs: answerDifferences{"X-Amz-Bucket-Region": {apiGateway: "us-east-1"}}},
			{name: "SigV2 X-Amz-Date ListObjects like CloudBerry", request: sameAnswerRequest{path: "/" + bucket, query: query("marker", "dir/one", "max-keys", "1000", "prefix", "dir/"), auth: sigV2AmzDate}},
			{name: "SigV2 X-Amz-Date HEAD like TntDrive", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), auth: sigV2AmzDate}},
			{name: "SigV2 X-Amz-Date HEAD missing key", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "missing"), auth: sigV2AmzDate}},
			{name: "SigV2 X-Amz-Date ListObjects like CacheMount", request: sameAnswerRequest{path: "/" + bucket, query: query("max-keys", "1000"), auth: sigV2AmzDate}},
			{name: "SigV2 GetBucketLocation like CometBackup", request: sameAnswerRequest{path: "/" + bucket, query: query("location", ""), auth: sigV2Headers}},
			{name: "SigV2 GetBucketVersioning like Archiware", request: sameAnswerRequest{path: "/" + versioned, query: query("versioning", ""), auth: sigV2Headers}},
			{name: "SigV2 ListParts like Cyberduck", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "v2-parts-{kind}"), query: query("uploads", ""), auth: sigV2Headers,
				captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{path: object(bucket, "v2-parts-{kind}"), query: query("uploadId", "{uploadId}", "max-parts", "1000", "part-number-marker", "0"), auth: sigV2Headers}, differs: partNames},
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "v2-parts-{kind}"), query: query("uploadId", "{uploadId}"), auth: sigV2Headers}},
			}},
			// Virtual-hosted-style requests, as most clients send them by default, and path-style ones
			// to the domain.
			{name: "virtual-hosted HEAD", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), host: bucketHost}},
			{name: "virtual-hosted GET", request: sameAnswerRequest{path: object(bucket, "a b"), host: bucketHost}},
			{name: "virtual-hosted GET range", request: sameAnswerRequest{path: object(bucket, "meta"), host: bucketHost, header: http.Header{"Range": {"bytes=0-4"}}}},
			{name: "virtual-hosted GET key with slashes", request: sameAnswerRequest{path: object(bucket, "dir/sub/two"), host: bucketHost}},
			{name: "virtual-hosted HEAD missing key", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "missing"), host: bucketHost}},
			{name: "virtual-hosted GET missing bucket", request: sameAnswerRequest{path: object("missing", "key"), host: bucketHost}, differs: answerDifferences{
				// minio's handlers leave the bucket out of the resource of a virtual-hosted-style
				// request. S3 answers no resource.
				"/Error/Resource": {binaryGateway: "/key", apiGateway: "/missing/key"},
			}},
			{name: "virtual-hosted ListObjectsV2 like aws-sdk-go-v2", request: sameAnswerRequest{path: "/" + bucket, host: bucketHost, query: query("list-type", "2", "delimiter", "/", "prefix", "")},
				differs: ownerWithoutFetchOwner},
			{name: "virtual-hosted ListObjects like rclone", request: sameAnswerRequest{path: "/" + bucket, host: bucketHost, query: query("delimiter", "/", "max-keys", "1000", "prefix", "dir/")}},
			{name: "virtual-hosted ListObjectVersions", request: sameAnswerRequest{path: "/" + versioned, host: bucketHost, query: query("versions", "", "prefix", "")}, differs: versionAndMarkerElements},
			{name: "virtual-hosted HeadBucket", request: sameAnswerRequest{method: http.MethodHead, path: "/" + bucket, host: bucketHost},
				differs: answerDifferences{"X-Amz-Bucket-Region": {apiGateway: "us-east-1"}}},
			{name: "virtual-hosted GetBucketLocation", request: sameAnswerRequest{path: "/" + bucket, host: bucketHost, query: query("location", "")}},
			{name: "virtual-hosted GetObjectRetention", request: sameAnswerRequest{path: object(locked, "retained"), host: bucketHost, query: query("retention", "")}, differs: answerDifferences{
				// minio's handlers leave out the milliseconds, which S3 answers.
				"/Retention/RetainUntilDate": {binaryGateway: anyValue, apiGateway: anyValue},
			}},
			{name: "virtual-hosted presigned GET", request: sameAnswerRequest{path: object(bucket, "meta"), host: bucketHost, auth: presignedV4URL}},
			{name: "virtual-hosted SigV2 GET", request: sameAnswerRequest{path: object(bucket, "meta"), host: bucketHost, auth: sigV2Headers}},
			{name: "virtual-hosted SigV2 ListObjects", request: sameAnswerRequest{path: "/" + bucket, host: bucketHost, query: query("delimiter", "/", "prefix", "dir/"), auth: sigV2Headers}},
			{name: "virtual-hosted SigV2 presigned GET", request: sameAnswerRequest{path: object(bucket, "meta"), host: bucketHost, auth: presignedV2URL}},
			{name: "ListBuckets on the domain", request: sameAnswerRequest{path: "/", host: domainHost}},
			{name: "path-style HEAD on the domain", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), host: domainHost}},
			{name: "path-style ListObjectsV2 on the domain", request: sameAnswerRequest{path: "/" + bucket, host: domainHost, query: query("list-type", "2", "prefix", "dir/")}, differs: ownerWithoutFetchOwner},
			{name: "virtual-hosted PutObject", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "virtual-{kind}"), host: bucketHost, body: hello, contentMD5: true},
				then: []sameAnswerStep{
					{request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "virtual-{kind}"), host: bucketHost}, varies: written},
					{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "virtual-{kind}"), host: bucketHost}},
				}},
			{name: "virtual-hosted CopyObject", request: putHello(object(bucket, "virtual-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "virtual-copy-{kind}"), host: bucketHost, header: http.Header{
					"X-Amz-Copy-Source": {"/" + bucket + "/virtual-source-{kind}"},
				}}, varies: written},
			}},
			{name: "virtual-hosted DeleteObjects", request: putHello(object(bucket, "virtual-many-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPost, path: "/" + bucket, host: bucketHost, query: query("delete", ""), contentMD5: true,
					body: `<Delete><Object><Key>virtual-many-{kind}</Key></Object></Delete>`}, differs: answerDifferences{
					"/DeleteResult/Deleted/VersionId": {binaryGateway: anyValue},
				}},
			}},
			{name: "virtual-hosted multipart", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "virtual-multipart-{kind}"), host: bucketHost, query: query("uploads", ""),
				captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "virtual-multipart-{kind}"), host: bucketHost, query: query("partNumber", "1", "uploadId", "{uploadId}"), body: hello}},
				{request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "virtual-multipart-{kind}"), host: bucketHost, query: query("uploadId", "{uploadId}"),
					body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + helloETag + `</ETag></Part></CompleteMultipartUpload>`}, differs: completeCacheControl},
				{request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "virtual-multipart-{kind}"), host: bucketHost}, varies: written},
			}},
			{name: "virtual-hosted presigned PutObject", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "virtual-presigned-{kind}"), host: bucketHost, body: hello, auth: presignedV4URL},
				then: []sameAnswerStep{{request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "virtual-presigned-{kind}"), host: bucketHost}, varies: written}}},

			{name: "GET without X-Amz-Content-Sha256 like curl 7.88.1", request: sameAnswerRequest{path: object(bucket, "meta"), auth: signedWithoutPayloadHeader}, statuses: map[gatewayKind]int{
				// minio's handlers sign a request without X-Amz-Content-Sha256 as if its body were
				// empty, and don't check the body. S3 and the api package refuse it, and current
				// curl sends the header.
				binaryGateway: http.StatusOK,
				apiGateway:    http.StatusBadRequest,
			}},

			// Writes, each handler set to its own objects.
			{name: "PutObject", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "put-{kind}"), body: hello, contentMD5: true, header: http.Header{"Content-Type": {"text/plain"}}},
				then: []sameAnswerStep{head(object(bucket, "put-{kind}"))}},
			{name: "PutObject unsigned payload", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "unsigned-{kind}"), body: hello, contentMD5: true, auth: unsignedPayload}},
			{name: "PutObject like rclone", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "rclone-{kind}"), query: query("x-id", "PutObject"), body: hello, contentMD5: true, header: http.Header{
				"Content-Type": {"text/plain; charset=utf-8"}, "X-Amz-Meta-Mtime": {"1700000000.123456789"},
			}}, then: []sameAnswerStep{head(object(bucket, "rclone-{kind}"))}},
			{name: "PutObject with Expect", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "expect-{kind}"), body: hello, contentMD5: true, header: http.Header{"Expect": {"100-continue"}}}},
			{name: "PutObject storage class", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "class-{kind}"), body: hello, header: http.Header{"X-Amz-Storage-Class": {"STANDARD"}}},
				then: []sameAnswerStep{headWith(object(bucket, "class-{kind}"), storageClass)}},
			{name: "PutObject private ACL", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "private-{kind}"), body: hello, contentMD5: true, header: http.Header{"X-Amz-Acl": {"private"}}}},
			{name: "PutObject public-read ACL", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "public-{kind}"), body: hello, header: http.Header{"X-Amz-Acl": {"public-read"}}}},
			{name: "PutObject public-read-write ACL", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "public-rw-{kind}"), body: hello, header: http.Header{"X-Amz-Acl": {"public-read-write"}}}},
			{name: "PutObject SSE-S3", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "sse-{kind}"), body: hello, contentMD5: true, header: http.Header{"X-Amz-Server-Side-Encryption": {"AES256"}}}},
			{name: "PutObject gzip like CloudBerry", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "gzip-{kind}"), body: hello, contentMD5: true, auth: unsignedPayload, header: http.Header{
				"Content-Encoding": {"gzip"}, "Content-Type": {"text/html"}, "Expect": {"100-continue"}, "X-Amz-Meta-Cb-Modifiedtime": {"Mon, 30 Nov 2026 17:41:16 GMT"}, "X-Amz-Storage-Class": {"STANDARD"},
			}}, then: []sameAnswerStep{headWith(object(bucket, "gzip-{kind}"), storageClass)}},
			{name: "PutObject empty like S3 Browser", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "folder-{kind}/")},
				then: []sameAnswerStep{head(object(bucket, "folder-{kind}/"))}},
			{name: "SigV2 PutObject with metadata like SecureBlackbox", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "v2-meta-{kind}"), body: hello, auth: sigV2Headers,
				header: http.Header{"X-Amz-Meta-Mtime": {"1700000000"}, "X-Amz-Meta-Owner": {"backup"}}}, then: []sameAnswerStep{head(object(bucket, "v2-meta-{kind}"))}},
			{name: "PutObject CRC32C", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "crc32c-{kind}"), body: hello, header: http.Header{"X-Amz-Checksum-Crc32c": {helloCRC32C}}},
				differs: answerDifferences{
					// minio's handlers don't answer the checksum they were sent, which S3 does in
					// added headers.
					"X-Amz-Checksum-Crc32c": {apiGateway: helloCRC32C},
					"X-Amz-Checksum-Type":   {apiGateway: "FULL_OBJECT"},
				},
				then: []sameAnswerStep{{request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "crc32c-{kind}"), header: http.Header{"X-Amz-Checksum-Mode": {"ENABLED"}}}, varies: written}}},
			{name: "PutObject CRC32", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "crc32-{kind}"), query: query("x-id", "PutObject"), body: hello, checksumCRC32: true, header: http.Header{
				"Content-Type": {"text/plain"}, "X-Amz-Sdk-Checksum-Algorithm": {"CRC32"},
			}}, differs: answerDifferences{
				// minio's handlers don't answer the checksum they were sent, which S3 does in
				// added headers.
				"X-Amz-Checksum-Crc32": {apiGateway: "DUoRhQ=="},
				"X-Amz-Checksum-Type":  {apiGateway: "FULL_OBJECT"},
			}, then: []sameAnswerStep{{request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "crc32-{kind}"), header: http.Header{"X-Amz-Checksum-Mode": {"ENABLED"}}}, varies: written}}},
			{name: "PutObject SHA256 like Veeam", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "sha256-{kind}"), body: hello, header: http.Header{
				"Content-Type":                 {"application/octet-stream"},
				"X-Amz-Checksum-Sha256":        {base64.StdEncoding.EncodeToString(helloSHA256[:])},
				"X-Amz-Sdk-Checksum-Algorithm": {"SHA256"},
				"X-Amz-Storage-Class":          {"STANDARD"},
			}}, differs: answerDifferences{
				// minio's handlers don't answer the checksum they were sent, which S3 does in
				// added headers.
				"X-Amz-Checksum-Sha256": {apiGateway: base64.StdEncoding.EncodeToString(helloSHA256[:])},
				"X-Amz-Checksum-Type":   {apiGateway: "FULL_OBJECT"},
			}},
			{name: "PutObject wrong CRC32", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "bad-crc32-{kind}"), body: hello, header: http.Header{"X-Amz-Checksum-Crc32": {"AAAAAA=="}}}, statuses: map[gatewayKind]int{
				// minio's handlers don't check the checksum. The api package refuses a body that
				// doesn't match it, as S3 does, instead of storing corrupt data.
				binaryGateway: http.StatusOK,
				apiGateway:    http.StatusBadRequest,
			}},
			{name: "PutObject wrong Content-MD5", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "bad-md5-{kind}"), body: hello, header: http.Header{"Content-Md5": {"1B2M2Y8AsgTpgAmY7PhCfg=="}}}, differs: answerDifferences{
				// minio's handlers word the message differently from S3. Clients go by the error
				// code.
				"/Error/Message": {binaryGateway: "The Content-MD5 or checksum value that you specified did not match what the server received.", apiGateway: "The Content-MD5 you specified did not match what we received."},
			}},
			{name: "PutObject If-None-Match", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "once-{kind}"), body: hello, contentMD5: true, header: http.Header{"If-None-Match": {"*"}}},
				then: []sameAnswerStep{{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "once-{kind}"), body: hello, contentMD5: true, header: http.Header{"If-None-Match": {"*"}}}, differs: failedCondition("If-None-Match")}}},
			{name: "SigV2 PutObject", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "v2-{kind}"), body: hello, auth: sigV2Headers, header: http.Header{"X-Amz-Storage-Class": {"STANDARD"}}},
				then: []sameAnswerStep{headWith(object(bucket, "v2-{kind}"), storageClass)}},
			{name: "SigV2 X-Amz-Date PutObject like CloudBerry", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "v2-amz-date-{kind}"), body: hello, auth: sigV2AmzDate, header: http.Header{"Content-Type": {"application/octet-stream"}}},
				then: []sameAnswerStep{head(object(bucket, "v2-amz-date-{kind}"))}},
			{name: "SigV2 PutObject with Content-MD5", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "v2-md5-{kind}"), body: hello, contentMD5: true, auth: sigV2Headers, header: http.Header{
				"Content-Type": {"text/plain"}, "Expect": {"100-continue"},
			}}},
			{name: "SigV2 DeleteObjects like Acronis", request: putHello(object(bucket, "v2-delete-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPost, path: "/" + bucket, query: query("delete", ""), contentMD5: true, auth: sigV2Headers, header: http.Header{"Content-Type": {"application/xml"}},
					body: `<Delete><Object><Key>v2-delete-{kind}</Key></Object></Delete>`}, differs: answerDifferences{
					// minio's handlers answer version IDs in a bucket without versioning, which S3
					// leaves out and clients can't use there.
					"/DeleteResult/Deleted/VersionId": {binaryGateway: anyValue},
				}},
			}},
			{name: "presigned PutObject", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "presigned-{kind}"), body: hello, auth: presignedV4URL, header: http.Header{"Content-Type": {"text/plain"}}},
				then: []sameAnswerStep{head(object(bucket, "presigned-{kind}"))}},
			// Presigned PUTs as mobile apps send them, with only the host signed.
			{name: "presigned PutObject with an unsigned Content-Type", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "presigned-host-{kind}"), body: hello, auth: presignedV4URL, unsigned: http.Header{"Content-Type": {"image/jpeg"}}},
				then: []sameAnswerStep{head(object(bucket, "presigned-host-{kind}"))}},
			// minio's handlers apply x-amz-* headers that a presigned URL doesn't sign, which S3 and
			// the api package refuse, because they let the URL's holder set what its issuer didn't
			// sign, such as object lock. Two apps in production send an unsigned x-amz-acl or
			// x-amz-meta-*, and fail the same way on S3.
			{name: "presigned PutObject with an unsigned ACL", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "presigned-acl-{kind}"), body: hello, auth: presignedV4URL,
				unsigned: http.Header{"Content-Type": {"image/jpeg"}, "X-Amz-Acl": {"public-read"}}}, statuses: map[gatewayKind]int{
				binaryGateway: http.StatusOK,
				apiGateway:    http.StatusForbidden,
			}},
			{name: "presigned PutObject with unsigned metadata", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "presigned-meta-{kind}"), body: hello, auth: presignedV4URL,
				unsigned: http.Header{"Content-Type": {"image/jpeg"}, "X-Amz-Meta-Device": {"phone"}, "X-Amz-Meta-Taken": {"2026-11-30"}}}, statuses: map[gatewayKind]int{
				binaryGateway: http.StatusOK,
				apiGateway:    http.StatusForbidden,
			}},
			{name: "presigned PutObject with a signed ACL and metadata like rclone", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "presigned-signed-acl-{kind}"), body: hello, contentMD5: true,
				auth: presignedV4URL, header: http.Header{"Content-Type": {"text/plain"}, "X-Amz-Acl": {"private"}, "X-Amz-Meta-Mtime": {"1700000000.123456789"}}},
				then: []sameAnswerStep{head(object(bucket, "presigned-signed-acl-{kind}"))}},
			{name: "presigned PutObject with a checksum in the query like aws-sdk-js", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "presigned-crc32-{kind}"), body: hello,
				query: query("x-amz-checksum-crc32", "DUoRhQ==", "x-amz-sdk-checksum-algorithm", "CRC32", "x-id", "PutObject"), auth: presignedV4URL, unsigned: http.Header{"Content-Type": {"text/plain"}}},
				then: []sameAnswerStep{{request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "presigned-crc32-{kind}"), header: http.Header{"X-Amz-Checksum-Mode": {"ENABLED"}}}, varies: written}}},
			{name: "presigned PutObject If-None-Match like a browser", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "presigned-once-{kind}"), body: hello, auth: presignedV4URL,
				header: http.Header{"If-None-Match": {"*"}}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "presigned-once-{kind}"), body: hello, auth: presignedV4URL, header: http.Header{"If-None-Match": {"*"}}},
					differs: failedCondition("If-None-Match")},
			}},
			// S3 refuses the unsigned header even when the URL signs the same ACL in its query.
			{name: "presigned PutObject with the ACL in the query and an unsigned header like okhttp", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "presigned-query-acl-{kind}"),
				query: query("x-amz-acl", "public-read", "x-id", "PutObject"), body: hello, auth: presignedV4URL,
				unsigned: http.Header{"Content-Type": {"image/jpeg"}, "X-Amz-Acl": {"public-read"}}}, statuses: map[gatewayKind]int{
				binaryGateway: http.StatusOK,
				apiGateway:    http.StatusForbidden,
			}},
			// Browsers upload with SigV2 URLs that carry the Content-Type and ACL in the query, and send
			// both as headers too.
			{name: "SigV2 presigned PutObject with Content-Type and ACL in the query", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "v2-presigned-acl-{kind}"),
				query: query("Content-Type", "image/webp", "x-amz-acl", "public-read"), body: hello, auth: presignedV2URL,
				header: http.Header{"Content-Type": {"image/webp"}, "X-Amz-Acl": {"public-read"}}},
				then: []sameAnswerStep{headWith(object(bucket, "v2-presigned-acl-{kind}"), answerDifferences{
					// minio's handlers store the URL's expiry time as the object's Expires header,
					// which S3 doesn't.
					"Expires": {binaryGateway: anyValue},
				})}},

			// aws-chunked bodies.
			{name: "PutObject signed chunks", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "chunks-{kind}"), body: hello, auth: signedChunks, header: http.Header{"Content-Type": {"text/plain"}}},
				then: []sameAnswerStep{head(object(bucket, "chunks-{kind}"))}},
			{name: "PutObject unsigned chunks with trailer", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "trailer-{kind}"), query: query("x-id", "PutObject"), body: hello, auth: unsignedChunksTrailer, header: http.Header{
				"Content-Type": {"text/plain"}, "X-Amz-Sdk-Checksum-Algorithm": {"CRC32"},
			}}, statuses: map[gatewayKind]int{
				// minio's handlers don't support trailers, which S3 does and current SDKs send by
				// default.
				binaryGateway: http.StatusBadRequest,
				apiGateway:    http.StatusOK,
			}},
			{name: "PutObject gzip with unsigned chunks of unknown length like boto3", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "gzip-trailer-{kind}"), body: hello,
				auth: unsignedChunksTrailer, unknownLength: true, header: http.Header{"Content-Encoding": {"gzip"}, "X-Amz-Sdk-Checksum-Algorithm": {"CRC32"}}},
				statuses: map[gatewayKind]int{
					// minio's handlers require Content-Length, where S3 takes the decoded length.
					binaryGateway: http.StatusLengthRequired,
					apiGateway:    http.StatusOK,
				},
				// Both read the object that the api package wrote, with only its own encoding.
				then: []sameAnswerStep{{request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "gzip-trailer-"+kindTokens[apiGateway])}}}},

			{name: "PutObject signed chunks with checksums", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "chunks-sha256-{kind}"), body: hello, contentMD5: true, auth: signedChunks, header: http.Header{
				"Content-Type": {"text/plain"}, "Expect": {"100-continue"}, "X-Amz-Checksum-Sha256": {base64.StdEncoding.EncodeToString(helloSHA256[:])}, "X-Amz-Sdk-Checksum-Algorithm": {"SHA256"},
			}}, differs: answerDifferences{
				// minio's handlers don't answer the checksum they were sent, which S3 does in
				// added headers.
				"X-Amz-Checksum-Sha256": {apiGateway: base64.StdEncoding.EncodeToString(helloSHA256[:])},
				"X-Amz-Checksum-Type":   {apiGateway: "FULL_OBJECT"},
			}},
			{name: "PutObject with object lock like Arq", request: sameAnswerRequest{method: http.MethodPut, path: object(locked, "arq-{kind}"), body: hello, contentMD5: true, header: http.Header{
				"X-Amz-Object-Lock-Mode": {"GOVERNANCE"}, "X-Amz-Object-Lock-Retain-Until-Date": {retainUntil}, "X-Amz-Storage-Class": {"STANDARD"},
			}, captures: map[string]string{"{versionId}": "X-Amz-Version-Id"}}, then: []sameAnswerStep{headWith(object(locked, "arq-{kind}"), storageClass)}},
			{name: "PutObjectRetention without version like rclone", request: sameAnswerRequest{method: http.MethodPut, path: object(locked, "rclone-retention-{kind}"), body: hello, contentMD5: true,
				captures: map[string]string{"{versionId}": "X-Amz-Version-Id"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(locked, "rclone-retention-{kind}"), query: query("retention", ""), body: retention, contentMD5: true, checksumCRC32: true,
					header: http.Header{"Content-Type": {"application/xml"}}}},
				{request: sameAnswerRequest{path: object(locked, "rclone-retention-{kind}"), query: query("retention", "")}, differs: answerDifferences{
					// minio's handlers leave out the milliseconds, which S3 answers. Both are RFC
					// 3339, which clients parse either way.
					"/Retention/RetainUntilDate": {binaryGateway: retainUntil, apiGateway: retainUntilMillis},
				}},
			}},
			{name: "PutObjectAcl", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "meta"), query: query("acl", ""), contentMD5: true, header: http.Header{"X-Amz-Acl": {"private"}}}, statuses: map[gatewayKind]int{
				// minio's handlers don't implement PutObjectAcl, which the api package accepts for
				// the private ACL that objects have, so that clients setting it don't fail.
				binaryGateway: http.StatusNotImplemented,
				apiGateway:    http.StatusOK,
			}},
			{name: "PutObjectAcl public-read", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "meta"), query: query("acl", ""), header: http.Header{"X-Amz-Acl": {"public-read"}}}, statuses: map[gatewayKind]int{
				// The api package refuses ACLs that would change the object's access, which it
				// can't grant. Both refuse it.
				binaryGateway: http.StatusNotImplemented,
				apiGateway:    http.StatusBadRequest,
			}},
			{name: "PutObjectAcl with an XML body like aws-sdk-cpp", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "meta"), query: query("acl", ""), contentMD5: true,
				header: http.Header{"Content-Type": {"application/xml"}, "Expect": {"100-continue"}, "X-Amz-Api-Version": {"2006-03-01"}},
				body: `<AccessControlPolicy><Owner><ID>` + ownerID + `</ID></Owner><AccessControlList><Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser"><ID>` +
					ownerID + `</ID></Grantee><Permission>FULL_CONTROL</Permission></Grant></AccessControlList></AccessControlPolicy>`}, statuses: map[gatewayKind]int{
				// The gateway binary refuses every PutObjectAcl, but edge routes it to minio's
				// handler, which accepts a policy granting the owner FULL_CONTROL like the api
				// package does.
				binaryGateway: http.StatusNotImplemented,
				apiGateway:    http.StatusOK,
			}},
			// Both handler sets accept If-Match on writes and deletes, and ETags in DeleteObjects,
			// without checking them, where S3 answers a stale ETag with PreconditionFailed and a
			// missing object with NoSuchKey. Clients send it thousands of times an hour, and the
			// object layer can't check it atomically yet.
			{name: "PutObject If-Match", request: putHello(object(bucket, "conditional-put-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "conditional-put-{kind}"), body: hello, contentMD5: true, header: http.Header{"If-Match": {helloETag}}}},
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "conditional-put-{kind}"), body: hello, contentMD5: true, header: http.Header{"If-Match": {`"other"`}}}},
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "conditional-put-missing-{kind}"), body: hello, contentMD5: true, header: http.Header{"If-Match": {helloETag}}}},
			}},
			{name: "DeleteObject If-Match", request: putHello(object(bucket, "conditional-delete-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "conditional-delete-{kind}"), header: http.Header{"If-Match": {`"other"`}}}},
				head(object(bucket, "conditional-delete-{kind}")),
				putHello(object(bucket, "conditional-delete-{kind}")),
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "conditional-delete-{kind}"), header: http.Header{"If-Match": {helloETag}, "X-Amz-Bypass-Governance-Retention": {"true"}}}},
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "conditional-delete-{kind}"), header: http.Header{"If-Match": {helloETag}}}},
			}},
			{name: "DeleteObjects ETag", request: putHello(object(bucket, "conditional-batch-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPost, path: "/" + bucket, query: query("delete", ""), contentMD5: true,
					body: `<Delete><Object><Key>conditional-batch-{kind}</Key><ETag>"other"</ETag></Object></Delete>`}, differs: answerDifferences{
					// minio's handlers answer version IDs in a bucket without versioning, which S3
					// leaves out and clients can't use there.
					"/DeleteResult/Deleted/VersionId": {binaryGateway: anyValue},
				}},
				head(object(bucket, "conditional-batch-{kind}")),
			}},
			{name: "DeleteObjects with Content-MD5 and CRC32", request: putHello(object(bucket, "md5-crc32-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPost, path: "/" + bucket, query: query("delete", ""), contentMD5: true, checksumCRC32: true, header: http.Header{"X-Amz-Sdk-Checksum-Algorithm": {"CRC32"}},
					body: `<Delete><Object><Key>md5-crc32-{kind}</Key></Object></Delete>`}, differs: answerDifferences{
					// minio's handlers answer version IDs in a bucket without versioning, which S3
					// leaves out and clients can't use there.
					"/DeleteResult/Deleted/VersionId": {binaryGateway: anyValue},
				}},
			}},
			// UploadPartCopy is disabled in production, which rclone and TntDrive still try.
			{name: "UploadPartCopy like rclone", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "part-copy-{kind}"), query: query("uploads", ""),
				captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "part-copy-{kind}"), query: query("partNumber", "1", "uploadId", "{uploadId}", "x-id", "UploadPartCopy"),
					header: http.Header{"X-Amz-Copy-Source": {bucket + "/meta"}, "X-Amz-Copy-Source-Range": {"bytes=0-4"}}}},
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "part-copy-{kind}"), query: query("uploadId", "{uploadId}")}},
			}},
			{name: "PutBucketPolicy like boto3", request: sameAnswerRequest{method: http.MethodPut, path: "/" + bucket, query: query("policy", ""), checksumCRC32: true,
				header: http.Header{"X-Amz-Sdk-Checksum-Algorithm": {"CRC32"}},
				body:   `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::` + bucket + `/*"}]}`}, differs: notSupportedMessage},
			{name: "PostObject like python-requests", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "post-{kind}"), body: hello, auth: postPolicyForm},
				then: []sameAnswerStep{headWith(object(bucket, "post-{kind}"), answerDifferences{
					// minio's handlers store no Content-Type for a POST upload without one, which
					// the api package stores as binary/octet-stream.
					"Content-Type": {apiGateway: "binary/octet-stream"},
				})}},
			{name: "AbortMultipartUpload unknown", request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "never-{kind}"), query: query("uploadId", "unknown")}, differs: answerDifferences{
				// minio's handlers word the message differently from S3. Clients go by the error
				// code.
				"/Error/Message": {
					binaryGateway: "The specified multipart upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed.",
					apiGateway:    "The specified upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed.",
				},
			}},
			{name: "SigV2 CopyObject like Syncovery", request: putHello(object(bucket, "v2-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "v2-copy-{kind}"), auth: sigV2Headers, header: http.Header{"X-Amz-Copy-Source": {"/" + bucket + "/v2-source-{kind}"}}}, varies: written},
			}},
			{name: "SigV2 multipart like Syncovery", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "v2-multipart-{kind}"), query: query("uploads", ""), auth: sigV2Headers, header: http.Header{"Content-Type": {"text/plain"}},
				captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "v2-multipart-{kind}"), query: query("partNumber", "1", "uploadId", "{uploadId}"), body: hello, auth: sigV2Headers}},
				{request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "v2-multipart-{kind}"), query: query("uploadId", "{uploadId}"), auth: sigV2Headers, header: http.Header{"Content-Type": {"application/xml"}},
					body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + helloETag + `</ETag></Part></CompleteMultipartUpload>`}, differs: completeCacheControl},
				head(object(bucket, "v2-multipart-{kind}")),
			}},
			{name: "multipart with SHA256 like Veeam", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "veeam-multipart-{kind}"), query: query("uploads", ""), header: http.Header{
				"Content-Type": {"application/octet-stream"}, "X-Amz-Checksum-Algorithm": {"SHA256"},
			}, captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, differs: answerDifferences{
				// minio's handlers don't confirm the declared algorithm, which S3 does in added
				// headers. They get this with storj/minio's multipart checksum echo.
				"X-Amz-Checksum-Algorithm": {apiGateway: "SHA256"},
				"X-Amz-Checksum-Type":      {apiGateway: "COMPOSITE"},
			}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "veeam-multipart-{kind}"), query: query("partNumber", "1", "uploadId", "{uploadId}"), body: hello, header: http.Header{
					"Content-Type": {"application/octet-stream"}, "X-Amz-Checksum-Sha256": {base64.StdEncoding.EncodeToString(helloSHA256[:])}, "X-Amz-Sdk-Checksum-Algorithm": {"SHA256"},
				}}, differs: answerDifferences{
					// minio's handlers don't answer the part's checksum, which S3 does in an added
					// header.
					"X-Amz-Checksum-Sha256": {apiGateway: base64.StdEncoding.EncodeToString(helloSHA256[:])},
				}},
				{request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "veeam-multipart-{kind}"), query: query("uploadId", "{uploadId}"), contentMD5: true, header: http.Header{"Content-Type": {"application/xml"}},
					body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + helloETag + `</ETag><ChecksumSHA256>` + base64.StdEncoding.EncodeToString(helloSHA256[:]) + `</ChecksumSHA256></Part></CompleteMultipartUpload>`}, differs: completeCacheControl},
				head(object(bucket, "veeam-multipart-{kind}")),
			}},

			{name: "CopyObject like rclone", request: putHello(object(bucket, "source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "copy-{kind}"), query: query("x-id", "CopyObject"), header: http.Header{
					"X-Amz-Copy-Source":        {"/" + bucket + "/source-{kind}"},
					"X-Amz-Metadata-Directive": {"REPLACE"},
					"Content-Type":             {"text/plain"},
					"X-Amz-Meta-Mtime":         {"1700000000"},
				}}, varies: written},
				head(object(bucket, "copy-{kind}")),
			}},
			{name: "CopyObject like Veeam", request: putHello(object(bucket, "veeam-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "veeam-copy-{kind}"), header: http.Header{
					"X-Amz-Copy-Source":   {"/" + bucket + "/veeam-source-{kind}"},
					"X-Amz-Storage-Class": {"STANDARD"},
				}}, varies: written},
			}},
			{name: "CopyObject with ACL", request: putHello(object(bucket, "acl-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "acl-copy-{kind}"), header: http.Header{
					"X-Amz-Copy-Source":        {"/" + bucket + "/acl-source-{kind}"},
					"X-Amz-Metadata-Directive": {"COPY"},
					"X-Amz-Acl":                {"private"},
				}}, varies: written},
			}},

			{name: "CreateBucket like rclone", request: sameAnswerRequest{method: http.MethodPut, path: "/new-{kind}", header: http.Header{"X-Amz-Bucket-Object-Lock-Enabled": {"false"}}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodHead, path: "/new-{kind}"}, differs: answerDifferences{"X-Amz-Bucket-Region": {apiGateway: "us-east-1"}}},
				{request: sameAnswerRequest{method: http.MethodDelete, path: "/new-{kind}"}},
			}},
			{name: "CreateBucket with ACL", request: sameAnswerRequest{method: http.MethodPut, path: "/acl-{kind}", header: http.Header{"X-Amz-Acl": {"private"}}}},
			{name: "CreateBucket with Content-Type", request: sameAnswerRequest{method: http.MethodPut, path: "/typed-{kind}", header: http.Header{"Content-Type": {"application/xml"}}}},
			{name: "CreateBucket existing", request: sameAnswerRequest{method: http.MethodPut, path: "/" + bucket}},
			// aws-sdk-php sends the region it's configured with, which both handler sets ignore.
			{name: "CreateBucket with a location constraint like aws-sdk-php", request: sameAnswerRequest{method: http.MethodPut, path: "/location-{kind}", header: http.Header{"Content-Type": {"application/xml"}},
				body: `<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LocationConstraint>us-1</LocationConstraint></CreateBucketConfiguration>`}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: "/" + bucket, header: http.Header{"Content-Type": {"application/xml"}},
					body: `<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LocationConstraint>us-1</LocationConstraint></CreateBucketConfiguration>`}},
			}},
			{name: "PutBucketACL", request: sameAnswerRequest{method: http.MethodPut, path: "/" + bucket, query: query("acl", ""), header: http.Header{"X-Amz-Acl": {"private"}}}, statuses: map[gatewayKind]int{
				// minio's handlers don't implement PutBucketAcl, which the api package accepts for
				// the private ACL that buckets have, so that clients setting it don't fail.
				binaryGateway: http.StatusNotImplemented,
				apiGateway:    http.StatusOK,
			}},
			{name: "PutBucketACL bucket-owner-full-control", request: sameAnswerRequest{method: http.MethodPut, path: "/" + bucket, query: query("acl", ""), header: http.Header{"X-Amz-Acl": {"bucket-owner-full-control"}}}, statuses: map[gatewayKind]int{
				// The same as for private.
				binaryGateway: http.StatusNotImplemented,
				apiGateway:    http.StatusOK,
			}},
			{name: "PutBucketACL public-read", request: sameAnswerRequest{method: http.MethodPut, path: "/" + bucket, query: query("acl", ""), header: http.Header{"X-Amz-Acl": {"public-read"}}}, statuses: map[gatewayKind]int{
				// The api package refuses ACLs that would change the bucket's access, which it
				// can't grant. Both refuse it. S3 refuses every PutBucketAcl to a bucket with ACLs
				// disabled, which buckets are by default.
				binaryGateway: http.StatusNotImplemented,
				apiGateway:    http.StatusBadRequest,
			}},

			{name: "DeleteObject like rclone", request: putHello(object(bucket, "delete-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "delete-{kind}"), query: query("x-id", "DeleteObject")}},
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "delete-{kind}"), query: query("x-id", "DeleteObject")}},
			}},
			{name: "DeleteObject version like Veeam", request: sameAnswerRequest{method: http.MethodPut, path: object(versioned, "veeam-delete-{kind}"), body: hello, contentMD5: true,
				captures: map[string]string{"{versionId}": "X-Amz-Version-Id"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(versioned, "veeam-delete-{kind}"), query: query("versionId", "{versionId}")}},
				{request: sameAnswerRequest{method: http.MethodHead, path: object(versioned, "veeam-delete-{kind}"), query: query("versionId", "{versionId}")}},
			}},
			{name: "DeleteObject without governance bypass like boto3", request: putHello(object(bucket, "bypass-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "bypass-{kind}"), header: http.Header{"X-Amz-Bypass-Governance-Retention": {"false"}}}},
			}},
			// Xen Orchestra sends Content-MD5 with every request, of an empty body where there's none.
			{name: "DeleteObject with Content-MD5 like Xen Orchestra", request: putHello(object(bucket, "xen-delete-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "xen-delete-{kind}"), query: query("x-id", "DeleteObject"), header: http.Header{"Content-Md5": {emptyMD5}}}},
			}},
			{name: "CopyObject If-Match like aws-sdk-rust", request: putHello(object(bucket, "if-match-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "if-match-copy-{kind}"), query: query("x-id", "CopyObject"), header: http.Header{
					"X-Amz-Copy-Source": {bucket + "/if-match-source-{kind}"}, "X-Amz-Copy-Source-If-Match": {helloETag}, "X-Amz-Metadata-Directive": {"REPLACE"},
					"X-Amz-Tagging-Directive": {"COPY"}, "Cache-Control": {"max-age=60"}, "Content-Type": {"text/plain"},
				}}, varies: written},
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "if-match-copy-{kind}"), query: query("x-id", "CopyObject"), header: http.Header{
					"X-Amz-Copy-Source": {bucket + "/if-match-source-{kind}"}, "X-Amz-Copy-Source-If-Match": {`"other"`},
				}}, differs: failedCondition("x-amz-copy-source-If-Match").and(answerDifferences{
					// minio's handlers answer the source's ETag and Last-Modified with the error,
					// which S3 doesn't.
					"Etag":          {binaryGateway: helloETag},
					"Last-Modified": {binaryGateway: anyValue},
				})},
			}},
			{name: "CopyObject If-None-Match like aws-cli", request: putHello(object(bucket, "copy-once-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "copy-once-{kind}"), header: http.Header{
					"X-Amz-Copy-Source": {bucket + "/copy-once-source-{kind}"}, "X-Amz-Copy-Source-If-Match": {helloETag}, "If-None-Match": {"*"},
				}}, varies: written},
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "copy-once-{kind}"), header: http.Header{
					"X-Amz-Copy-Source": {bucket + "/copy-once-source-{kind}"}, "If-None-Match": {"*"},
				}}, differs: failedCondition("If-None-Match")},
			}},
			{name: "CopyObject SSE-S3 like rclone", request: putHello(object(bucket, "sse-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "sse-copy-{kind}"), query: query("x-id", "CopyObject"), header: http.Header{
					"X-Amz-Copy-Source": {"/" + bucket + "/sse-source-{kind}"}, "X-Amz-Metadata-Directive": {"COPY"}, "X-Amz-Server-Side-Encryption": {"AES256"},
				}}, varies: written},
			}},
			{name: "CopyObject tagging directive like aws-sdk-dotnet", request: putHello(object(bucket, "tagging-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "tagging-copy-{kind}"), header: http.Header{
					"X-Amz-Copy-Source": {"/" + bucket + "/tagging-source-{kind}"}, "X-Amz-Tagging-Directive": {"COPY"},
				}}, varies: written},
			}},
			{name: "CopyObject with Content-MD5 like Xen Orchestra", request: putHello(object(bucket, "xen-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "xen-copy-{kind}"), query: query("x-id", "CopyObject"), header: http.Header{
					"Content-Md5": {emptyMD5}, "X-Amz-Copy-Source": {bucket + "/xen-source-{kind}"},
				}}, varies: written},
			}},
			{name: "DeleteObjects like Veeam", request: putHello(object(bucket, "many-{kind}-1")).request, then: []sameAnswerStep{
				putHello(object(bucket, "many-{kind}-2")),
				{request: sameAnswerRequest{method: http.MethodPost, path: "/" + bucket, query: query("delete", ""), contentMD5: true, header: http.Header{"Content-Type": {"application/xml"}},
					body: `<Delete><Object><Key>many-{kind}-1</Key></Object><Object><Key>many-{kind}-2</Key></Object><Object><Key>missing-{kind}</Key></Object></Delete>`}, differs: answerDifferences{
					// minio's handlers list keys that don't exist first, where S3 keeps the
					// request's order, and answer version IDs in a bucket without versioning.
					// Clients match the results by key.
					"/DeleteResult/Deleted/Key":       {binaryGateway: anyValue, apiGateway: anyValue},
					"/DeleteResult/Deleted/VersionId": {binaryGateway: anyValue},
				}},
			}},
			{name: "DeleteObjects quiet with CRC32", request: putHello(object(bucket, "quiet-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPost, path: "/" + bucket, query: query("delete", ""), checksumCRC32: true, header: http.Header{"Content-Type": {"application/xml"}},
					body: `<Delete><Quiet>true</Quiet><Object><Key>quiet-{kind}</Key></Object></Delete>`}, statuses: map[gatewayKind]int{
					// minio's handlers require Content-MD5, where S3 also takes a checksum, which
					// current SDKs send instead.
					binaryGateway: http.StatusBadRequest,
					apiGateway:    http.StatusOK,
				}},
			}},
			{name: "DeleteObjects with Content-MD5 and SHA256 like object_store", request: putHello(object(bucket, "sha256-delete-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPost, path: "/" + bucket, query: query("delete", ""), contentMD5: true, checksumSHA256: true, header: http.Header{"Content-Type": {"application/xml"}},
					body: `<Delete><Object><Key>sha256-delete-{kind}</Key></Object></Delete>`}, differs: answerDifferences{
					// minio's handlers answer version IDs in a bucket without versioning, which S3
					// leaves out and clients can't use there.
					"/DeleteResult/Deleted/VersionId": {binaryGateway: anyValue},
				}},
			}},

			{name: "multipart like aws-cli", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "multipart-{kind}"), query: query("uploads", ""), header: http.Header{
				"Content-Type": {"text/plain"}, "X-Amz-Meta-Mtime": {"1700000000"}, "X-Amz-Acl": {"private"},
			}, captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "multipart-{kind}"), query: query("partNumber", "1", "uploadId", "{uploadId}"), body: hello, contentMD5: true,
					header: http.Header{"Expect": {"100-continue"}}}},
				{request: sameAnswerRequest{path: "/" + bucket, query: query("uploads", "", "prefix", "multipart-{kind}")}, differs: uploadElements, varies: []string{"/ListMultipartUploadsResult/Upload/Initiated"}},
				{request: sameAnswerRequest{path: object(bucket, "multipart-{kind}"), query: query("uploadId", "{uploadId}")}, differs: partElements, varies: written},
				{request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "multipart-{kind}"), query: query("uploadId", "{uploadId}"), contentMD5: true, header: http.Header{"Content-Type": {"application/xml"}},
					body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + helloETag + `</ETag></Part></CompleteMultipartUpload>`}, differs: completeCacheControl},
				head(object(bucket, "multipart-{kind}")),
			}},
			{name: "multipart with checksums", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "checksums-{kind}"), query: query("uploads", ""), header: http.Header{
				"Content-Type": {"text/plain"}, "X-Amz-Checksum-Algorithm": {"CRC32"},
			}, captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, differs: answerDifferences{
				// minio's handlers don't confirm the declared algorithm, which S3 does in added
				// headers. They get this with storj/minio's multipart checksum echo.
				"X-Amz-Checksum-Algorithm": {apiGateway: "CRC32"},
				"X-Amz-Checksum-Type":      {apiGateway: "COMPOSITE"},
			}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "checksums-{kind}"), query: query("partNumber", "1", "uploadId", "{uploadId}"), body: hello, checksumCRC32: true,
					header: http.Header{"Content-Type": {"text/plain"}, "Expect": {"100-continue"}}}, differs: answerDifferences{
					// minio's handlers don't answer the part's checksum, which S3 does in an added
					// header.
					"X-Amz-Checksum-Crc32": {apiGateway: "DUoRhQ=="},
				}},
				{request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "checksums-{kind}"), query: query("uploadId", "{uploadId}"), header: http.Header{
					"Content-Type": {"application/xml"}, "X-Amz-Mp-Object-Size": {"11"}, "If-None-Match": {"*"},
				}, body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + helloETag + `</ETag><ChecksumCRC32>DUoRhQ==</ChecksumCRC32></Part></CompleteMultipartUpload>`}, differs: completeCacheControl},
				head(object(bucket, "checksums-{kind}")),
			}},
			{name: "multipart aborted", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "aborted-{kind}"), query: query("uploads", ""),
				captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "aborted-{kind}"), query: query("uploadId", "{uploadId}", "x-id", "AbortMultipartUpload")}},
				{request: sameAnswerRequest{path: object(bucket, "aborted-{kind}"), query: query("uploadId", "{uploadId}")}, differs: partElements},
			}},
			{name: "multipart with an empty tagging header like aws-sdk-go-v2", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "empty-tagging-{kind}"), query: query("uploads", ""),
				header: http.Header{"X-Amz-Tagging": {""}}, captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "empty-tagging-{kind}"), query: query("uploadId", "{uploadId}")}},
			}},
			{name: "multipart SSE-S3 like aws-sdk-dotnet", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "sse-multipart-{kind}"), query: query("uploads", ""),
				header: http.Header{"X-Amz-Server-Side-Encryption": {"AES256"}}, captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "sse-multipart-{kind}"), query: query("uploadId", "{uploadId}")}},
			}},
			{name: "multipart with compliance retention like Veeam", request: sameAnswerRequest{method: http.MethodPost, path: object(locked, "compliance-multipart-{kind}"), query: query("uploads", ""), header: http.Header{
				"X-Amz-Object-Lock-Mode": {"COMPLIANCE"}, "X-Amz-Object-Lock-Retain-Until-Date": {retainUntil},
			}, captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(locked, "compliance-multipart-{kind}"), query: query("uploadId", "{uploadId}")}},
			}},
			{name: "multipart CRC32C like mc", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "crc32c-multipart-{kind}"), query: query("uploads", ""),
				header: http.Header{"X-Amz-Checksum-Algorithm": {"CRC32C"}}, captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "crc32c-multipart-{kind}"), query: query("partNumber", "1", "uploadId", "{uploadId}"), body: hello, auth: unsignedPayload,
					header: http.Header{"X-Amz-Checksum-Crc32c": {helloCRC32C}}}, differs: answerDifferences{
					// minio's handlers don't answer the part's checksum, which S3 does in an added
					// header.
					"X-Amz-Checksum-Crc32c": {apiGateway: helloCRC32C},
				}},
				{request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "crc32c-multipart-{kind}"), query: query("uploadId", "{uploadId}"), header: http.Header{"Content-Type": {"application/xml"}},
					body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + helloETag + `</ETag><ChecksumCRC32C>` + helloCRC32C + `</ChecksumCRC32C></Part></CompleteMultipartUpload>`}, differs: completeCacheControl},
				head(object(bucket, "crc32c-multipart-{kind}")),
			}},
			// Browsers and mobile apps upload in parts through presigned URLs, which sign only the host.
			{name: "presigned multipart like a browser", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "presigned-multipart-{kind}"), query: query("uploads", ""), auth: presignedV4URL,
				captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "presigned-multipart-{kind}"), query: query("partNumber", "1", "uploadId", "{uploadId}"), body: hello, auth: presignedV4URL,
					unsigned: http.Header{"Content-Type": {""}}}},
				{request: sameAnswerRequest{path: object(bucket, "presigned-multipart-{kind}"), query: query("uploadId", "{uploadId}"), auth: presignedV4URL}, differs: partElements, varies: written},
				{request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "presigned-multipart-{kind}"), query: query("uploadId", "{uploadId}"), auth: presignedV4URL,
					body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + helloETag + `</ETag></Part></CompleteMultipartUpload>`}, differs: completeCacheControl},
				head(object(bucket, "presigned-multipart-{kind}")),
			}},

			{name: "PutObjectRetention like Veeam", request: sameAnswerRequest{method: http.MethodPut, path: object(locked, "retention-{kind}"), body: hello, contentMD5: true,
				captures: map[string]string{"{versionId}": "X-Amz-Version-Id"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(locked, "retention-{kind}"), query: query("retention", "", "versionId", "{versionId}"), body: retention, contentMD5: true,
					header: http.Header{"Content-Type": {"application/xml"}}}},
				{request: sameAnswerRequest{path: object(locked, "retention-{kind}"), query: query("retention", "", "versionId", "{versionId}")}, differs: answerDifferences{
					// minio's handlers leave out the milliseconds, which S3 answers. Both are RFC
					// 3339, which clients parse either way.
					"/Retention/RetainUntilDate": {binaryGateway: retainUntil, apiGateway: retainUntilMillis},
				}},
			}},
			// The most common request shapes of a production sample that the cases above don't
			// send, by client.
			{name: "presigned HEAD like okhttp", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), auth: presignedV4URL}},
			{name: "HEAD unsigned like aws-sdk-js v2", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), auth: unsignedPayload}},
			{name: "HEAD part unsigned like aws-sdk-java", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "multipart"), query: query("partNumber", "1"), auth: unsignedPayload}, differs: answerDifferences{
				"Content-Range":        {apiGateway: "bytes 0-5242879/5242884"},
				"X-Amz-Mp-Parts-Count": {apiGateway: "2"},
			}},
			{name: "GET unsigned like aws-sdk-js v2", request: sameAnswerRequest{path: object(bucket, "meta"), auth: unsignedPayload}},
			{name: "GET range unsigned", request: sameAnswerRequest{path: object(bucket, "meta"), auth: unsignedPayload, header: http.Header{"Range": {"bytes=0-4"}}}},
			{name: "GET If-Match and range unsigned like aws-sdk-java", request: sameAnswerRequest{path: object(bucket, "meta"), auth: unsignedPayload, header: http.Header{"If-Match": {helloETag}, "Range": {"bytes=0-4"}}}},
			{name: "GET range with checksum mode like boto3", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"Range": {"bytes=0-4"}, "X-Amz-Checksum-Mode": {"ENABLED"}}}},
			{name: "GET version range like libcurl", request: sameAnswerRequest{path: object(versioned, "key"), query: query("versionId", versionIDs[0]), header: http.Header{"Range": {"bytes=0-3"}}}},
			{name: "GET range with other parameters", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("width", "200"), header: http.Header{"Range": {"bytes=0-4"}}}},
			{name: "presigned GET range like Ktor", request: sameAnswerRequest{path: object(bucket, "meta"), auth: presignedV4URL, header: http.Header{"Range": {"bytes=0-4"}}}},
			{name: "presigned GET open range like Ktor", request: sameAnswerRequest{path: object(bucket, "meta"), auth: presignedV4URL, header: http.Header{"Range": {"bytes=3-"}}}},
			{name: "presigned GET response-cache-control like browsers", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("response-cache-control", "no-cache"), auth: presignedV4URL}},
			{name: "presigned GET response-cache-control with checksum mode like aws-sdk-js", request: sameAnswerRequest{path: object(bucket, "meta"),
				query: query("response-cache-control", "no-cache", "x-amz-checksum-mode", "ENABLED", "x-id", "GetObject"), auth: presignedV4URL}},
			{name: "presigned GET range with checksum mode like aws-sdk-js", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("x-amz-checksum-mode", "ENABLED", "x-id", "GetObject"),
				auth: presignedV4URL, header: http.Header{"Range": {"bytes=0-4"}}}},
			{name: "presigned GET open range with checksum mode like aws-sdk-js", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("x-amz-checksum-mode", "ENABLED", "x-id", "GetObject"),
				auth: presignedV4URL, header: http.Header{"Range": {"bytes=3-"}}}},
			{name: "presigned GET If-Range with checksum mode like aws-sdk-js", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("x-amz-checksum-mode", "ENABLED", "x-id", "GetObject"),
				auth: presignedV4URL, header: http.Header{"Range": {"bytes=0-4"}, "If-Range": {helloETag}}}},
			{name: "presigned GET revalidated range with checksum mode like aws-sdk-js", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("x-amz-checksum-mode", "ENABLED", "x-id", "GetObject"),
				auth: presignedV4URL, header: http.Header{"Range": {"bytes=0-4"}, "If-None-Match": {`"other"`}, "If-Modified-Since": {"Mon, 01 Jan 2024 00:00:00 GMT"}}}},
			{name: "SigV2 presigned GET open range like MediaInfoLib", request: sameAnswerRequest{path: object(bucket, "meta"), auth: presignedV2URL, header: http.Header{"Range": {"bytes=3-"}}}},
			{name: "SigV2 presigned GET If-Range like browsers", request: sameAnswerRequest{path: object(bucket, "meta"), auth: presignedV2URL, header: http.Header{"Range": {"bytes=0-4"}, "If-Range": {helloETag}}}},
			{name: "SigV2 presigned GET revalidated range like browsers", request: sameAnswerRequest{path: object(bucket, "meta"), auth: presignedV2URL,
				header: http.Header{"Range": {"bytes=0-4"}, "If-None-Match": {`"other"`}, "If-Modified-Since": {"Mon, 01 Jan 2024 00:00:00 GMT"}}}},

			{name: "PutObject like boto3", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "boto3-{kind}"), body: hello}},
			{name: "PutObject unsigned like aws-sdk-go-v2", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "unsigned-go-{kind}"), body: hello, auth: unsignedPayload}},
			{name: "PutObject with metadata like rclone", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "rclone-meta-{kind}"), body: hello, contentMD5: true, auth: unsignedPayload,
				header: http.Header{"X-Amz-Meta-Mtime": {"1700000000.123456789"}}}},
			{name: "PutObject with an ACL and metadata like rclone", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "rclone-acl-{kind}"), body: hello, contentMD5: true, auth: unsignedPayload,
				header: http.Header{"X-Amz-Acl": {"private"}, "X-Amz-Meta-Mtime": {"1700000000.123456789"}}}},
			{name: "PutObject public-read-write with metadata like rclone", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "rclone-public-{kind}"), body: hello, contentMD5: true, auth: unsignedPayload,
				header: http.Header{"X-Amz-Acl": {"public-read-write"}, "X-Amz-Meta-Mtime": {"1700000000.123456789"}}}},
			{name: "PutObject with metadata and storage class like rclone", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "rclone-class-{kind}"), body: hello, contentMD5: true, auth: unsignedPayload,
				header: http.Header{"X-Amz-Meta-Mtime": {"1700000000.123456789"}, "X-Amz-Storage-Class": {"STANDARD"}}}},
			{name: "PutObject with metadata and storage class like aws-sdk-go-v2", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "go-class-{kind}"), body: hello, auth: unsignedPayload,
				header: http.Header{"X-Amz-Meta-Mtime": {"1700000000"}, "X-Amz-Storage-Class": {"STANDARD"}}}},
			{name: "PutObject with metadata like boto3", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "boto3-meta-{kind}"), body: hello, header: http.Header{"X-Amz-Meta-Mtime": {"1700000000"}}}},
			{name: "PutObject with metadata like RustFS", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "rustfs-{kind}"), body: hello, auth: unsignedPayload,
				header: http.Header{"X-Amz-Meta-Name": {"_zero/z0"}}}},
			{name: "PutObject storage class like Veeam", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "veeam-class-{kind}"), body: hello, contentMD5: true,
				header: http.Header{"X-Amz-Storage-Class": {"STANDARD"}}}},
			{name: "PutObject storage class unsigned like LucidLink", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "lucid-{kind}"), body: hello, auth: unsignedPayload,
				header: http.Header{"X-Amz-Storage-Class": {"STANDARD"}}}},
			{name: "PutObject SHA256 unsigned like aws-sdk-go-v2", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "go-sha256-{kind}"), body: hello, auth: unsignedPayload, checksumSHA256: true,
				header: http.Header{"X-Amz-Sdk-Checksum-Algorithm": {"SHA256"}, "X-Amz-Storage-Class": {"STANDARD"}}}, differs: answerDifferences{
				"X-Amz-Checksum-Sha256": {apiGateway: base64.StdEncoding.EncodeToString(helloSHA256[:])},
				"X-Amz-Checksum-Type":   {apiGateway: "FULL_OBJECT"},
			}},
			{name: "PutObject public-read and storage class like aws-sdk-cpp", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "cpp-public-{kind}"), body: hello,
				header: http.Header{"X-Amz-Acl": {"public-read"}, "X-Amz-Storage-Class": {"STANDARD"}}}},
			{name: "PutObject public-read with Content-MD5 like aws-sdk-js v2", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "js-public-{kind}"), body: hello, contentMD5: true, auth: unsignedPayload,
				header: http.Header{"X-Amz-Acl": {"public-read"}}}},
			{name: "PutObject public-read with Content-MD5 like aws-sdk-ruby", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "ruby-public-{kind}"), body: hello, contentMD5: true,
				header: http.Header{"X-Amz-Acl": {"public-read"}}}},
			{name: "PutObject public-read with CRC32 like aws-sdk-ruby", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "ruby-crc32-{kind}"), body: hello, checksumCRC32: true, auth: unsignedPayload,
				header: http.Header{"X-Amz-Acl": {"public-read"}, "X-Amz-Sdk-Checksum-Algorithm": {"CRC32"}}}, differs: answerDifferences{
				"X-Amz-Checksum-Crc32": {apiGateway: "DUoRhQ=="},
				"X-Amz-Checksum-Type":  {apiGateway: "FULL_OBJECT"},
			}},
			{name: "PutObject private ACL like aws-sdk-php", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "php-private-{kind}"), body: hello, header: http.Header{"X-Amz-Acl": {"private"}}}},
			{name: "PutObject private ACL with CRC32 like aws-sdk-php", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "php-crc32-{kind}"), body: hello, checksumCRC32: true,
				header: http.Header{"X-Amz-Acl": {"private"}}}, differs: answerDifferences{
				"X-Amz-Checksum-Crc32": {apiGateway: "DUoRhQ=="},
				"X-Amz-Checksum-Type":  {apiGateway: "FULL_OBJECT"},
			}},
			{name: "PutObject CRC32 with Content-MD5 like aws-sdk-php", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "php-md5-crc32-{kind}"), body: hello, contentMD5: true, checksumCRC32: true},
				differs: answerDifferences{
					"X-Amz-Checksum-Crc32": {apiGateway: "DUoRhQ=="},
					"X-Amz-Checksum-Type":  {apiGateway: "FULL_OBJECT"},
				}},
			{name: "PutObject CRC32 with metadata like aws-sdk-dotnet", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "dotnet-crc32-{kind}"), body: hello, checksumCRC32: true,
				header: http.Header{"X-Amz-Meta-Mtime": {"1700000000"}, "X-Amz-Sdk-Checksum-Algorithm": {"CRC32"}}}, differs: answerDifferences{
				"X-Amz-Checksum-Crc32": {apiGateway: "DUoRhQ=="},
				"X-Amz-Checksum-Type":  {apiGateway: "FULL_OBJECT"},
			}},
			{name: "PutObject signed chunks without Content-Encoding like aws-sdk-dotnet", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "dotnet-chunks-{kind}"), body: hello, auth: signedChunks,
				header: http.Header{"Content-Encoding": {""}}}, then: []sameAnswerStep{head(object(bucket, "dotnet-chunks-{kind}"))}},
			{name: "PutObject compliance like Veeam", request: sameAnswerRequest{method: http.MethodPut, path: object(locked, "veeam-compliance-{kind}"), body: hello, checksumSHA256: true, header: http.Header{
				"X-Amz-Object-Lock-Mode": {"COMPLIANCE"}, "X-Amz-Object-Lock-Retain-Until-Date": {retainUntil}, "X-Amz-Sdk-Checksum-Algorithm": {"SHA256"}, "X-Amz-Storage-Class": {"STANDARD"},
			}, captures: map[string]string{"{versionId}": "X-Amz-Version-Id"}}, differs: answerDifferences{
				"X-Amz-Checksum-Sha256": {apiGateway: base64.StdEncoding.EncodeToString(helloSHA256[:])},
				"X-Amz-Checksum-Type":   {apiGateway: "FULL_OBJECT"},
			}},
			{name: "PutObject compliance with Content-MD5 like Veeam", request: sameAnswerRequest{method: http.MethodPut, path: object(locked, "veeam-compliance-md5-{kind}"), body: hello, contentMD5: true, header: http.Header{
				"X-Amz-Object-Lock-Mode": {"COMPLIANCE"}, "X-Amz-Object-Lock-Retain-Until-Date": {retainUntil}, "X-Amz-Storage-Class": {"STANDARD"},
			}, captures: map[string]string{"{versionId}": "X-Amz-Version-Id"}}},
			{name: "PutObjectRetention without version like boto3", request: sameAnswerRequest{method: http.MethodPut, path: object(locked, "boto3-retention-{kind}"), body: hello, contentMD5: true,
				captures: map[string]string{"{versionId}": "X-Amz-Version-Id"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(locked, "boto3-retention-{kind}"), query: query("retention", ""), body: retention, contentMD5: true}},
			}},
			{name: "SigV2 PutObject like SecureBlackbox", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "v2-bare-{kind}"), body: hello, auth: sigV2Headers}},
			{name: "SigV2 PutObject storage class like HyperBackup", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "v2-hyper-{kind}"), body: hello, contentMD5: true, auth: sigV2Headers,
				header: http.Header{"X-Amz-Storage-Class": {"STANDARD"}}}},
			{name: "SigV2 presigned PutObject like browsers", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "v2-presigned-bare-{kind}"), body: hello, auth: presignedV2URL},
				then: []sameAnswerStep{headWith(object(bucket, "v2-presigned-bare-{kind}"), answerDifferences{"Expires": {binaryGateway: anyValue}})}},

			{name: "CopyObject like boto3", request: putHello(object(bucket, "boto3-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "boto3-copy-{kind}"), header: http.Header{"X-Amz-Copy-Source": {bucket + "/boto3-source-{kind}"}}}, varies: written},
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "boto3-copy-{kind}"), header: http.Header{
					"X-Amz-Copy-Source": {bucket + "/boto3-source-{kind}"}, "X-Amz-Metadata-Directive": {"COPY"},
				}}, varies: written},
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "boto3-copy-{kind}"), header: http.Header{
					"X-Amz-Copy-Source": {bucket + "/boto3-source-{kind}"}, "X-Amz-Metadata-Directive": {"REPLACE"},
				}}, varies: written},
			}},
			{name: "CopyObject with metadata like rclone", request: putHello(object(bucket, "rclone-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "rclone-copy-{kind}"), header: http.Header{
					"X-Amz-Copy-Source": {bucket + "/rclone-source-{kind}"}, "X-Amz-Metadata-Directive": {"REPLACE"}, "X-Amz-Meta-Mtime": {"1700000000"}, "Content-Type": {"text/plain"},
				}}, varies: written},
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "rclone-copy-{kind}"), header: http.Header{
					"X-Amz-Copy-Source": {bucket + "/rclone-source-{kind}"}, "X-Amz-Metadata-Directive": {"REPLACE"}, "X-Amz-Meta-Mtime": {"1700000000"}, "X-Amz-Acl": {"private"},
				}}, varies: written},
			}},
			{name: "CopyObject private ACL like aws-sdk-php", request: putHello(object(bucket, "php-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "php-copy-{kind}"), header: http.Header{
					"X-Amz-Copy-Source": {bucket + "/php-source-{kind}"}, "X-Amz-Metadata-Directive": {"COPY"}, "X-Amz-Acl": {"private"},
				}}, varies: written},
			}},

			{name: "DeleteObject unsigned like aws-sdk-java", request: putHello(object(bucket, "java-delete-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "java-delete-{kind}"), auth: unsignedPayload}},
			}},
			{name: "SigV2 DeleteObject like HyperBackup", request: putHello(object(bucket, "v2-delete-hyper-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "v2-delete-hyper-{kind}"), auth: sigV2Headers}},
			}},
			{name: "DeleteObject version with governance bypass like rclone", request: sameAnswerRequest{method: http.MethodPut, path: object(locked, "rclone-bypass-{kind}"), body: hello, contentMD5: true,
				captures: map[string]string{"{versionId}": "X-Amz-Version-Id"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(locked, "rclone-bypass-{kind}"), query: query("versionId", "{versionId}", "x-id", "DeleteObject"),
					header: http.Header{"X-Amz-Bypass-Governance-Retention": {"true"}}}},
			}},
			{name: "DeleteObject If-Match without governance bypass like boto3", request: putHello(object(bucket, "boto3-if-match-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "boto3-if-match-{kind}"), header: http.Header{"If-Match": {helloETag}, "X-Amz-Bypass-Governance-Retention": {"false"}}}},
			}},
			{name: "DeleteObjects with Content-MD5 and CRC32 like aws-sdk-go-v2", request: putHello(object(bucket, "go-many-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPost, path: "/" + bucket, query: query("delete", ""), contentMD5: true, checksumCRC32: true,
					body: `<Delete><Object><Key>go-many-{kind}</Key></Object></Delete>`}, differs: answerDifferences{"/DeleteResult/Deleted/VersionId": {binaryGateway: anyValue}}},
			}},

			withUpload("UploadPart with Content-MD5 like rclone", "rclone-part-{kind}", sameAnswerStep{request: part("rclone-part-{kind}", sameAnswerRequest{contentMD5: true, auth: unsignedPayload})}),
			withUpload("UploadPart unsigned like aws-sdk-go-v2", "go-part-{kind}", sameAnswerStep{request: part("go-part-{kind}", sameAnswerRequest{auth: unsignedPayload})}),
			withUpload("UploadPart signed chunks like aws-sdk-dotnet", "dotnet-part-{kind}", sameAnswerStep{request: part("dotnet-part-{kind}", sameAnswerRequest{auth: signedChunks,
				header: http.Header{"Content-Encoding": {""}}})}),
			withUpload("UploadPart CRC32 like aws-sdk-js", "js-part-{kind}", sameAnswerStep{request: part("js-part-{kind}", sameAnswerRequest{checksumCRC32: true,
				header: http.Header{"X-Amz-Sdk-Checksum-Algorithm": {"CRC32"}}}), differs: answerDifferences{"X-Amz-Checksum-Crc32": {apiGateway: "DUoRhQ=="}}}),
			withUpload("SigV2 UploadPart like UpdraftPlus", "v2-part-{kind}", sameAnswerStep{request: part("v2-part-{kind}", sameAnswerRequest{contentMD5: true, auth: sigV2Headers})}),
			withUpload("SigV2 X-Amz-Date UploadPart like CloudBerry", "v2-amz-part-{kind}", sameAnswerStep{request: part("v2-amz-part-{kind}", sameAnswerRequest{contentMD5: true, auth: sigV2AmzDate})}),
			{name: "multipart with metadata and storage class like aws-sdk-go-v2", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "go-multipart-{kind}"), query: query("uploads", ""),
				header: http.Header{"X-Amz-Meta-Mtime": {"1700000000"}, "X-Amz-Storage-Class": {"STANDARD"}}, captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "go-multipart-{kind}"), query: query("uploadId", "{uploadId}")}},
			}},
			{name: "multipart with metadata like rclone", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "rclone-multipart-{kind}"), query: query("uploads", ""),
				header: http.Header{"X-Amz-Meta-Mtime": {"1700000000"}}, captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "rclone-multipart-{kind}"), query: query("uploadId", "{uploadId}")}},
			}},
			{name: "multipart unsigned like aws-sdk-java", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "java-multipart-{kind}"), query: query("uploads", ""), auth: unsignedPayload,
				captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "java-multipart-{kind}"), query: query("partNumber", "1", "uploadId", "{uploadId}"), body: hello, auth: unsignedPayload}},
				{request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "java-multipart-{kind}"), query: query("uploadId", "{uploadId}"), auth: unsignedPayload,
					body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + helloETag + `</ETag></Part></CompleteMultipartUpload>`}, differs: completeCacheControl},
			}},
			{name: "multipart with metadata unsigned like aws-sdk-java", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "java-meta-multipart-{kind}"), query: query("uploads", ""), auth: unsignedPayload,
				header: http.Header{"X-Amz-Meta-Mtime": {"1700000000"}}, captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "java-meta-multipart-{kind}"), query: query("uploadId", "{uploadId}")}},
			}},
			{name: "GET If-Match with a malformed range unsigned like aws-sdk-java", request: sameAnswerRequest{path: object(bucket, "meta"), auth: unsignedPayload,
				header: http.Header{"If-Match": {helloETag}, "Range": {"0-4"}}}},
			{name: "presigned GET disposition and content type like aws-sdk-js", request: sameAnswerRequest{path: object(bucket, "meta"),
				query: query("response-content-disposition", "inline", "response-content-type", "image/jpeg"), auth: presignedV4URL}},
			{name: "presigned GET all overrides range like browsers", request: sameAnswerRequest{path: object(bucket, "meta"),
				query: query("response-cache-control", "no-cache", "response-content-disposition", "inline", "response-content-type", "image/jpeg"), auth: presignedV4URL, header: http.Header{"Range": {"bytes=0-4"}}}},
			{name: "presigned GET If-Match and If-Unmodified-Since like browsers", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("response-content-disposition", "attachment"),
				auth: presignedV4URL, header: http.Header{"If-Match": {helloETag}, "If-Unmodified-Since": {time.Now().Add(time.Hour).UTC().Format(http.TimeFormat)}, "Range": {"bytes=3-"}}}},
			{name: "presigned GET revalidated range like browsers", request: sameAnswerRequest{path: object(bucket, "meta"), auth: presignedV4URL,
				header: http.Header{"Range": {"bytes=0-4"}, "If-None-Match": {`"other"`}, "If-Modified-Since": {"Mon, 01 Jan 2024 00:00:00 GMT"}}}},
			{name: "SigV2 presigned GET range like Safari", request: sameAnswerRequest{path: object(bucket, "meta"), auth: presignedV2URL, header: http.Header{"Range": {"bytes=0-4"}}}},
			{name: "SigV2 presigned GET content type range like python-requests", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("response-content-type", "image/jpeg"),
				auth: presignedV2URL, header: http.Header{"Range": {"bytes=0-4"}}}},
			{name: "PutObject public-read with CRC32 like aws-sdk-php", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "php-public-crc32-{kind}"), body: hello, checksumCRC32: true,
				header: http.Header{"X-Amz-Acl": {"public-read"}}}, differs: answerDifferences{"X-Amz-Checksum-Crc32": {apiGateway: "DUoRhQ=="}, "X-Amz-Checksum-Type": {apiGateway: "FULL_OBJECT"}}},
			{name: "PutObject public-read with CRC32 like aws-sdk-js", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "js-public-crc32-{kind}"), body: hello, checksumCRC32: true,
				header: http.Header{"X-Amz-Acl": {"public-read"}, "X-Amz-Sdk-Checksum-Algorithm": {"CRC32"}}}, differs: answerDifferences{"X-Amz-Checksum-Crc32": {apiGateway: "DUoRhQ=="}, "X-Amz-Checksum-Type": {apiGateway: "FULL_OBJECT"}}},
			{name: "PutObject public-read unsigned like Bun", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "bun-{kind}"), body: hello, auth: unsignedPayload, header: http.Header{"X-Amz-Acl": {"public-read"}}}},
			{name: "PutObject private ACL with metadata unsigned like rclone", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "rclone-acl-nomd5-{kind}"), body: hello, auth: unsignedPayload,
				header: http.Header{"X-Amz-Acl": {"private"}, "X-Amz-Meta-Mtime": {"1700000000"}}}},
			{name: "PutObject private ACL and storage class like aws-sdk-go", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "go1-acl-{kind}"), body: hello, contentMD5: true,
				header: http.Header{"X-Amz-Acl": {"private"}, "X-Amz-Storage-Class": {"STANDARD"}}}},
			{name: "PutObject SSE-S3 like boto3", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "boto3-sse-{kind}"), body: hello, header: http.Header{"X-Amz-Server-Side-Encryption": {"AES256"}}}},
			{name: "PutObject SSE-S3 unsigned like boto3", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "boto3-sse-unsigned-{kind}"), body: hello, contentMD5: true, auth: unsignedPayload,
				header: http.Header{"X-Amz-Server-Side-Encryption": {"AES256"}}}},
			{name: "PutObject gzip unsigned like boto3", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "boto3-gzip-{kind}"), body: hello, contentMD5: true, auth: unsignedPayload,
				header: http.Header{"Content-Encoding": {"gzip"}}}, then: []sameAnswerStep{head(object(bucket, "boto3-gzip-{kind}"))}},
			{name: "PutObject empty with storage class like HyperBackup", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "hyper-empty-{kind}"), header: http.Header{"X-Amz-Storage-Class": {"STANDARD"}}}},
			{name: "PutObject governance like node", request: sameAnswerRequest{method: http.MethodPut, path: object(locked, "node-governance-{kind}"), body: hello, contentMD5: true, header: http.Header{
				"X-Amz-Object-Lock-Mode": {"GOVERNANCE"}, "X-Amz-Object-Lock-Retain-Until-Date": {retainUntil},
			}, captures: map[string]string{"{versionId}": "X-Amz-Version-Id"}}},
			{name: "PutObject compliance unsigned like boto3", request: sameAnswerRequest{method: http.MethodPut, path: object(locked, "boto3-compliance-{kind}"), body: hello, contentMD5: true, auth: unsignedPayload,
				header: http.Header{"X-Amz-Object-Lock-Mode": {"COMPLIANCE"}, "X-Amz-Object-Lock-Retain-Until-Date": {retainUntil}}, captures: map[string]string{"{versionId}": "X-Amz-Version-Id"}}},
			{name: "PutObject empty compliance like Veeam", request: sameAnswerRequest{method: http.MethodPut, path: object(locked, "veeam-empty-{kind}/"), checksumSHA256: true, header: http.Header{
				"X-Amz-Object-Lock-Mode": {"COMPLIANCE"}, "X-Amz-Object-Lock-Retain-Until-Date": {retainUntil}, "X-Amz-Sdk-Checksum-Algorithm": {"SHA256"}, "X-Amz-Storage-Class": {"STANDARD"},
			}, captures: map[string]string{"{versionId}": "X-Amz-Version-Id"}}, differs: answerDifferences{
				"X-Amz-Checksum-Sha256": {apiGateway: "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="},
				"X-Amz-Checksum-Type":   {apiGateway: "FULL_OBJECT"},
			}},
			{name: "SigV2 PutObject with Content-MD5 and metadata like Archiware", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "v2-archiware-{kind}"), body: hello, contentMD5: true, auth: sigV2Headers,
				header: http.Header{"X-Amz-Meta-Mtime": {"1700000000"}}}},
			{name: "CopyObject storage class like Veeam", request: putHello(object(bucket, "veeam-class-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "veeam-class-copy-{kind}"), header: http.Header{
					"X-Amz-Copy-Source": {bucket + "/veeam-class-source-{kind}"}, "X-Amz-Storage-Class": {"STANDARD"},
				}}, varies: written},
			}},
			{name: "CopyObject with metadata and storage class like rclone", request: putHello(object(bucket, "rclone-class-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "rclone-class-copy-{kind}"), header: http.Header{
					"X-Amz-Copy-Source": {bucket + "/rclone-class-source-{kind}"}, "X-Amz-Metadata-Directive": {"COPY"}, "X-Amz-Meta-Mtime": {"1700000000"}, "X-Amz-Storage-Class": {"STANDARD"},
				}}, varies: written},
			}},
			{name: "CreateBucket with ACL and without object lock like rclone", request: sameAnswerRequest{method: http.MethodPut, path: "/rclone-lock-{kind}",
				header: http.Header{"X-Amz-Acl": {"private"}, "X-Amz-Bucket-Object-Lock-Enabled": {"false"}}}},
			withUpload("UploadPart signed chunks with Content-MD5 like aws-sdk-dotnet", "dotnet-md5-part-{kind}", sameAnswerStep{request: part("dotnet-md5-part-{kind}", sameAnswerRequest{auth: signedChunks,
				contentMD5: true, header: http.Header{"Content-Encoding": {""}}})}),
			{name: "GET If-Match with checksum mode like boto3", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"If-Match": {helloETag}, "X-Amz-Checksum-Mode": {"ENABLED"}}}},
			{name: "GET If-Match and open range with checksum mode like boto3", request: sameAnswerRequest{path: object(bucket, "meta"),
				header: http.Header{"If-Match": {helloETag}, "Range": {"bytes=3-"}, "X-Amz-Checksum-Mode": {"ENABLED"}}}},
			{name: "GET If-Modified-Since with other parameters like BunnyOptimizer", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("width", "200"),
				header: http.Header{"If-Modified-Since": {"Mon, 01 Jan 2024 00:00:00 GMT"}}}},
			{name: "GET response-cache-control like SiYuan", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("response-cache-control", "no-cache")}},
			{name: "presigned GET If-None-Match like browsers", request: sameAnswerRequest{path: object(bucket, "meta"), auth: presignedV4URL, header: http.Header{"If-None-Match": {helloETag}}}},
			{name: "presigned GET disposition open range like PCL", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("response-content-disposition", "attachment"),
				auth: presignedV4URL, header: http.Header{"Range": {"bytes=3-"}}}},
			{name: "presigned GET with another parameter like okhttp", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("v", "1"), auth: presignedV4URL}},
			{name: "SigV2 presigned GET disposition like browsers", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("response-content-disposition", "attachment"), auth: presignedV2URL}},
			{name: "SigV2 presigned GET If-Range open range like ExoPlayer", request: sameAnswerRequest{path: object(bucket, "meta"), auth: presignedV2URL,
				header: http.Header{"If-Range": {helloETag}, "Range": {"bytes=3-"}}}},
			{name: "PutObject with tagging like aws-sdk-go-v2", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "go-tagging-{kind}"), body: hello, auth: unsignedPayload,
				header: http.Header{"X-Amz-Tagging": {"a=1&b=2"}}}, then: []sameAnswerStep{headWith(object(bucket, "go-tagging-{kind}"), tagCount)}},
			{name: "PutObject CRC32 with metadata like aws-sdk-php", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "php-meta-crc32-{kind}"), body: hello, checksumCRC32: true,
				header: http.Header{"X-Amz-Meta-Mtime": {"1700000000"}}}, differs: answerDifferences{"X-Amz-Checksum-Crc32": {apiGateway: "DUoRhQ=="}, "X-Amz-Checksum-Type": {apiGateway: "FULL_OBJECT"}}},
			{name: "PutObject private ACL and storage class like aws-sdk-php", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "php-class-{kind}"), body: hello,
				header: http.Header{"X-Amz-Acl": {"private"}, "X-Amz-Storage-Class": {"STANDARD"}}}},
			{name: "PutObject private ACL, SSE-S3 and metadata like rclone", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "rclone-sse-{kind}"), body: hello, contentMD5: true, auth: unsignedPayload,
				header: http.Header{"X-Amz-Acl": {"private"}, "X-Amz-Meta-Mtime": {"1700000000"}, "X-Amz-Server-Side-Encryption": {"AES256"}}}},
			{name: "PutObject SHA256 and storage class without a body like Veeam", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "veeam-empty-{kind}/"), checksumSHA256: true,
				header: http.Header{"X-Amz-Sdk-Checksum-Algorithm": {"SHA256"}, "X-Amz-Storage-Class": {"STANDARD"}}}, differs: answerDifferences{
				"X-Amz-Checksum-Sha256": {apiGateway: "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="},
				"X-Amz-Checksum-Type":   {apiGateway: "FULL_OBJECT"},
			}},
			{name: "SigV2 X-Amz-Date PutObject with metadata like TntDrive", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "v2-tnt-{kind}"), body: hello, auth: sigV2AmzDate,
				header: http.Header{"X-Amz-Meta-Mtime": {"1700000000"}}}, then: []sameAnswerStep{head(object(bucket, "v2-tnt-{kind}"))}},
			{name: "SigV2 X-Amz-Date CopyObject like TntDrive", request: putHello(object(bucket, "v2-tnt-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "v2-tnt-copy-{kind}"), auth: sigV2AmzDate, header: http.Header{
					"X-Amz-Copy-Source": {bucket + "/v2-tnt-source-{kind}"}, "X-Amz-Metadata-Directive": {"REPLACE"}, "X-Amz-Meta-Mtime": {"1700000000"},
				}}, varies: written},
			}},
			{name: "CopyObject storage class like Cyberduck", request: putHello(object(bucket, "cyberduck-source-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "cyberduck-copy-{kind}"), header: http.Header{
					"X-Amz-Copy-Source": {bucket + "/cyberduck-source-{kind}"}, "X-Amz-Metadata-Directive": {"COPY"}, "X-Amz-Storage-Class": {"STANDARD"},
				}}, varies: written},
			}},
			{name: "PutObjectAcl public-read with CRC32 like aws-sdk-php", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "meta"), query: query("acl", ""), checksumCRC32: true,
				header: http.Header{"X-Amz-Acl": {"public-read"}}}, statuses: map[gatewayKind]int{
				binaryGateway: http.StatusNotImplemented,
				apiGateway:    http.StatusBadRequest,
			}},
			{name: "DeleteObjects unsigned like aws-sdk-java", request: putHello(object(bucket, "java-many-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPost, path: "/" + bucket, query: query("delete", ""), contentMD5: true, auth: unsignedPayload,
					body: `<Delete><Object><Key>java-many-{kind}</Key></Object></Delete>`}, differs: answerDifferences{"/DeleteResult/Deleted/VersionId": {binaryGateway: anyValue}}},
			}},
			{name: "SigV2 CreateBucket with ACL like UpdraftPlus", request: sameAnswerRequest{method: http.MethodPut, path: "/v2-acl-{kind}", auth: sigV2Headers, header: http.Header{"X-Amz-Acl": {"private"}}}},
			{name: "SigV2 multipart with ACL like UpdraftPlus", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "v2-acl-multipart-{kind}"), query: query("uploads", ""), auth: sigV2Headers,
				header: http.Header{"X-Amz-Acl": {"private"}}, captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "v2-acl-multipart-{kind}"), query: query("uploadId", "{uploadId}"), auth: sigV2Headers}},
			}},
			{name: "SigV2 multipart with metadata like Archiware", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "v2-meta-multipart-{kind}"), query: query("uploads", ""), auth: sigV2Headers,
				header: http.Header{"X-Amz-Meta-Mtime": {"1700000000"}}, captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "v2-meta-multipart-{kind}"), query: query("uploadId", "{uploadId}"), auth: sigV2Headers}},
			}},
			{name: "multipart storage class like boto3", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "boto3-class-multipart-{kind}"), query: query("uploads", ""),
				header: http.Header{"X-Amz-Storage-Class": {"STANDARD"}}, captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "boto3-class-multipart-{kind}"), query: query("uploadId", "{uploadId}")}},
			}},
			{name: "multipart with object size like aws-cli", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "cli-size-{kind}"), query: query("uploads", ""), auth: unsignedPayload,
				captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "cli-size-{kind}"), query: query("partNumber", "1", "uploadId", "{uploadId}"), body: hello, auth: unsignedPayload}},
				{request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "cli-size-{kind}"), query: query("uploadId", "{uploadId}"), auth: unsignedPayload,
					header: http.Header{"X-Amz-Mp-Object-Size": {"11"}},
					body:   `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + helloETag + `</ETag></Part></CompleteMultipartUpload>`}, differs: completeCacheControl},
			}},
			withUpload("UploadPart CRC32 unsigned like aws-sdk-ruby", "ruby-part-{kind}", sameAnswerStep{request: part("ruby-part-{kind}", sameAnswerRequest{checksumCRC32: true, auth: unsignedPayload,
				header: http.Header{"X-Amz-Sdk-Checksum-Algorithm": {"CRC32"}}}), differs: answerDifferences{"X-Amz-Checksum-Crc32": {apiGateway: "DUoRhQ=="}}}),
			{name: "GET with Content-MD5 like aws-sdk-js", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"Content-Md5": {emptyMD5}}}},
			{name: "HEAD with Content-MD5 like aws-sdk-js", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), header: http.Header{"Content-Md5": {emptyMD5}}}},
			{name: "GET version range unsigned like aws-sdk-cpp", request: sameAnswerRequest{path: object(versioned, "key"), query: query("versionId", versionIDs[0]), auth: unsignedPayload,
				header: http.Header{"Range": {"bytes=0-3"}}}},
			{name: "GetObjectLockConfiguration unsigned like aws-sdk-cpp", request: sameAnswerRequest{path: "/" + locked, query: query("object-lock", ""), auth: unsignedPayload}},
			{name: "presigned GET range without its unit like ktor-client", request: sameAnswerRequest{path: object(bucket, "meta"), auth: presignedV4URL, header: http.Header{"Range": {"0-0"}}}},
			withUpload("SigV2 X-Amz-Date UploadPart like TntDrive", "tnt-part-{kind}", sameAnswerStep{request: part("tnt-part-{kind}", sameAnswerRequest{auth: sigV2AmzDate})}),
			withUpload("SigV2 X-Amz-Date UploadPartCopy like TntDrive", "tnt-part-copy-{kind}", sameAnswerStep{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "tnt-part-copy-{kind}"),
				query: query("partNumber", "1", "uploadId", "{uploadId}"), auth: sigV2AmzDate, header: http.Header{"X-Amz-Copy-Source": {bucket + "/meta"}, "X-Amz-Copy-Source-Range": {"bytes=0-4"}}}}),
			{name: "multipart CRC64NVME like aws-cli", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "cli-crc64-{kind}"), query: query("uploads", ""), auth: unsignedPayload,
				header: http.Header{"X-Amz-Checksum-Algorithm": {"CRC64NVME"}}, captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "cli-crc64-{kind}"), query: query("uploadId", "{uploadId}"), auth: unsignedPayload}},
			}},

			// Requests with access grants that don't allow them, as backup tools are given grants
			// that can't read or delete.
			{name: "GET with a read-only grant", request: sameAnswerRequest{path: object(bucket, "meta"), grant: readOnlyGrant}},
			{name: "ListObjectsV2 with a read-only grant", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "prefix", "dir/"), grant: readOnlyGrant}, differs: ownerWithoutFetchOwner},
			{name: "PutObject with a read-only grant", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "read-only-{kind}"), body: hello, contentMD5: true, grant: readOnlyGrant}, differs: accessDeniedMessage},
			{name: "DeleteObject with a read-only grant", request: putHello(object(bucket, "read-only-delete-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "read-only-delete-{kind}"), grant: readOnlyGrant}, differs: accessDeniedMessage},
			}},
			{name: "DeleteObjects with a read-only grant", request: putHello(object(bucket, "read-only-many-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPost, path: "/" + bucket, query: query("delete", ""), contentMD5: true, grant: readOnlyGrant,
					body: `<Delete><Object><Key>read-only-many-{kind}</Key></Object></Delete>`}, differs: deniedVersionID},
			}},
			{name: "CopyObject with a read-only grant", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "read-only-copy-{kind}"), grant: readOnlyGrant,
				header: http.Header{"X-Amz-Copy-Source": {bucket + "/meta"}}}, differs: accessDeniedMessage},
			{name: "CreateMultipartUpload with a read-only grant", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "read-only-multipart-{kind}"), query: query("uploads", ""), grant: readOnlyGrant}, differs: accessDeniedMessage},
			{name: "CreateBucket with a read-only grant", request: sameAnswerRequest{method: http.MethodPut, path: "/read-only-{kind}", grant: readOnlyGrant}, differs: accessDeniedMessage},
			{name: "PutObject with an upload-only grant", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "upload-only-{kind}"), body: hello, contentMD5: true, grant: uploadOnlyGrant}},
			{name: "GET with an upload-only grant", request: sameAnswerRequest{path: object(bucket, "meta"), grant: uploadOnlyGrant}, differs: accessDeniedMessage},
			{name: "HEAD with an upload-only grant like Veeam", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), grant: uploadOnlyGrant}},
			{name: "HeadBucket with an upload-only grant", request: sameAnswerRequest{method: http.MethodHead, path: "/" + bucket, grant: uploadOnlyGrant},
				differs: answerDifferences{"X-Amz-Bucket-Region": {apiGateway: "us-east-1"}}},
			{name: "ListObjects with an upload-only grant like aws-sdk-go", request: sameAnswerRequest{path: "/" + bucket, query: query("delimiter", "/", "prefix", "dir/"), grant: uploadOnlyGrant}, differs: accessDeniedMessage},
			{name: "ListObjectsV2 with an upload-only grant", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "delimiter", "/", "prefix", ""), grant: uploadOnlyGrant}, differs: accessDeniedMessage},
			{name: "multipart with an upload-only grant", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "upload-only-multipart-{kind}"), query: query("uploads", ""), grant: uploadOnlyGrant,
				captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "upload-only-multipart-{kind}"), query: query("partNumber", "1", "uploadId", "{uploadId}"), body: hello, grant: uploadOnlyGrant}},
				// Neither lets an upload-only grant complete the upload.
				{request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "upload-only-multipart-{kind}"), query: query("uploadId", "{uploadId}"), grant: uploadOnlyGrant,
					body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + helloETag + `</ETag></Part></CompleteMultipartUpload>`}, differs: accessDeniedMessage.and(completeCacheControl)},
			}},
			{name: "PutObject over an object with a no-delete grant like rclone", request: putHello(object(bucket, "no-delete-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "no-delete-{kind}"), body: hello, contentMD5: true, grant: noDeleteGrant}, differs: accessDeniedMessage},
			}},
			{name: "PutObject new with a no-delete grant", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "no-delete-new-{kind}"), body: hello, contentMD5: true, grant: noDeleteGrant}},
			{name: "DeleteObject with a no-delete grant like Veeam", request: putHello(object(bucket, "no-delete-delete-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "no-delete-delete-{kind}"), grant: noDeleteGrant}, differs: accessDeniedMessage},
			}},
			{name: "DeleteObjects with a no-delete grant", request: putHello(object(bucket, "no-delete-many-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPost, path: "/" + bucket, query: query("delete", ""), contentMD5: true, grant: noDeleteGrant,
					body: `<Delete><Object><Key>no-delete-many-{kind}</Key></Object></Delete>`}, differs: deniedVersionID},
			}},
			{name: "CopyObject over an object with a no-delete grant", request: putHello(object(bucket, "no-delete-copy-{kind}")).request, then: []sameAnswerStep{
				// Unlike PutObject, CopyObject replaces an object without the permission to delete.
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "no-delete-copy-{kind}"), grant: noDeleteGrant, header: http.Header{"X-Amz-Copy-Source": {bucket + "/meta"}}},
					varies: written},
			}},
			// Browsers' CORS requests, through the binary's CORS handling, as the satellite console
			// and web apps send them.
			{name: "CORS preflight for an object like a browser", request: sameAnswerRequest{method: http.MethodOptions, path: object(bucket, "meta"), auth: unsignedRequest, serving: binaryServing,
				header: http.Header{"Origin": {"https://app.example"}, "Access-Control-Request-Method": {"PUT"}, "Access-Control-Request-Headers": {"content-type,x-amz-acl"}}}},
			{name: "CORS preflight for a bucket like the satellite console", request: sameAnswerRequest{method: http.MethodOptions, path: "/" + bucket, query: query("list-type", "2"), auth: unsignedRequest,
				serving: binaryServing, header: http.Header{"Origin": {"https://eu1.storj.io"}, "Access-Control-Request-Method": {"GET"},
					"Access-Control-Request-Headers": {"amz-sdk-invocation-id,amz-sdk-request,authorization,x-amz-content-sha256,x-amz-date,x-amz-user-agent"}}}},
			{name: "CORS preflight for ListBuckets", request: sameAnswerRequest{method: http.MethodOptions, path: "/", auth: unsignedRequest, serving: binaryServing,
				header: http.Header{"Origin": {"https://eu1.storj.io"}, "Access-Control-Request-Method": {"GET"}}}},
			{name: "CORS preflight for a virtual-hosted object", request: sameAnswerRequest{method: http.MethodOptions, path: object(bucket, "meta"), host: bucketHost, auth: unsignedRequest,
				serving: binaryServing, header: http.Header{"Origin": {"https://app.example"}, "Access-Control-Request-Method": {"GET"}}}},
			{name: "CORS GET", request: sameAnswerRequest{path: object(bucket, "meta"), serving: binaryServing, header: http.Header{"Origin": {"https://app.example"}}}},
			{name: "CORS GET range", request: sameAnswerRequest{path: object(bucket, "meta"), serving: binaryServing, header: http.Header{"Origin": {"https://app.example"}, "Range": {"bytes=0-4"}}}},
			{name: "CORS GET missing key", request: sameAnswerRequest{path: object(bucket, "missing"), serving: binaryServing, header: http.Header{"Origin": {"https://app.example"}}}},
			{name: "CORS anonymous GET", request: sameAnswerRequest{path: object(bucket, "meta"), auth: unsignedRequest, serving: binaryServing, header: http.Header{"Origin": {"https://app.example"}}},
				differs: accessDeniedMessage},
			{name: "CORS presigned GET", request: sameAnswerRequest{path: object(bucket, "meta"), auth: presignedV4URL, serving: binaryServing, header: http.Header{"Origin": {"https://app.example"}}}},
			{name: "CORS ListObjectsV2 like the satellite console", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "delimiter", "/", "prefix", "dir/"), serving: binaryServing,
				header: http.Header{"Origin": {"https://eu1.storj.io"}}}, differs: ownerWithoutFetchOwner},
			{name: "CORS GetObjectLegalHold like the satellite console", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("legal-hold", ""), serving: binaryServing,
				header: http.Header{"Origin": {"https://eu1.storj.io"}}}},
			{name: "CORS virtual-hosted HEAD", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), host: bucketHost, serving: binaryServing, header: http.Header{"Origin": {"https://app.example"}}}},
			{name: "CORS presigned PutObject like a browser", request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "cors-presigned-{kind}"), body: hello, auth: presignedV4URL, serving: binaryServing,
				header: http.Header{"Origin": {"https://app.example"}, "Content-Type": {"image/jpeg"}}}},
			{name: "CORS DeleteObjects like a browser", request: putHello(object(bucket, "cors-many-{kind}")).request, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPost, path: "/" + bucket, query: query("delete", ""), contentMD5: true, serving: binaryServing, header: http.Header{"Origin": {"https://app.example"}},
					body: `<Delete><Object><Key>cors-many-{kind}</Key></Object></Delete>`}, differs: answerDifferences{"/DeleteResult/Deleted/VersionId": {binaryGateway: anyValue}}},
			}},
			{name: "GetBucketCors", request: sameAnswerRequest{path: "/" + bucket, query: query("cors", ""), serving: binaryServing}, statuses: map[gatewayKind]int{
				// The gateway binary's minio handlers answer NoSuchCORSConfiguration, but edge answers
				// the rules it applies to every bucket, as the api package does.
				binaryGateway: http.StatusNotFound,
				apiGateway:    http.StatusOK,
			}},
			{name: "PutBucketCors like aws-sdk-js v2", request: sameAnswerRequest{method: http.MethodPut, path: "/" + bucket, query: query("cors", ""), contentMD5: true, auth: unsignedPayload, serving: binaryServing,
				body: `<CORSConfiguration><CORSRule><AllowedMethod>GET</AllowedMethod><AllowedOrigin>*</AllowedOrigin></CORSRule></CORSConfiguration>`}, differs: notSupportedMessage.and(answerDifferences{"/Error/BucketName": {apiGateway: bucket}})},
			{name: "DeleteBucketCors", request: sameAnswerRequest{method: http.MethodDelete, path: "/" + bucket, query: query("cors", ""), serving: binaryServing}, differs: notSupportedMessage.and(answerDifferences{"/Error/BucketName": {apiGateway: bucket}})},
		} {
			t.Run(tc.name, func(t *testing.T) {
				vars := make(map[gatewayKind]map[string]string)
				for kind, address := range addresses {
					vars[kind] = map[string]string{"{kind}": kindTokens[kind], "{address}": address}
				}
				for i, step := range tc.steps() {
					answers := make(map[gatewayKind]sameAnswer)
					for kind := range addresses {
						address := grantAddresses[step.request.grant][kind]
						if step.request.serving == binaryServing {
							address = binaryAddresses[kind]
						}
						answers[kind] = step.request.send(ctx, t, address, credentials, vars[kind])
					}
					if step.statuses != nil {
						for kind, status := range step.statuses {
							require.Equal(t, status, answers[kind].status, "step %d, %s", i+1, kind)
						}
						continue
					}
					for name, want := range step.differs {
						for kind, answer := range answers {
							got := answer.values(name)
							value, answered := want[kind]
							if !answered {
								require.Empty(t, got, "step %d: %s answers %s", i+1, kind, name)
								continue
							}
							require.NotEmpty(t, got, "step %d: %s doesn't answer %s", i+1, kind, name)
							if value == anyValue {
								continue
							}
							for _, v := range got {
								require.Equal(t, value, v, "step %d: %s from %s", i+1, name, kind)
							}
						}
					}
					ignored := append(slices.Collect(maps.Keys(step.differs)), step.varies...)
					require.Equal(t, answers[binaryGateway].without(ignored), answers[apiGateway].without(ignored), "step %d", i+1)
				}
			})
		}
	})
}

// kindTokens name each handler set's own buckets and keys, where requests say {kind}. They aren't
// words that answers otherwise contain, like binary in binary/octet-stream.
var kindTokens = map[gatewayKind]string{binaryGateway: "handlers-minio", apiGateway: "handlers-api"}

// sameAnswerCase is a request, and the requests that follow it, that both handler sets should
// answer the same.
type sameAnswerCase struct {
	name     string
	request  sameAnswerRequest
	differs  answerDifferences
	varies   []string
	statuses map[gatewayKind]int
	then     []sameAnswerStep
}

func (c sameAnswerCase) steps() []sameAnswerStep {
	first := sameAnswerStep{request: c.request, differs: c.differs, varies: c.varies, statuses: c.statuses}
	return append([]sameAnswerStep{first}, c.then...)
}

// sameAnswerStep is a request and what's allowed to differ in the answers to it.
type sameAnswerStep struct {
	request sameAnswerRequest
	// differs are the headers and XML elements that minio's handlers answer differently.
	differs answerDifferences
	// varies are the headers and XML elements that differ because each handler set wrote its
	// own objects, such as their times.
	varies []string
	// statuses are the statuses that the handler sets answer, if they differ. Nothing else about
	// the answers is compared.
	statuses map[gatewayKind]int
}

// answerDifferences maps a header, or an XML element's path without indexes, to what each handler
// set answers for it. A handler set without an entry answers nothing for it, and one with an entry
// answers it, with its entry's value each time unless that's anyValue.
type answerDifferences map[string]map[gatewayKind]string

func (d answerDifferences) and(other answerDifferences) answerDifferences {
	merged := maps.Clone(d)
	maps.Copy(merged, other)
	return merged
}

// anyValue stands for values that change between runs, such as version IDs.
const anyValue = "\x00any value"

// ownerID is the ID of every bucket's and object's owner.
const ownerID = "7b25a206cc747e61355f1af9395c2e1dc93664b7b64838ca859b245e20dead3c"

// sameAnswerAuth is how a sameAnswerRequest is authenticated.
type sameAnswerAuth int

const (
	signedPayload sameAnswerAuth = iota
	unsignedPayload
	// signedChunks sends the body aws-chunked with each chunk signed, as aws-sdk-dotnet does.
	signedChunks
	// unsignedChunksTrailer sends the body aws-chunked with a CRC32 trailer, as aws-sdk-go-v2
	// does with its default checksums.
	unsignedChunksTrailer
	sigV2Headers
	// sigV2AmzDate signs with SigV2 and an X-Amz-Date header in place of Date, as CloudBerry,
	// TntDrive and QNAP's apps do.
	sigV2AmzDate
	presignedV4URL
	// expiredPresignedV4URL presigns a URL that expired an hour ago.
	expiredPresignedV4URL
	// presignedV4URLWithoutSignature presigns a URL and drops its signature, as truncated links do.
	presignedV4URLWithoutSignature
	presignedV2URL
	// postPolicyForm sends the body as a browser POST upload, to the path's bucket and key, signed
	// by a SigV4 policy.
	postPolicyForm
	unsignedRequest
	// signedWithoutPayloadHeader signs with SigV4 without an X-Amz-Content-Sha256 header, as curl
	// 7.88.1's --aws-sigv4 does.
	signedWithoutPayloadHeader
	wrongSecret
	unknownAccessKey
)

// answersDomain is the domain that both handler sets serve virtual-hosted-style requests under.
const answersDomain = "gateway.test"

// gatewayServing is how the handler sets that answer a sameAnswerRequest are served.
type gatewayServing int

const (
	// The zero gatewayServing serves the api package in the test, without the gateway binary.
	_ gatewayServing = iota
	// binaryServing serves both handler sets with the gateway binary, which answers CORS
	// requests.
	binaryServing
)

// accessGrant is what the access grant behind a sameAnswerRequest's credentials allows.
type accessGrant int

const (
	fullGrant accessGrant = iota
	readOnlyGrant
	// uploadOnlyGrant allows only uploads, as backup tools are given.
	uploadOnlyGrant
	// noDeleteGrant allows all but deletes, which overwriting an object also needs.
	noDeleteGrant
)

// requestHost is the Host that a sameAnswerRequest is sent with.
type requestHost int

const (
	// The zero requestHost sends the request to the gateway's address, path-style.
	_ requestHost = iota
	// domainHost sends the request to answersDomain, path-style.
	domainHost
	// bucketHost sends the request to the path's bucket under answersDomain, virtual-hosted-style,
	// as most clients do by default.
	bucketHost
)

// sameAnswerRequest is a request that both handler sets should answer the same. Its path, query
// values, headers and body can name variables, like {kind} or a captured {uploadId}.
type sameAnswerRequest struct {
	method string // GET if empty
	path   string // escaped
	query  url.Values
	header http.Header
	// unsigned are headers added after signing.
	unsigned      http.Header
	body          string
	contentMD5    bool
	checksumCRC32 bool
	// checksumSHA256 sends the body's SHA256 in X-Amz-Checksum-Sha256.
	checksumSHA256 bool
	host           requestHost
	grant          accessGrant
	serving        gatewayServing
	// unknownLength sends an unsignedChunksTrailer body with Transfer-Encoding: chunked instead of
	// Content-Length, as boto3 does.
	unknownLength bool
	auth          sameAnswerAuth
	// captures names variables for values of the answer, by header name or XML path without
	// indexes. Later requests use them, and answers show them as the variable.
	captures map[string]string
}

// send sends the request to the gateway at address with the variables of vars, adds what the
// request captures to vars, and returns the answer with the variables' values as their names.
func (r sameAnswerRequest) send(ctx context.Context, t *testing.T, address string, credentials aws.Credentials, vars map[string]string) sameAnswer {
	expand := func(s string) string {
		for name, value := range vars {
			s = strings.ReplaceAll(s, name, value)
		}
		return s
	}
	method := r.method
	if method == "" {
		method = http.MethodGet
	}
	query := url.Values{}
	for name, values := range r.query {
		for _, value := range values {
			query.Add(name, expand(value))
		}
	}
	body := expand(r.body)
	// The path is escaped, so it names variables escaped too.
	path := r.path
	for name, value := range vars {
		path = strings.ReplaceAll(path, url.PathEscape(name), url.PathEscape(value))
	}
	var host string
	switch r.host {
	case domainHost:
		host = answersDomain
	case bucketHost:
		bucket, rest, _ := strings.Cut(strings.TrimPrefix(path, "/"), "/")
		host, path = bucket+"."+answersDomain, "/"+rest
	}
	target := "http://" + address + expand(path)
	if len(query) > 0 {
		target += "?" + encodeQuery(query)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, strings.NewReader(body))
	require.NoError(t, err)
	if host != "" {
		req.Host = host
	}
	for name, values := range r.header {
		for _, value := range values {
			req.Header.Add(name, expand(value))
		}
	}
	if r.contentMD5 {
		sum := md5.Sum([]byte(body))
		req.Header.Set("Content-Md5", base64.StdEncoding.EncodeToString(sum[:]))
	}
	if r.checksumCRC32 {
		req.Header.Set("X-Amz-Checksum-Crc32", base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, crc32.ChecksumIEEE([]byte(body)))))
	}
	if r.checksumSHA256 {
		sum := sha256.Sum256([]byte(body))
		req.Header.Set("X-Amz-Checksum-Sha256", base64.StdEncoding.EncodeToString(sum[:]))
	}

	switch r.auth {
	case wrongSecret:
		credentials.SecretAccessKey += "x"
	case unknownAccessKey:
		credentials.AccessKeyID += "x"
	case signedChunks, unsignedChunksTrailer:
		// boto3 adds aws-chunked to the object's own encoding. A case that sets an empty
		// Content-Encoding sends none, as aws-sdk-dotnet v3 does.
		encoding := "aws-chunked"
		if own, set := r.header["Content-Encoding"]; set && own[0] == "" {
			encoding = ""
		} else if set {
			encoding = own[0] + "," + encoding
		}
		if encoding == "" {
			req.Header.Del("Content-Encoding")
		} else {
			req.Header.Set("Content-Encoding", encoding)
		}
		req.Header.Set("X-Amz-Decoded-Content-Length", strconv.Itoa(len(body)))
	}
	// S3 signs the path as it's sent, without escaping it again.
	signer := v4.NewSigner(func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true })
	switch r.auth {
	case unsignedRequest:
	case sigV2Headers:
		signV2(req, credentials)
	case sigV2AmzDate:
		req.Header.Set("X-Amz-Date", time.Now().UTC().Format(http.TimeFormat))
		req.Header.Set("Authorization", "AWS "+credentials.AccessKeyID+":"+sigV2Signature(req, "", credentials))
	case signedWithoutPayloadHeader:
		sum := sha256.Sum256([]byte(body))
		require.NoError(t, signer.SignHTTP(ctx, credentials, req, hex.EncodeToString(sum[:]), "s3", "us-east-1", time.Now()))
	case presignedV2URL:
		presignV2(req, credentials)
	case presignedV4URL, expiredPresignedV4URL, presignedV4URLWithoutSignature:
		query := req.URL.Query()
		query.Set("X-Amz-Expires", "3600")
		req.URL.RawQuery = encodeQuery(query)
		signedAt := time.Now()
		if r.auth == expiredPresignedV4URL {
			signedAt = signedAt.Add(-2 * time.Hour)
		}
		signed, header, err := signer.PresignHTTP(ctx, credentials, req, "UNSIGNED-PAYLOAD", "s3", "us-east-1", signedAt)
		require.NoError(t, err)
		req.URL, err = url.Parse(signed)
		require.NoError(t, err)
		for name, values := range header {
			if name != "Host" {
				req.Header[name] = values
			}
		}
		if r.auth == presignedV4URLWithoutSignature {
			query := req.URL.Query()
			query.Del("X-Amz-Signature")
			req.URL.RawQuery = encodeQuery(query)
		}
	case postPolicyForm:
		signPostPolicyForm(t, req, body, credentials)
	case signedChunks:
		const payload = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
		req.Header.Set("X-Amz-Content-Sha256", payload)
		// The chunks' signatures are as long as each other, so the length is known before them.
		setBody(req, signChunks([]byte(body), strings.Repeat("0", 64), "", credentials))
		require.NoError(t, signer.SignHTTP(ctx, credentials, req, payload, "s3", "us-east-1", time.Now()))
		seed := req.Header.Get("Authorization")
		seed = seed[strings.LastIndex(seed, "Signature=")+len("Signature="):]
		setBody(req, signChunks([]byte(body), seed, req.Header.Get("X-Amz-Date"), credentials))
	case unsignedChunksTrailer:
		const payload = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
		req.Header.Set("X-Amz-Content-Sha256", payload)
		req.Header.Set("X-Amz-Trailer", "x-amz-checksum-crc32")
		checksum := base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, crc32.ChecksumIEEE([]byte(body))))
		setBody(req, fmt.Sprintf("%x\r\n%s\r\n0\r\nx-amz-checksum-crc32:%s\r\n\r\n", len(body), body, checksum))
		if r.unknownLength {
			// The signer would otherwise sign a Content-Length that isn't sent.
			req.ContentLength = -1
		}
		require.NoError(t, signer.SignHTTP(ctx, credentials, req, payload, "s3", "us-east-1", time.Now()))
	default:
		payload := "UNSIGNED-PAYLOAD"
		if r.auth != unsignedPayload {
			sum := sha256.Sum256([]byte(body))
			payload = hex.EncodeToString(sum[:])
		}
		req.Header.Set("X-Amz-Content-Sha256", payload)
		require.NoError(t, signer.SignHTTP(ctx, credentials, req, payload, "s3", "us-east-1", time.Now()))
	}

	for name, values := range r.unsigned {
		req.Header[http.CanonicalHeaderKey(name)] = values
	}

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	respBody, err := io.ReadAll(resp.Body)
	require.NoError(t, errs.Combine(err, resp.Body.Close()))
	elements, isXML := xmlElements(respBody)

	for name, source := range r.captures {
		var value string
		if strings.HasPrefix(source, "/") {
			for path, text := range elements {
				if xmlIndexes.ReplaceAllString(path, "") == source {
					value = text
				}
			}
		} else {
			value = resp.Header.Get(source)
		}
		require.NotEmpty(t, value, "%s from %s: %s", name, source, respBody)
		vars[name] = value
	}

	// Values are named longest first, so that a value inside another doesn't split it.
	names := slices.SortedFunc(maps.Keys(vars), func(a, b string) int { return len(vars[b]) - len(vars[a]) })
	name := func(s string) string {
		for _, n := range names {
			if vars[n] != "" {
				s = strings.ReplaceAll(s, vars[n], n)
			}
		}
		return s
	}
	answer := sameAnswer{status: resp.StatusCode, header: make(map[string]string)}
	for header, values := range resp.Header {
		if !ignoredAnswerHeaders[header] {
			answer.header[header] = name(strings.Join(values, ", "))
		}
	}
	if isXML {
		answer.xml = make(map[string]string, len(elements))
		for path, text := range elements {
			answer.xml[path] = name(text)
		}
	} else {
		answer.body = name(string(respBody))
	}
	return answer
}

// setBody replaces the body of req.
func setBody(req *http.Request, body string) {
	req.Body = io.NopCloser(strings.NewReader(body))
	req.ContentLength = int64(len(body))
}

// signChunks returns data aws-chunked in one chunk and the final one, each signed after the one
// before it, starting from the request's signature, seed.
func signChunks(data []byte, seed, amzDate string, credentials aws.Credentials) string {
	date, _, _ := strings.Cut(amzDate, "T")
	scope := date + "/us-east-1/s3/aws4_request"
	key := sigV4SigningKey(date, credentials)
	emptyHash := sha256.Sum256(nil)

	var body strings.Builder
	previous := seed
	for _, chunk := range [][]byte{data, nil} {
		chunkHash := sha256.Sum256(chunk)
		signature := hex.EncodeToString(hmacSHA256(key, "AWS4-HMAC-SHA256-PAYLOAD\n"+amzDate+"\n"+scope+"\n"+previous+"\n"+
			hex.EncodeToString(emptyHash[:])+"\n"+hex.EncodeToString(chunkHash[:])))
		if amzDate == "" {
			// The body's length doesn't depend on the signatures.
			signature = seed
		}
		fmt.Fprintf(&body, "%x;chunk-signature=%s\r\n%s\r\n", len(chunk), signature, chunk)
		previous = signature
	}
	return body.String()
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

// sigV4SigningKey returns the SigV4 key that signs requests in us-east-1 on date, as YYYYMMDD.
func sigV4SigningKey(date string, credentials aws.Credentials) []byte {
	return hmacSHA256(hmacSHA256(hmacSHA256(hmacSHA256([]byte("AWS4"+credentials.SecretAccessKey), date), "us-east-1"), "s3"), "aws4_request")
}

// signPostPolicyForm makes req a browser POST upload of body to the bucket and key of its path, with
// a SigV4 policy that allows only them.
func signPostPolicyForm(t *testing.T, req *http.Request, body string, credentials aws.Credentials) {
	bucket, key, _ := strings.Cut(strings.TrimPrefix(req.URL.Path, "/"), "/")
	now := time.Now().UTC()
	fields := map[string]string{
		"key":              key,
		"x-amz-algorithm":  "AWS4-HMAC-SHA256",
		"x-amz-credential": credentials.AccessKeyID + "/" + now.Format("20060102") + "/us-east-1/s3/aws4_request",
		"x-amz-date":       now.Format("20060102T150405Z"),
	}
	conditions := []any{map[string]string{"bucket": bucket}}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		conditions = append(conditions, map[string]string{name: fields[name]})
	}
	policy, err := json.Marshal(map[string]any{"expiration": now.Add(time.Hour).Format("2006-01-02T15:04:05.000Z"), "conditions": conditions})
	require.NoError(t, err)
	fields["policy"] = base64.StdEncoding.EncodeToString(policy)
	fields["x-amz-signature"] = hex.EncodeToString(hmacSHA256(sigV4SigningKey(now.Format("20060102"), credentials), fields["policy"]))

	var form bytes.Buffer
	mw := multipart.NewWriter(&form)
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		require.NoError(t, mw.WriteField(name, fields[name]))
	}
	file, err := mw.CreateFormFile("file", key[strings.LastIndex(key, "/")+1:])
	require.NoError(t, err)
	_, err = file.Write([]byte(body))
	require.NoError(t, err)
	require.NoError(t, mw.Close())

	req.URL.Path, req.URL.RawPath = "/"+bucket, ""
	setBody(req, form.String())
	req.Header.Set("Content-Type", mw.FormDataContentType())
}

// encodeQuery encodes a query with spaces as %20, as S3 signs them, rather than +.
func encodeQuery(query url.Values) string {
	return strings.ReplaceAll(query.Encode(), "+", "%20")
}

// signV2 signs req with a SigV2 Authorization header.
func signV2(req *http.Request, credentials aws.Credentials) {
	req.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
	signature := sigV2Signature(req, req.Header.Get("Date"), credentials)
	req.Header.Set("Authorization", "AWS "+credentials.AccessKeyID+":"+signature)
}

// presignV2 signs req with SigV2 query parameters.
func presignV2(req *http.Request, credentials aws.Credentials) {
	expires := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
	signature := sigV2Signature(req, expires, credentials)
	query := req.URL.Query()
	query.Set("AWSAccessKeyId", credentials.AccessKeyID)
	query.Set("Expires", expires)
	query.Set("Signature", signature)
	req.URL.RawQuery = encodeQuery(query)
}

// sigV2Subresources are the query parameters that SigV2 signs.
var sigV2Subresources = map[string]bool{
	"acl": true, "delete": true, "lifecycle": true, "location": true, "notification": true, "object-lock": true,
	"partNumber": true, "policy": true, "retention": true, "legal-hold": true, "tagging": true, "uploadId": true,
	"uploads": true, "versionId": true, "versioning": true, "versions": true, "website": true,
	"response-cache-control": true, "response-content-disposition": true, "response-content-encoding": true,
	"response-content-language": true, "response-content-type": true, "response-expires": true,
}

func sigV2Signature(req *http.Request, date string, credentials aws.Credentials) string {
	var amzHeaders []string
	for name, values := range req.Header {
		if name := strings.ToLower(name); strings.HasPrefix(name, "x-amz-") {
			amzHeaders = append(amzHeaders, name+":"+strings.Join(values, ",")+"\n")
		}
	}
	slices.Sort(amzHeaders)

	resource := req.URL.EscapedPath()
	// SigV2 signs the bucket of a virtual-hosted-style request as if it were in the path.
	if bucket, ok := strings.CutSuffix(req.Host, "."+answersDomain); ok {
		resource = "/" + bucket + resource
	}
	var subresources []string
	for name, values := range req.URL.Query() {
		if !sigV2Subresources[name] {
			continue
		}
		if values[0] == "" {
			subresources = append(subresources, name)
		} else {
			subresources = append(subresources, name+"="+values[0])
		}
	}
	if len(subresources) > 0 {
		slices.Sort(subresources)
		resource += "?" + strings.Join(subresources, "&")
	}

	mac := hmac.New(sha1.New, []byte(credentials.SecretAccessKey))
	mac.Write([]byte(req.Method + "\n" + req.Header.Get("Content-Md5") + "\n" + req.Header.Get("Content-Type") + "\n" + date + "\n" +
		strings.Join(amzHeaders, "") + resource))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

// ignoredAnswerHeaders are the headers that differ in every answer.
var ignoredAnswerHeaders = map[string]bool{
	"Date":             true,
	"X-Amz-Request-Id": true,
	"X-Amz-Id-2":       true,
	// The bodies are compared instead.
	"Content-Length": true,
	// minio's handlers add these to every answer, where S3 doesn't. Current browsers ignore
	// X-Xss-Protection, and block-all-mixed-content, minio's policy, is deprecated.
	"Content-Security-Policy": true,
	"Vary":                    true,
	"X-Xss-Protection":        true,
}

// sameAnswer is a handler set's answer, with an XML body as its elements.
type sameAnswer struct {
	status int
	header map[string]string
	xml    map[string]string // by path, with an index for each element
	body   string
}

// values returns what the answer has for a header, or an XML element's path without indexes.
func (a sameAnswer) values(name string) []string {
	if !strings.HasPrefix(name, "/") {
		if value, ok := a.header[name]; ok {
			return []string{value}
		}
		return nil
	}
	var values []string
	for path, text := range a.xml {
		if xmlIndexes.ReplaceAllString(path, "") == name {
			values = append(values, text)
		}
	}
	return values
}

// without returns the answer without the headers and XML elements named in differs, whose XML
// paths are without indexes.
func (a sameAnswer) without(differs []string) sameAnswer {
	out := sameAnswer{status: a.status, header: maps.Clone(a.header), xml: maps.Clone(a.xml), body: a.body}
	for _, name := range differs {
		if strings.HasPrefix(name, "/") {
			maps.DeleteFunc(out.xml, func(path, _ string) bool { return xmlIndexes.ReplaceAllString(path, "") == name })
		} else {
			delete(out.header, name)
		}
	}
	return out
}

var xmlIndexes = regexp.MustCompile(`\[\d+\]`)

// xmlElements returns the text of each element of an XML document by its path. Each element in
// the path has its index among the siblings of the same name, so that the order of elements
// with different names doesn't matter, but the order of a list's elements does. Request IDs are
// left out, since they differ in every answer.
func xmlElements(body []byte) (map[string]string, bool) {
	decoder := xml.NewDecoder(bytes.NewReader(body))
	elements := make(map[string]string)
	type level struct {
		path   string
		counts map[string]int
		text   strings.Builder
		leaf   bool
	}
	stack := []*level{{counts: make(map[string]int)}}
	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			return elements, len(stack) == 1 && len(elements) > 0
		}
		if err != nil {
			return nil, false
		}
		switch token := token.(type) {
		case xml.StartElement:
			parent := stack[len(stack)-1]
			parent.leaf = false
			name := token.Name.Local
			path := fmt.Sprintf("%s/%s[%d]", parent.path, name, parent.counts[name])
			parent.counts[name]++
			stack = append(stack, &level{path: path, counts: make(map[string]int), leaf: true})
		case xml.CharData:
			stack[len(stack)-1].text.Write(token)
		case xml.EndElement:
			current := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if current.leaf && token.Name.Local != "RequestId" && token.Name.Local != "HostId" {
				elements[current.path] = current.text.String()
			}
		}
	}
}
