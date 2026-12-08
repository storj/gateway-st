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
	"encoding/xml"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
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
	testplanet.Run(t, planetConfig, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		access := planet.Uplinks[0].Access[planet.Satellites[0].ID()]
		credentials := aws.Credentials{AccessKeyID: base58.Encode(testrand.BytesInt(20)), SecretAccessKey: base58.Encode(testrand.BytesInt(20))}
		gateways, closeGateways := newTestGateways(t, ctx, planet)
		defer closeGateways()
		addresses := make(map[gatewayKind]string)
		for kind, gw := range gateways {
			addresses[kind] = gw.serveWith(t, access, credentials.AccessKeyID, credentials.SecretAccessKey)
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
		partElements := answerDifferences{
			// minio's handlers answer 10000 as the default limit, where S3 answers 1000, and display
			// names, which the api package leaves out because they only repeat the owner's ID.
			// Clients page by IsTruncated and the part number marker, and no production listing
			// without a limit came near 1000 parts.
			"/ListPartsResult/MaxParts":              {binaryGateway: "10000", apiGateway: "1000"},
			"/ListPartsResult/Initiator/DisplayName": {binaryGateway: ownerID},
			"/ListPartsResult/Owner/DisplayName":     {binaryGateway: ownerID},
		}
		aclElements := answerDifferences{
			// minio's handlers answer the policy as plain text, without the owner's ID. The api
			// package answers it like S3, as XML with the owner, which is what SDKs parse.
			"Content-Type":                  {binaryGateway: "text/plain; charset=utf-8", apiGateway: "application/xml"},
			"Accept-Ranges":                 {apiGateway: "bytes"},
			"/AccessControlPolicy/Owner/ID": {binaryGateway: "", apiGateway: ownerID},
			"/AccessControlPolicy/AccessControlList/Grant/Grantee/ID": {apiGateway: ownerID},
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
			{name: "GetBucketTagging without tags", request: sameAnswerRequest{path: "/" + bucket, query: query("tagging", "")}},
			{name: "GetBucketOwnershipControls", request: sameAnswerRequest{path: "/" + bucket, query: query("ownershipControls", "")}, differs: answerDifferences{
				// Neither supports it, and they word that differently.
				"/Error/Message":    {binaryGateway: "A header you provided implies functionality that is not implemented", apiGateway: "The specified operation is not supported."},
				"/Error/BucketName": {apiGateway: "plain"},
			}},
			{name: "ListObjectsV2 with optional attributes", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2", "max-keys", "1000", "prefix", "dir/"), header: http.Header{"X-Amz-Optional-Object-Attributes": {"RestoreStatus"}}}, differs: ownerWithoutFetchOwner},
			{name: "ListObjectVersions like boto3", request: sameAnswerRequest{path: "/" + versioned, query: query("versions", "", "encoding-type", "url", "max-keys", "2", "key-marker", "key", "version-id-marker", versionIDs[2])}, differs: versionElements},
			{name: "ListMultipartUploads with delimiter", request: sameAnswerRequest{path: "/" + bucket, query: query("uploads", "", "delimiter", "/", "prefix", "dir/")}, differs: uploadLimit},
			{name: "GET If-None-Match and If-Modified-Since", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"If-None-Match": {helloETag}, "If-Modified-Since": {"Mon, 01 Jan 2024 00:00:00 GMT"}}}},
			{name: "HEAD like aws-sdk-java", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), header: http.Header{"Content-Type": {"application/octet-stream"}}}},
			{name: "GET like aws-sdk-cpp", request: sameAnswerRequest{path: object(bucket, "meta"), header: http.Header{"Content-Type": {"application/xml"}, "X-Amz-Api-Version": {"2006-03-01"}, "Range": {"bytes=0-4"}}}},
			{name: "GetObjectACL", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("acl", "")}, differs: aclElements},
			{name: "GetBucketACL", request: sameAnswerRequest{path: "/" + bucket, query: query("acl", "")}, differs: aclElements},
			{name: "ListMultipartUploads", request: sameAnswerRequest{path: "/" + bucket, query: query("uploads", "")}, differs: uploadLimit},
			{name: "GetObjectLockConfiguration", request: sameAnswerRequest{path: "/" + locked, query: query("object-lock", "")}},
			{name: "GetObjectLockConfiguration without lock", request: sameAnswerRequest{path: "/" + bucket, query: query("object-lock", "")}},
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
			{name: "SigV2 HEAD", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), auth: sigV2Headers}},
			{name: "SigV2 GET", request: sameAnswerRequest{path: object(bucket, "meta"), auth: sigV2Headers}},
			{name: "SigV2 ListObjects", request: sameAnswerRequest{path: "/" + bucket, query: query("delimiter", "/", "prefix", "dir/"), auth: sigV2Headers}},
			{name: "SigV2 ListObjectsV2", request: sameAnswerRequest{path: "/" + bucket, query: query("list-type", "2"), auth: sigV2Headers}, differs: ownerWithoutFetchOwner},
			{name: "SigV2 ListBuckets", request: sameAnswerRequest{path: "/", auth: sigV2Headers}},
			{name: "SigV2 HEAD like Iperius", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), auth: sigV2Headers, header: http.Header{"X-Amz-S3-Version": {"2006-03-01"}}}},
			{name: "SigV2 GetObjectACL like Transmit", request: sameAnswerRequest{path: object(bucket, "meta"), query: query("acl", ""), auth: sigV2Headers}, differs: aclElements},
			{name: "SigV2 ListObjects like Mountain Duck", request: sameAnswerRequest{path: "/" + bucket, query: query("delimiter", "/", "encoding-type", "url", "max-keys", "1000", "prefix", ""), auth: sigV2Headers}},
			{name: "SigV2 ListMultipartUploads like Mountain Duck", request: sameAnswerRequest{path: "/" + bucket, query: query("uploads", "", "delimiter", "/", "prefix", ""), auth: sigV2Headers}, differs: uploadLimit},
			{name: "SigV2 HeadBucket", request: sameAnswerRequest{method: http.MethodHead, path: "/" + bucket, auth: sigV2Headers}, differs: answerDifferences{"X-Amz-Bucket-Region": {apiGateway: "us-east-1"}}},
			{name: "SigV2 X-Amz-Date ListObjects like CloudBerry", request: sameAnswerRequest{path: "/" + bucket, query: query("marker", "dir/one", "max-keys", "1000", "prefix", "dir/"), auth: sigV2AmzDate}},
			{name: "SigV2 X-Amz-Date HEAD like TntDrive", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "meta"), auth: sigV2AmzDate}},
			{name: "SigV2 X-Amz-Date HEAD missing key", request: sameAnswerRequest{method: http.MethodHead, path: object(bucket, "missing"), auth: sigV2AmzDate}},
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
				then: []sameAnswerStep{{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "once-{kind}"), body: hello, contentMD5: true, header: http.Header{"If-None-Match": {"*"}}}, differs: answerDifferences{
					// S3 names the condition that failed, in an added element.
					"/Error/Condition": {apiGateway: "If-None-Match"},
				}}}},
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
					body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + helloETag + `</ETag></Part></CompleteMultipartUpload>`}, differs: answerDifferences{
					// minio's handlers answer Cache-Control: no-cache, which S3 and the api package
					// leave out. It only kept proxies from buffering the answer.
					"Cache-Control": {binaryGateway: "no-cache"},
				}},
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
					body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + helloETag + `</ETag><ChecksumSHA256>` + base64.StdEncoding.EncodeToString(helloSHA256[:]) + `</ChecksumSHA256></Part></CompleteMultipartUpload>`}, differs: answerDifferences{
					// minio's handlers answer Cache-Control: no-cache, which S3 and the api package
					// leave out. It only kept proxies from buffering the answer.
					"Cache-Control": {binaryGateway: "no-cache"},
				}},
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

			{name: "multipart like aws-cli", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "multipart-{kind}"), query: query("uploads", ""), header: http.Header{
				"Content-Type": {"text/plain"}, "X-Amz-Meta-Mtime": {"1700000000"}, "X-Amz-Acl": {"private"},
			}, captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodPut, path: object(bucket, "multipart-{kind}"), query: query("partNumber", "1", "uploadId", "{uploadId}"), body: hello, contentMD5: true,
					header: http.Header{"Expect": {"100-continue"}}}},
				{request: sameAnswerRequest{path: "/" + bucket, query: query("uploads", "", "prefix", "multipart-{kind}")}, differs: uploadElements, varies: []string{"/ListMultipartUploadsResult/Upload/Initiated"}},
				{request: sameAnswerRequest{path: object(bucket, "multipart-{kind}"), query: query("uploadId", "{uploadId}")}, differs: partElements, varies: written},
				{request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "multipart-{kind}"), query: query("uploadId", "{uploadId}"), contentMD5: true, header: http.Header{"Content-Type": {"application/xml"}},
					body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + helloETag + `</ETag></Part></CompleteMultipartUpload>`}, differs: answerDifferences{
					// minio's handlers answer Cache-Control: no-cache, which S3 and the api package
					// leave out. It only kept proxies from buffering the answer.
					"Cache-Control": {binaryGateway: "no-cache"},
				}},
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
				}, body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + helloETag + `</ETag><ChecksumCRC32>DUoRhQ==</ChecksumCRC32></Part></CompleteMultipartUpload>`}, differs: answerDifferences{
					// minio's handlers answer Cache-Control: no-cache, which S3 and the api package
					// leave out. It only kept proxies from buffering the answer.
					"Cache-Control": {binaryGateway: "no-cache"},
				}},
				head(object(bucket, "checksums-{kind}")),
			}},
			{name: "multipart aborted", request: sameAnswerRequest{method: http.MethodPost, path: object(bucket, "aborted-{kind}"), query: query("uploads", ""),
				captures: map[string]string{"{uploadId}": "/InitiateMultipartUploadResult/UploadId"}}, then: []sameAnswerStep{
				{request: sameAnswerRequest{method: http.MethodDelete, path: object(bucket, "aborted-{kind}"), query: query("uploadId", "{uploadId}", "x-id", "AbortMultipartUpload")}},
				{request: sameAnswerRequest{path: object(bucket, "aborted-{kind}"), query: query("uploadId", "{uploadId}")}, differs: partElements},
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
		} {
			t.Run(tc.name, func(t *testing.T) {
				vars := make(map[gatewayKind]map[string]string)
				for kind, address := range addresses {
					vars[kind] = map[string]string{"{kind}": kindTokens[kind], "{address}": address}
				}
				for i, step := range tc.steps() {
					answers := make(map[gatewayKind]sameAnswer)
					for kind, address := range addresses {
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
	presignedV2URL
	unsignedRequest
	// signedWithoutPayloadHeader signs with SigV4 without an X-Amz-Content-Sha256 header, as curl
	// 7.88.1's --aws-sigv4 does.
	signedWithoutPayloadHeader
	wrongSecret
	unknownAccessKey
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
	target := "http://" + address + expand(path)
	if len(query) > 0 {
		target += "?" + encodeQuery(query)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, strings.NewReader(body))
	require.NoError(t, err)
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

	switch r.auth {
	case wrongSecret:
		credentials.SecretAccessKey += "x"
	case unknownAccessKey:
		credentials.AccessKeyID += "x"
	case signedChunks, unsignedChunksTrailer:
		req.Header.Set("Content-Encoding", "aws-chunked")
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
	case presignedV4URL:
		query := req.URL.Query()
		query.Set("X-Amz-Expires", "3600")
		req.URL.RawQuery = encodeQuery(query)
		signed, header, err := signer.PresignHTTP(ctx, credentials, req, "UNSIGNED-PAYLOAD", "s3", "us-east-1", time.Now())
		require.NoError(t, err)
		req.URL, err = url.Parse(signed)
		require.NoError(t, err)
		for name, values := range header {
			if name != "Host" {
				req.Header[name] = values
			}
		}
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
	hmacSHA256 := func(key []byte, data string) []byte {
		mac := hmac.New(sha256.New, key)
		mac.Write([]byte(data))
		return mac.Sum(nil)
	}
	key := hmacSHA256(hmacSHA256(hmacSHA256(hmacSHA256([]byte("AWS4"+credentials.SecretAccessKey), date), "us-east-1"), "s3"), "aws4_request")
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
