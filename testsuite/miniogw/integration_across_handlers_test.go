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
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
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
