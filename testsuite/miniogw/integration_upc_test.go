// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package miniogw_test

import (
	"bytes"
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"

	"storj.io/common/memory"
	"storj.io/common/testcontext"
	"storj.io/common/testrand"
	"storj.io/storj/private/testplanet"
)

// TestUploadPartCopy checks UploadPartCopy through the S3 API.
func TestUploadPartCopy(t *testing.T) {
	runIntegrationTest(t, testplanet.Config{
		// The first part needs the minimum part size, which makes a remote segment.
		SatelliteCount: 1, StorageNodeCount: 1, UplinkCount: 1,
	}, func(ctx *testcontext.Context, t *testing.T, planet *testplanet.Planet, gw *testGateway) {
		client := gw.client(t)
		bucket := testrand.BucketName()
		require.NoError(t, createBucket(ctx, client, bucket, false, false))

		data := testrand.Bytes(5 * memory.MiB)
		_, err := putObject(ctx, client, bucket, "source", bytes.NewReader(data))
		require.NoError(t, err)

		created, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: new(bucket), Key: new("copy")})
		require.NoError(t, err)

		copyPart := func(partNumber int32, source, sourceRange string) (*s3.UploadPartCopyOutput, error) {
			input := s3.UploadPartCopyInput{
				Bucket:     new(bucket),
				Key:        new("copy"),
				UploadId:   created.UploadId,
				PartNumber: new(partNumber),
				CopySource: new(copySource(bucket, source, "")),
			}
			if sourceRange != "" {
				input.CopySourceRange = new(sourceRange)
			}
			return client.UploadPartCopy(ctx, &input)
		}

		var completed []types.CompletedPart
		for i, part := range []struct {
			sourceRange string
			data        []byte
		}{
			{data: data},
			{sourceRange: "bytes=100-199", data: data[100:200]},
		} {
			partNumber := int32(i + 1)
			out, err := copyPart(partNumber, "source", part.sourceRange)
			require.NoError(t, err)
			require.Equal(t, quotedMD5(part.data), aws.ToString(out.CopyPartResult.ETag))
			completed = append(completed, types.CompletedPart{
				ETag:              out.CopyPartResult.ETag,
				PartNumber:        new(partNumber),
				ChecksumCRC32:     out.CopyPartResult.ChecksumCRC32,
				ChecksumCRC64NVME: out.CopyPartResult.ChecksumCRC64NVME,
			})
		}

		_, err = copyPart(3, "missing", "")
		requireS3Error(t, err, http.StatusNotFound, "NoSuchKey")

		_, err = client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
			Bucket:          new(bucket),
			Key:             new("copy"),
			UploadId:        created.UploadId,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
		})
		require.NoError(t, err)

		got, err := getObjectData(ctx, client, bucket, "copy", "")
		require.NoError(t, err)
		require.Equal(t, append(bytes.Clone(data), data[100:200]...), got)
	}, withUploadPartCopy)
}
