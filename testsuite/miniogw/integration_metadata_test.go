// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package miniogw_test

import (
	"bytes"
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"

	"storj.io/common/testcontext"
	"storj.io/common/testrand"
	"storj.io/storj/private/testplanet"
)

// TestMetadata checks that each way to upload an object stores its standard headers, user metadata,
// tags and storage class.
func TestMetadata(t *testing.T) {
	runIntegrationTest(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 0, UplinkCount: 1,
	}, func(ctx *testcontext.Context, t *testing.T, planet *testplanet.Planet, gw *testGateway) {
		client := gw.client(t)
		bucket := testrand.BucketName()
		require.NoError(t, createBucket(ctx, client, bucket, false, false))

		writeMetadataObjects(ctx, t, client, bucket, "")
		for _, operation := range metadataOperations {
			require.Equal(t, wantMetadata(operation, gw.kind, gw.kind), readMetadata(ctx, t, client, bucket, operation), operation)
		}
	})
}

// storedMetadata is what a gateway answers about an object's metadata, tags and storage class.
type storedMetadata struct {
	ContentType, CacheControl, ContentDisposition, ContentEncoding, ContentLanguage, Expires string
	Metadata                                                                                 map[string]string
	TagCount                                                                                 int32
	Tags                                                                                     map[string]string
	ListedStorageClass                                                                       types.ObjectStorageClass
}

// metadataOperations are the ways that writeMetadataObjects uploads an object.
var metadataOperations = []string{"put", "multipart", "copy", "presigned", "post"}

var metadataExpires = time.Date(2026, time.October, 21, 7, 28, 0, 0, time.UTC)

// writeMetadataObjects uploads an object with the same metadata through each of metadataOperations,
// to the operation's name followed by suffix.
func writeMetadataObjects(ctx context.Context, t *testing.T, client *s3.Client, bucket, suffix string) {
	putInput := func(key string) *s3.PutObjectInput {
		return &s3.PutObjectInput{
			Bucket:             aws.String(bucket),
			Key:                aws.String(key),
			ContentType:        aws.String("text/plain; charset=utf-8"),
			CacheControl:       aws.String("max-age=60"),
			ContentDisposition: aws.String(`attachment; filename="a b.txt"`),
			ContentEncoding:    aws.String("identity"),
			ContentLanguage:    aws.String("en-NZ"),
			Expires:            &metadataExpires,
			Metadata:           map[string]string{"Foo": "bar", "mixed-Case": "Value"},
			Tagging:            aws.String("project=x&team=y%20z"),
			StorageClass:       types.StorageClassStandard,
		}
	}

	input := putInput("put" + suffix)
	input.Body = bytes.NewReader([]byte("hello"))
	_, err := client.PutObject(ctx, input)
	require.NoError(t, err)

	_, err = putObjectMultipart(ctx, client, &s3.CreateMultipartUploadInput{
		Bucket:             aws.String(bucket),
		Key:                aws.String("multipart" + suffix),
		ContentType:        aws.String("text/plain; charset=utf-8"),
		CacheControl:       aws.String("max-age=60"),
		ContentDisposition: aws.String(`attachment; filename="a b.txt"`),
		ContentEncoding:    aws.String("identity"),
		ContentLanguage:    aws.String("en-NZ"),
		Expires:            &metadataExpires,
		Metadata:           map[string]string{"Foo": "bar", "mixed-Case": "Value"},
		Tagging:            aws.String("project=x&team=y%20z"),
		StorageClass:       types.StorageClassStandard,
	}, []byte("hello"))
	require.NoError(t, err)

	_, err = copyObject(ctx, client, bucket, "put"+suffix, "", bucket, "copy"+suffix)
	require.NoError(t, err)

	presigner := s3.NewPresignClient(client)
	presigned, err := presigner.PresignPutObject(ctx, putInput("presigned"+suffix))
	require.NoError(t, err)
	resp := sendPresigned(ctx, t, sdkPresigned(presigned), []byte("hello"))
	require.Equal(t, http.StatusOK, resp.status, string(resp.body))

	postFields := map[string]string{
		"Content-Type":          "text/plain; charset=utf-8",
		"Cache-Control":         "max-age=60",
		"Content-Disposition":   `attachment; filename="a b.txt"`,
		"Content-Encoding":      "identity",
		"Content-Language":      "en-NZ",
		"Expires":               metadataExpires.Format(http.TimeFormat),
		"x-amz-meta-Foo":        "bar",
		"x-amz-meta-mixed-Case": "Value",
		"tagging":               "<Tagging><TagSet><Tag><Key>project</Key><Value>x</Value></Tag><Tag><Key>team</Key><Value>y z</Value></Tag></TagSet></Tagging>",
		"x-amz-storage-class":   string(types.StorageClassStandard),
	}
	var conditions []any
	for name, value := range postFields {
		conditions = append(conditions, map[string]string{name: value})
	}
	form, err := presigner.PresignPostObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("post" + suffix)},
		func(o *s3.PresignPostOptions) { o.Conditions = conditions })
	require.NoError(t, err)
	resp = postObject(ctx, t, form, postFields, "hello.txt", []byte("hello"))
	require.Equal(t, http.StatusNoContent, resp.status, string(resp.body))
}

// readMetadata returns what client answers about the metadata of key.
func readMetadata(ctx context.Context, t *testing.T, client *s3.Client, bucket, key string) storedMetadata {
	got, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	require.NoError(t, err, key)
	require.NoError(t, got.Body.Close())
	tagging, err := client.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	require.NoError(t, err, key)
	list, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(key)})
	require.NoError(t, err, key)
	require.Len(t, list.Contents, 1, key)

	tags := make(map[string]string)
	for _, tag := range tagging.TagSet {
		tags[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
	}
	return storedMetadata{
		ContentType:        aws.ToString(got.ContentType),
		CacheControl:       aws.ToString(got.CacheControl),
		ContentDisposition: aws.ToString(got.ContentDisposition),
		ContentEncoding:    aws.ToString(got.ContentEncoding),
		ContentLanguage:    aws.ToString(got.ContentLanguage),
		Expires:            aws.ToString(got.ExpiresString),
		Metadata:           got.Metadata,
		TagCount:           aws.ToInt32(got.TagCount),
		Tags:               tags,
		ListedStorageClass: list.Contents[0].StorageClass,
	}
}

// wantMetadata returns what the reader handler set answers about the metadata of an object that
// operation uploaded through the writer handler set.
func wantMetadata(operation string, writer, reader gatewayKind) storedMetadata {
	want := storedMetadata{
		ContentType:        "text/plain; charset=utf-8",
		CacheControl:       "max-age=60",
		ContentDisposition: `attachment; filename="a b.txt"`,
		ContentEncoding:    "identity",
		ContentLanguage:    "en-NZ",
		Expires:            "Wed, 21 Oct 2026 07:28:00 GMT",
		Metadata:           map[string]string{"foo": "bar", "mixed-case": "Value"},
		TagCount:           2,
		Tags:               map[string]string{"project": "x", "team": "y z"},
		ListedStorageClass: types.ObjectStorageClassStandard,
	}
	// minio's handlers never report the tag count, although GetObjectTagging reads the tags.
	if reader == binaryGateway {
		want.TagCount = 0
	}
	// minio's handlers drop a POST upload's tagging field.
	if operation == "post" && writer == binaryGateway {
		want.TagCount, want.Tags = 0, map[string]string{}
	}
	return want
}
