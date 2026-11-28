// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package minioobjectlayer_test

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	miniogo "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"storj.io/common/testcontext"
	"storj.io/gateway/api/apierr"
	"storj.io/gateway/api/objectlayer"
	"storj.io/gateway/miniogw/minioobjectlayer"
	minio "storj.io/minio/cmd"
	objectlock "storj.io/minio/pkg/bucket/object/lock"
	"storj.io/minio/pkg/bucket/versioning"
	"storj.io/minio/pkg/event"
	"storj.io/minio/pkg/hash"
)

type fakeLayer struct {
	minioobjectlayer.ObjectLayer

	info    objectlayer.ObjectInfo
	data    string
	srcInfo objectlayer.ObjectInfo
	opts    objectlayer.ObjectOptions
	cleanup int

	// err is returned by DeleteBucket and DeleteObjects.
	err error
	// put is what PutObject read, and putMD5 the MD5 that its reader computed.
	put, putMD5 string
	// events is the notification configuration that SetBucketNotificationConfig got, and that
	// GetBucketNotificationConfig returns.
	events *objectlayer.EventConfig
}

func (f *fakeLayer) DeleteBucket(ctx context.Context, bucket string, forceDelete bool) error {
	return f.err
}

func (f *fakeLayer) DeleteObjects(ctx context.Context, bucket string, objects []objectlayer.ObjectToDelete, opts objectlayer.ObjectOptions) ([]objectlayer.DeletedObject, []objectlayer.DeleteObjectsError, error) {
	return nil, []objectlayer.DeleteObjectsError{{ObjectName: objects[0].ObjectName, Error: f.err}}, nil
}

func (f *fakeLayer) SetBucketNotificationConfig(ctx context.Context, bucket string, config *objectlayer.EventConfig) error {
	f.events = config
	return nil
}

func (f *fakeLayer) GetBucketNotificationConfig(ctx context.Context, bucket string) (*objectlayer.EventConfig, error) {
	return f.events, nil
}

func (f *fakeLayer) GetObjectInfo(ctx context.Context, bucket, object string, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
	return f.info, nil
}

func (f *fakeLayer) GetObjectNInfo(ctx context.Context, bucket, object string, rs *objectlayer.HTTPRangeSpec, h http.Header, lockType objectlayer.LockType, opts objectlayer.ObjectOptions) (*objectlayer.GetObjectReader, error) {
	return objectlayer.NewGetObjectReader(strings.NewReader(f.data), f.info, opts, func() { f.cleanup++ })
}

func (f *fakeLayer) CopyObject(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject string, srcInfo objectlayer.ObjectInfo, srcOpts, dstOpts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
	f.srcInfo = srcInfo
	return srcInfo, nil
}

func (f *fakeLayer) PutObject(ctx context.Context, bucket, object string, data *objectlayer.PutObjReader, opts objectlayer.ObjectOptions) (objectlayer.ObjectInfo, error) {
	f.opts = opts
	if data != nil {
		put, err := io.ReadAll(data)
		if err != nil {
			return objectlayer.ObjectInfo{}, err
		}
		f.put = string(put)
		if f.putMD5, err = data.MD5HexString(); err != nil {
			return objectlayer.ObjectInfo{}, err
		}
	}
	return objectlayer.ObjectInfo{}, nil
}

func fullObjectInfo(t *testing.T) objectlayer.ObjectInfo {
	info := objectlayer.ObjectInfo{
		Bucket:          "bucket",
		Name:            "object",
		ModTime:         time.Unix(1, 0),
		Size:            2,
		ETag:            "etag",
		VersionID:       "version",
		IsLatest:        true,
		DeleteMarker:    true,
		ContentType:     "text/plain",
		ContentEncoding: "gzip",
		Expires:         time.Unix(3, 0),
		StorageClass:    "STANDARD",
		UserDefined:     map[string]string{"key": "value"},
		UserTags:        "tag=value",
		Checksum:        objectlayer.Checksum{Algorithm: objectlayer.ChecksumAlgorithmCRC32, Value: "DUoRhQ=="},
		PartsCount:      2,
		Parts:           []objectlayer.ObjectPart{{PartNumber: 1, Size: 1}},
		PartsTruncated:  true,
	}
	// Every field must be checked, so a new one has to be added here.
	v := reflect.ValueOf(info)
	for i := range v.NumField() {
		require.False(t, v.Field(i).IsZero(), "ObjectInfo.%s isn't set", v.Type().Field(i).Name)
	}
	return info
}

func TestObjectInfoRoundTrip(t *testing.T) {
	ctx := testcontext.New(t)

	info := fullObjectInfo(t)
	fake := &fakeLayer{info: info}
	layer := minioobjectlayer.New(fake)

	minioInfo, err := layer.GetObjectInfo(ctx, "bucket", "object", minio.ObjectOptions{})
	require.NoError(t, err)

	copied, err := layer.CopyObject(ctx, "bucket", "object", "bucket", "copy", minioInfo, minio.ObjectOptions{}, minio.ObjectOptions{})
	require.NoError(t, err)
	assert.Equal(t, minioInfo, copied)

	// minio's ObjectInfo can't carry the checksum or the parts.
	info.Checksum = objectlayer.Checksum{}
	info.PartsCount, info.Parts, info.PartsTruncated = 0, nil, false
	assert.Equal(t, info, fake.srcInfo)
}

func TestObjectOptions(t *testing.T) {
	ctx := testcontext.New(t)

	fake := &fakeLayer{}
	retainUntil := time.Unix(2, 0)
	minioLegalHold := objectlock.LegalHoldOn
	var opts minio.ObjectOptions
	opts.VersionID = "version"
	opts.PostPolicy.Expiration = time.Unix(1, 0)
	opts.PostPolicy.Conditions.Items = []minio.PostPolicyCondition{{Operator: "eq", Key: "$key", Value: "object"}}
	opts.PostPolicy.Conditions.ContentLengthRange = minio.ContentLengthRange{Min: 1, Max: 2, Valid: true}
	opts.Retention = &objectlock.ObjectRetention{Mode: objectlock.RetCompliance, RetainUntilDate: objectlock.RetentionDate{Time: retainUntil}}
	opts.BypassGovernanceRetention = true
	opts.LegalHold = &minioLegalHold
	opts.IfNoneMatch = []string{"*"}
	opts.UserDefined = map[string]string{"key": "value"}
	opts.PartNumber = 3
	opts.Quiet = true

	_, err := minioobjectlayer.New(fake).PutObject(ctx, "bucket", "object", nil, opts)
	require.NoError(t, err)

	legalHold := objectlayer.LegalHoldOn
	assert.Equal(t, objectlayer.ObjectOptions{
		VersionID: "version",
		PostPolicy: objectlayer.PostPolicyForm{
			Expiration: time.Unix(1, 0),
			Conditions: objectlayer.PostPolicyConditions{
				Items:              []objectlayer.PostPolicyCondition{{Operator: "eq", Key: "$key", Value: "object"}},
				ContentLengthRange: objectlayer.ContentLengthRange{Min: 1, Max: 2, Valid: true},
			},
		},
		Retention:                 &objectlayer.ObjectRetention{Mode: objectlayer.RetentionCompliance, RetainUntilDate: retainUntil},
		BypassGovernanceRetention: true,
		LegalHold:                 &legalHold,
		IfNoneMatch:               []string{"*"},
		UserDefined:               map[string]string{"key": "value"},
		Quiet:                     true,
	}, fake.opts)
}

func TestGetObjectNInfo(t *testing.T) {
	ctx := testcontext.New(t)

	t.Run("precondition failed", func(t *testing.T) {
		fake := &fakeLayer{info: fullObjectInfo(t), data: "data"}
		var checked minio.ObjectInfo
		opts := minio.ObjectOptions{CheckPrecondFn: func(info minio.ObjectInfo) bool {
			checked = info
			return true
		}}

		_, err := minioobjectlayer.New(fake).GetObjectNInfo(ctx, "bucket", "object", nil, nil, 0, opts)
		require.ErrorIs(t, err, minio.PreConditionFailed{})
		assert.Equal(t, "etag", checked.ETag)
		assert.Equal(t, 1, fake.cleanup)
	})

	t.Run("read", func(t *testing.T) {
		fake := &fakeLayer{info: fullObjectInfo(t), data: "data"}
		opts := minio.ObjectOptions{CheckPrecondFn: func(minio.ObjectInfo) bool { return false }}

		reader, err := minioobjectlayer.New(fake).GetObjectNInfo(ctx, "bucket", "object", nil, nil, 0, opts)
		require.NoError(t, err)
		assert.Equal(t, "etag", reader.ObjInfo.ETag)

		data, err := io.ReadAll(reader)
		require.NoError(t, err)
		assert.Equal(t, "data", string(data))

		require.NoError(t, reader.Close())
		require.NoError(t, reader.Close())
		assert.Equal(t, 1, fake.cleanup)
	})
}

func TestErrors(t *testing.T) {
	ctx := testcontext.New(t)

	unknown := errors.New("unknown")
	for _, tt := range []struct {
		err  error
		want error
	}{
		{objectlayer.BucketNameInvalid{Bucket: "b"}, minio.BucketNameInvalid{Bucket: "b"}},
		{objectlayer.BucketNotFound{Bucket: "b"}, minio.BucketNotFound{Bucket: "b"}},
		{objectlayer.BucketAlreadyExists{Bucket: "b"}, minio.BucketAlreadyExists{Bucket: "b"}},
		{objectlayer.BucketNotEmpty{Bucket: "b"}, minio.BucketNotEmpty{Bucket: "b"}},
		{objectlayer.BucketTaggingNotFound{Bucket: "b"}, minio.BucketTaggingNotFound{Bucket: "b"}},
		{objectlayer.BucketObjectLockConfigNotFound{Bucket: "b"}, minio.BucketObjectLockConfigNotFound{Bucket: "b"}},
		{objectlayer.ObjectNameInvalid{Bucket: "b", Object: "o"}, minio.ObjectNameInvalid{Bucket: "b", Object: "o"}},
		{objectlayer.ObjectNameTooLong{Bucket: "b", Object: "o"}, minio.ObjectNameTooLong{Bucket: "b", Object: "o"}},
		{objectlayer.ObjectNotFound{Bucket: "b", Object: "o"}, minio.ObjectNotFound{Bucket: "b", Object: "o"}},
		{objectlayer.VersionNotFound{Bucket: "b", Object: "o", VersionID: "v"}, minio.VersionNotFound{Bucket: "b", Object: "o", VersionID: "v"}},
		{objectlayer.ObjectTooSmall{}, minio.ObjectTooSmall{}},
		{objectlayer.ObjectTooLarge{}, minio.ObjectTooLarge{}},
		{objectlayer.InvalidArgument{Bucket: "b", Err: unknown}, minio.InvalidArgument{Bucket: "b", Err: unknown}},
		{objectlayer.IncompleteBody{Err: unknown}, minio.IncompleteBody{Err: unknown}},
		{objectlayer.MethodNotAllowed{Bucket: "b", Object: "o"}, minio.MethodNotAllowed{Bucket: "b", Object: "o"}},
		{objectlayer.PrefixAccessDenied{Bucket: "b", Object: "o"}, minio.PrefixAccessDenied{Bucket: "b", Object: "o"}},
		{objectlayer.InvalidUploadID{UploadID: "u"}, minio.InvalidUploadID{UploadID: "u"}},
		{objectlayer.InvalidPart{PartNumber: 1, GotETag: "e"}, minio.InvalidPart{PartNumber: 1, GotETag: "e"}},
		{objectlayer.PartTooSmall{PartNumber: 1}, minio.PartTooSmall{PartNumber: 1}},
		{objectlayer.InvalidRange{OffsetBegin: 1, ResourceSize: 2}, minio.InvalidRange{OffsetBegin: 1, ResourceSize: 2}},
		{objectlayer.NotImplemented{Message: "m"}, minio.NotImplemented{Message: "m"}},
		{objectlayer.OperationTimedOut{}, minio.OperationTimedOut{}},
		{objectlayer.PreConditionFailed{}, minio.PreConditionFailed{}},
		{
			apierr.Response{Code: "AccessDenied", Description: "Access Denied", HTTPStatusCode: http.StatusForbidden},
			miniogo.ErrorResponse{Code: "AccessDenied", Message: "Access Denied", StatusCode: http.StatusForbidden},
		},
		{
			apierr.CodeTooManyTags,
			miniogo.ErrorResponse{Code: "BadRequest", Message: "Tags cannot be more than 50", StatusCode: http.StatusBadRequest},
		},
		// Other errors, such as ones that implement minio.APIErrorProvider, are returned as they
		// are.
		{apierr.Code(-1), apierr.Code(-1)},
		{unknown, unknown},
		{nil, nil},
	} {
		layer := minioobjectlayer.New(&fakeLayer{err: tt.err})
		require.Equal(t, tt.want, layer.DeleteBucket(ctx, "b", false), "%T", tt.err)

		_, errs, err := layer.DeleteObjects(ctx, "b", []minio.ObjectToDelete{{ObjectName: "o"}}, minio.ObjectOptions{})
		require.NoError(t, err)
		require.Equal(t, tt.want, errs[0].Error, "%T", tt.err)
	}
}

func TestPutObjReader(t *testing.T) {
	ctx := testcontext.New(t)

	r, err := hash.NewDefaultReader(strings.NewReader("data"), 4, "", "", 4)
	require.NoError(t, err)
	fake := &fakeLayer{}
	_, err = minioobjectlayer.New(fake).PutObject(ctx, "bucket", "object", minio.NewPutObjReader(r), minio.ObjectOptions{})
	require.NoError(t, err)

	sum := md5.Sum([]byte("data"))
	require.Equal(t, "data", fake.put)
	require.Equal(t, hex.EncodeToString(sum[:]), fake.putMD5)
}

func TestNotificationConfig(t *testing.T) {
	ctx := testcontext.New(t)

	minioConfig := &event.Config{}
	var topic event.Topic
	topic.ID = "id"
	topic.ARN = event.ARN{AccountID: "project", ResourceID: "topic"}
	topic.Events = []event.Name{event.ObjectCreatedPut}
	topic.Filter = event.S3Key{RuleList: event.FilterRuleList{Rules: []event.FilterRule{{Name: "prefix", Value: "p/"}}}}
	minioConfig.TopicList = []event.Topic{topic}

	fake := &fakeLayer{}
	layer := minioobjectlayer.New(fake)
	require.NoError(t, layer.SetBucketNotificationConfig(ctx, "bucket", minioConfig))
	require.Equal(t, &objectlayer.EventConfig{TopicList: []objectlayer.EventTopic{{
		ID:     "id",
		Filter: objectlayer.EventFilter{Rules: []objectlayer.EventFilterRule{{Name: "prefix", Value: "p/"}}},
		Events: []objectlayer.EventName{"s3:ObjectCreated:Put"},
		ARN:    objectlayer.EventARN{AccountID: "project", ResourceID: "topic"},
	}}}, fake.events)

	got, err := layer.GetBucketNotificationConfig(ctx, "bucket")
	require.NoError(t, err)
	require.Equal(t, minioConfig, got)

	// An event name that the satellite doesn't accept is answered like minio's parser answers an
	// unknown one.
	fake.events = nil
	minioConfig.TopicList[0].Events = []event.Name{event.ObjectAccessedGet}
	err = layer.SetBucketNotificationConfig(ctx, "bucket", minioConfig)
	require.Equal(t, &event.ErrInvalidEventName{Name: "s3:ObjectAccessed:Get"}, err)
	require.Nil(t, fake.events)
	require.Equal(t, "A specified event is not supported for notifications.", minio.ToAPIError(ctx, err).Description)
}

// TestObjectLockRuleWithoutRetention checks that a Rule without a DefaultRetention, which minio's
// parser accepts, is refused before the layer is called, like S3 refuses it.
func TestObjectLockRuleWithoutRetention(t *testing.T) {
	ctx := testcontext.New(t)

	config, err := objectlock.ParseObjectLockConfig(strings.NewReader(
		`<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule></Rule></ObjectLockConfiguration>`))
	require.NoError(t, err)
	// fakeLayer doesn't implement SetObjectLockConfig, so calling it panics.
	err = minioobjectlayer.New(&fakeLayer{}).SetObjectLockConfig(ctx, "bucket", config)
	require.ErrorIs(t, err, objectlock.ErrMalformedXML)
}

// TestXMLLikeMinio checks that the api package encodes the configurations that it gets from the
// object layer like minio's handlers do.
func TestXMLLikeMinio(t *testing.T) {
	encode := func(v any) string {
		data, err := xml.Marshal(v)
		require.NoError(t, err)
		return string(data)
	}
	const xmlns = "http://s3.amazonaws.com/doc/2006-03-01/"

	var topic event.Topic
	topic.ID = "id"
	topic.ARN = event.ARN{AccountID: "project", ResourceID: "topic"}
	topic.Events = []event.Name{event.ObjectCreatedPut, event.ObjectRemovedAll}
	topic.Filter = event.S3Key{RuleList: event.FilterRuleList{Rules: []event.FilterRule{{Name: "prefix", Value: "p/"}, {Name: "suffix", Value: ".jpg"}}}}
	var unfiltered event.Topic
	unfiltered.ARN = event.ARN{ResourceID: "@log"}
	unfiltered.Events = []event.Name{event.ObjectCreatedAll}
	require.Equal(t,
		encode(&event.Config{XMLNS: xmlns, TopicList: []event.Topic{topic, unfiltered}}),
		encode(&objectlayer.EventConfig{XMLNS: xmlns, TopicList: []objectlayer.EventTopic{{
			ID:     "id",
			Filter: objectlayer.EventFilter{Rules: []objectlayer.EventFilterRule{{Name: "prefix", Value: "p/"}, {Name: "suffix", Value: ".jpg"}}},
			Events: []objectlayer.EventName{"s3:ObjectCreated:Put", "s3:ObjectRemoved:*"},
			ARN:    objectlayer.EventARN{AccountID: "project", ResourceID: "topic"},
		}, {
			Events: []objectlayer.EventName{"s3:ObjectCreated:*"},
			ARN:    objectlayer.EventARN{ResourceID: "@log"},
		}}}))
	require.Equal(t, encode(&event.Config{XMLNS: xmlns}), encode(&objectlayer.EventConfig{XMLNS: xmlns}))

	days := int32(3)
	minioLock := &objectlock.Config{XMLNS: xmlns, ObjectLockEnabled: "Enabled"}
	minioLock.Rule = &struct {
		DefaultRetention objectlock.DefaultRetention `xml:"DefaultRetention"`
	}{objectlock.DefaultRetention{Mode: objectlock.RetGovernance, Days: &days}}
	require.Equal(t, encode(minioLock), encode(&objectlayer.ObjectLockConfig{
		XMLNS:             xmlns,
		ObjectLockEnabled: "Enabled",
		Rule:              &objectlayer.ObjectLockRule{DefaultRetention: objectlayer.DefaultRetention{Mode: objectlayer.RetentionGovernance, Days: &days}},
	}))
	require.Equal(t, encode(&objectlock.Config{XMLNS: xmlns, ObjectLockEnabled: "Enabled"}),
		encode(&objectlayer.ObjectLockConfig{XMLNS: xmlns, ObjectLockEnabled: "Enabled"}))

	require.Equal(t, encode(&objectlock.ObjectLegalHold{XMLNS: xmlns, Status: objectlock.LegalHoldOn}),
		encode(&objectlayer.ObjectLegalHold{XMLNS: xmlns, Status: objectlayer.LegalHoldOn}))

	for _, status := range []versioning.State{"", versioning.Enabled, versioning.Suspended} {
		require.Equal(t, encode(&versioning.Versioning{XMLNS: xmlns, Status: status}),
			encode(&objectlayer.Versioning{XMLNS: xmlns, Status: objectlayer.VersioningState(status)}))
	}
}
