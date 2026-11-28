// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

// Package minioobjectlayer adapts an api/objectlayer.ObjectLayer to minio's cmd.ObjectLayer, so
// that minio's handlers can serve requests with it.
package minioobjectlayer

import (
	"context"
	"net/http"

	"github.com/amwolff/awsig"
	miniogo "github.com/minio/minio-go/v7"

	"storj.io/gateway/api/apierr"
	"storj.io/gateway/api/objectlayer"
	minio "storj.io/minio/cmd"
	objectlock "storj.io/minio/pkg/bucket/object/lock"
	"storj.io/minio/pkg/bucket/versioning"
	"storj.io/minio/pkg/event"
	"storj.io/minio/pkg/hash"
	"storj.io/minio/pkg/tags"
)

// ObjectLayer is an objectlayer.ObjectLayer with the methods that only minio's handlers call.
type ObjectLayer interface {
	objectlayer.ObjectLayer

	Shutdown(ctx context.Context) error
	StorageInfo(ctx context.Context) (minio.StorageInfo, []error)
	IsNotificationSupported() bool
	IsTaggingSupported() bool
	GetObjectTags(ctx context.Context, bucket, object string, opts objectlayer.ObjectOptions) (*tags.Tags, error)
}

// New returns a minio cmd.ObjectLayer that serves requests with layer. What minio's types can't
// carry is dropped. The layer's errors are returned as minio's, which its handlers know.
func New(layer ObjectLayer) minio.ObjectLayer {
	return &adapter{layer: layer}
}

type adapter struct {
	minio.GatewayUnsupported

	layer ObjectLayer
}

func (a *adapter) Shutdown(ctx context.Context) error {
	return ToMinioError(a.layer.Shutdown(ctx))
}

func (a *adapter) StorageInfo(ctx context.Context) (minio.StorageInfo, []error) {
	return a.layer.StorageInfo(ctx)
}

func (a *adapter) IsNotificationSupported() bool { return a.layer.IsNotificationSupported() }

func (a *adapter) IsTaggingSupported() bool { return a.layer.IsTaggingSupported() }

func (a *adapter) MakeBucketWithLocation(ctx context.Context, bucket string, opts minio.BucketOptions) error {
	return ToMinioError(a.layer.MakeBucketWithLocation(ctx, bucket, objectlayer.BucketOptions{
		Location:    opts.Location,
		LockEnabled: opts.LockEnabled,
	}))
}

func (a *adapter) GetBucketInfo(ctx context.Context, bucket string) (minio.BucketInfo, error) {
	info, err := a.layer.GetBucketInfo(ctx, bucket)
	return minio.BucketInfo(info), ToMinioError(err)
}

func (a *adapter) ListBuckets(ctx context.Context) ([]minio.BucketInfo, error) {
	infos, err := a.layer.ListBuckets(ctx)
	var minioInfos []minio.BucketInfo
	if infos != nil {
		minioInfos = make([]minio.BucketInfo, len(infos))
	}
	for i, info := range infos {
		minioInfos[i] = minio.BucketInfo(info)
	}
	return minioInfos, ToMinioError(err)
}

func (a *adapter) DeleteBucket(ctx context.Context, bucket string, forceDelete bool) error {
	return ToMinioError(a.layer.DeleteBucket(ctx, bucket, forceDelete))
}

func (a *adapter) ListObjects(ctx context.Context, bucket, prefix, marker, delimiter string, maxKeys int) (minio.ListObjectsInfo, error) {
	info, err := a.layer.ListObjects(ctx, bucket, prefix, marker, delimiter, maxKeys)
	return minio.ListObjectsInfo{
		IsTruncated: info.IsTruncated,
		NextMarker:  info.NextMarker,
		Objects:     toMinioObjectInfos(info.Objects),
		Prefixes:    info.Prefixes,
	}, ToMinioError(err)
}

func (a *adapter) ListObjectsV2(ctx context.Context, bucket, prefix, continuationToken, delimiter string, maxKeys int, fetchOwner bool, startAfter string) (minio.ListObjectsV2Info, error) {
	info, err := a.layer.ListObjectsV2(ctx, bucket, prefix, continuationToken, delimiter, maxKeys, fetchOwner, startAfter)
	return minio.ListObjectsV2Info{
		IsTruncated:           info.IsTruncated,
		ContinuationToken:     info.ContinuationToken,
		NextContinuationToken: info.NextContinuationToken,
		Objects:               toMinioObjectInfos(info.Objects),
		Prefixes:              info.Prefixes,
	}, ToMinioError(err)
}

func (a *adapter) ListObjectVersions(ctx context.Context, bucket, prefix, marker, versionMarker, delimiter string, maxKeys int) (minio.ListObjectVersionsInfo, error) {
	info, err := a.layer.ListObjectVersions(ctx, bucket, prefix, marker, versionMarker, delimiter, maxKeys)
	return minio.ListObjectVersionsInfo{
		IsTruncated:         info.IsTruncated,
		NextMarker:          info.NextMarker,
		NextVersionIDMarker: info.NextVersionIDMarker,
		Objects:             toMinioObjectInfos(info.Objects),
		Prefixes:            info.Prefixes,
	}, ToMinioError(err)
}

func (a *adapter) SetBucketVersioning(ctx context.Context, bucket string, v *versioning.Versioning) error {
	var config *objectlayer.Versioning
	if v != nil {
		config = &objectlayer.Versioning{XMLNS: v.XMLNS, Status: objectlayer.VersioningState(v.Status)}
	}
	return ToMinioError(a.layer.SetBucketVersioning(ctx, bucket, config))
}

func (a *adapter) GetBucketVersioning(ctx context.Context, bucket string) (*versioning.Versioning, error) {
	config, err := a.layer.GetBucketVersioning(ctx, bucket)
	if config == nil {
		return nil, ToMinioError(err)
	}
	return &versioning.Versioning{XMLNS: config.XMLNS, Status: versioning.State(config.Status)}, ToMinioError(err)
}

func (a *adapter) GetBucketTagging(ctx context.Context, bucket string) (*tags.Tags, error) {
	t, err := a.layer.GetBucketTagging(ctx, bucket)
	if err != nil {
		return nil, ToMinioError(err)
	}
	if len(t) == 0 {
		return nil, nil
	}
	// Like minio's handlers, the tags are validated as they're read.
	return tags.MapToBucketTags(t)
}

func (a *adapter) SetBucketTagging(ctx context.Context, bucket string, t *tags.Tags) error {
	var bucketTags objectlayer.Tags
	if t != nil {
		bucketTags = t.ToMap()
	}
	return ToMinioError(a.layer.SetBucketTagging(ctx, bucket, bucketTags))
}

func (a *adapter) GetObjectLockConfig(ctx context.Context, bucket string) (*objectlock.Config, error) {
	config, err := a.layer.GetObjectLockConfig(ctx, bucket)
	if config == nil {
		return nil, ToMinioError(err)
	}
	minioConfig := objectlock.Config{XMLNS: config.XMLNS, ObjectLockEnabled: config.ObjectLockEnabled}
	if rule := config.Rule; rule != nil {
		minioConfig.Rule = &struct {
			DefaultRetention objectlock.DefaultRetention `xml:"DefaultRetention"`
		}{objectlock.DefaultRetention{
			Mode:  objectlock.RetMode(rule.DefaultRetention.Mode),
			Days:  rule.DefaultRetention.Days,
			Years: rule.DefaultRetention.Years,
		}}
	}
	return &minioConfig, ToMinioError(err)
}

func (a *adapter) SetObjectLockConfig(ctx context.Context, bucket string, config *objectlock.Config) error {
	var layerConfig *objectlayer.ObjectLockConfig
	if config != nil {
		layerConfig = &objectlayer.ObjectLockConfig{XMLNS: config.XMLNS, ObjectLockEnabled: config.ObjectLockEnabled}
		if rule := config.Rule; rule != nil {
			// minio's parser only checks a DefaultRetention that is present, and S3 refuses a Rule
			// without one.
			if rule.DefaultRetention.Mode == "" {
				return objectlock.ErrMalformedXML
			}
			layerConfig.Rule = &objectlayer.ObjectLockRule{DefaultRetention: objectlayer.DefaultRetention{
				Mode:  objectlayer.RetentionMode(rule.DefaultRetention.Mode),
				Days:  rule.DefaultRetention.Days,
				Years: rule.DefaultRetention.Years,
			}}
		}
	}
	return ToMinioError(a.layer.SetObjectLockConfig(ctx, bucket, layerConfig))
}

func (a *adapter) GetBucketNotificationConfig(ctx context.Context, bucket string) (*event.Config, error) {
	config, err := a.layer.GetBucketNotificationConfig(ctx, bucket)
	if err != nil || config == nil {
		return nil, ToMinioError(err)
	}
	minioConfig := event.Config{XMLNS: config.XMLNS}
	for _, queue := range config.QueueList {
		var q event.Queue
		if q.ID, q.Filter, q.Events, err = toMinioTarget(queue.ID, queue.Filter, queue.Events); err != nil {
			return nil, err
		}
		q.ARN = event.ARN{AccountID: queue.ARN.AccountID, ResourceID: queue.ARN.ResourceID}
		minioConfig.QueueList = append(minioConfig.QueueList, q)
	}
	for _, topic := range config.TopicList {
		var t event.Topic
		if t.ID, t.Filter, t.Events, err = toMinioTarget(topic.ID, topic.Filter, topic.Events); err != nil {
			return nil, err
		}
		t.ARN = event.ARN{AccountID: topic.ARN.AccountID, ResourceID: topic.ARN.ResourceID}
		minioConfig.TopicList = append(minioConfig.TopicList, t)
	}
	return &minioConfig, nil
}

func toMinioTarget(id string, filter objectlayer.EventFilter, events []objectlayer.EventName) (string, event.S3Key, []event.Name, error) {
	var rules []event.FilterRule
	for _, rule := range filter.Rules {
		rules = append(rules, event.FilterRule{Name: rule.Name, Value: rule.Value})
	}
	var names []event.Name
	for _, e := range events {
		name, err := event.ParseName(string(e))
		if err != nil {
			return "", event.S3Key{}, nil, err
		}
		names = append(names, name)
	}
	return id, event.S3Key{RuleList: event.FilterRuleList{Rules: rules}}, names, nil
}

func (a *adapter) SetBucketNotificationConfig(ctx context.Context, bucket string, config *event.Config) error {
	var layerConfig *objectlayer.EventConfig
	if config != nil {
		// minio's parser accepts event names that the satellite doesn't. Like the api package, they
		// are refused before the layer is called, with the error that minio answers as
		// EventNotification.
		for _, queue := range config.QueueList {
			if err := checkEventNames(queue.Events); err != nil {
				return err
			}
		}
		for _, topic := range config.TopicList {
			if err := checkEventNames(topic.Events); err != nil {
				return err
			}
		}
		// minio's parser refuses Lambda functions, so only queues and topics are converted.
		layerConfig = &objectlayer.EventConfig{XMLNS: config.XMLNS}
		for _, queue := range config.QueueList {
			layerConfig.QueueList = append(layerConfig.QueueList, objectlayer.EventQueue{
				ID:     queue.ID,
				Filter: fromMinioFilter(queue.Filter),
				Events: fromMinioEventNames(queue.Events),
				ARN:    objectlayer.EventARN{AccountID: queue.ARN.AccountID, ResourceID: queue.ARN.ResourceID},
			})
		}
		for _, topic := range config.TopicList {
			layerConfig.TopicList = append(layerConfig.TopicList, objectlayer.EventTopic{
				ID:     topic.ID,
				Filter: fromMinioFilter(topic.Filter),
				Events: fromMinioEventNames(topic.Events),
				ARN:    objectlayer.EventARN{AccountID: topic.ARN.AccountID, ResourceID: topic.ARN.ResourceID},
			})
		}
	}
	return ToMinioError(a.layer.SetBucketNotificationConfig(ctx, bucket, layerConfig))
}

// checkEventNames returns minio's error for the first name that isn't an objectlayer.EventName.
func checkEventNames(names []event.Name) error {
	for _, name := range names {
		if !objectlayer.EventName(name.String()).Valid() {
			return &event.ErrInvalidEventName{Name: name.String()}
		}
	}
	return nil
}

func fromMinioFilter(filter event.S3Key) objectlayer.EventFilter {
	var rules []objectlayer.EventFilterRule
	for _, rule := range filter.RuleList.Rules {
		rules = append(rules, objectlayer.EventFilterRule{Name: rule.Name, Value: rule.Value})
	}
	return objectlayer.EventFilter{Rules: rules}
}

func fromMinioEventNames(names []event.Name) []objectlayer.EventName {
	var result []objectlayer.EventName
	for _, name := range names {
		result = append(result, objectlayer.EventName(name.String()))
	}
	return result
}

func (a *adapter) GetObjectNInfo(ctx context.Context, bucket, object string, rs *minio.HTTPRangeSpec, h http.Header, lockType minio.LockType, opts minio.ObjectOptions) (*minio.GetObjectReader, error) {
	var rangeSpec *objectlayer.HTTPRangeSpec
	if rs != nil {
		rangeSpec = &objectlayer.HTTPRangeSpec{IsSuffixLength: rs.IsSuffixLength, Start: rs.Start, End: rs.End}
	}
	reader, err := a.layer.GetObjectNInfo(ctx, bucket, object, rangeSpec, h, objectlayer.LockType(lockType), fromMinioObjectOptions(opts))
	if err != nil {
		return nil, ToMinioError(err)
	}
	// The layer has already checked the preconditions.
	return minio.NewGetObjectReaderFromReader(reader, toMinioObjectInfo(reader.ObjInfo), minio.ObjectOptions{}, func() { _ = reader.Close() })
}

func (a *adapter) GetObjectInfo(ctx context.Context, bucket, object string, opts minio.ObjectOptions) (minio.ObjectInfo, error) {
	info, err := a.layer.GetObjectInfo(ctx, bucket, object, fromMinioObjectOptions(opts))
	return toMinioObjectInfo(info), ToMinioError(err)
}

func (a *adapter) PutObject(ctx context.Context, bucket, object string, data *minio.PutObjReader, opts minio.ObjectOptions) (minio.ObjectInfo, error) {
	info, err := a.layer.PutObject(ctx, bucket, object, fromMinioPutObjReader(data), fromMinioObjectOptions(opts))
	return toMinioObjectInfo(info), ToMinioError(err)
}

func (a *adapter) CopyObject(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject string, srcInfo minio.ObjectInfo, srcOpts, dstOpts minio.ObjectOptions) (minio.ObjectInfo, error) {
	info, err := a.layer.CopyObject(ctx, srcBucket, srcObject, dstBucket, dstObject, fromMinioObjectInfo(srcInfo), fromMinioObjectOptions(srcOpts), fromMinioObjectOptions(dstOpts))
	return toMinioObjectInfo(info), ToMinioError(err)
}

func (a *adapter) DeleteObject(ctx context.Context, bucket, object string, opts minio.ObjectOptions) (minio.ObjectInfo, error) {
	info, err := a.layer.DeleteObject(ctx, bucket, object, fromMinioObjectOptions(opts))
	return toMinioObjectInfo(info), ToMinioError(err)
}

func (a *adapter) DeleteObjects(ctx context.Context, bucket string, objects []minio.ObjectToDelete, opts minio.ObjectOptions) ([]minio.DeletedObject, []minio.DeleteObjectsError, error) {
	var toDelete []objectlayer.ObjectToDelete
	if objects != nil {
		toDelete = make([]objectlayer.ObjectToDelete, len(objects))
	}
	for i, object := range objects {
		toDelete[i] = objectlayer.ObjectToDelete{ObjectName: object.ObjectName, VersionID: object.VersionID}
	}

	deleted, errs, err := a.layer.DeleteObjects(ctx, bucket, toDelete, fromMinioObjectOptions(opts))

	var minioDeleted []minio.DeletedObject
	if deleted != nil {
		minioDeleted = make([]minio.DeletedObject, len(deleted))
	}
	for i, object := range deleted {
		minioDeleted[i] = minio.DeletedObject{
			DeleteMarker:          object.DeleteMarker,
			DeleteMarkerVersionID: object.DeleteMarkerVersionID,
			ObjectName:            object.ObjectName,
			VersionID:             object.VersionID,
		}
	}
	var minioErrs []minio.DeleteObjectsError
	if errs != nil {
		minioErrs = make([]minio.DeleteObjectsError, len(errs))
	}
	for i, e := range errs {
		minioErrs[i] = minio.DeleteObjectsError{ObjectName: e.ObjectName, VersionID: e.VersionID, Error: ToMinioError(e.Error)}
	}
	return minioDeleted, minioErrs, ToMinioError(err)
}

func (a *adapter) SetObjectRetention(ctx context.Context, bucket, object, versionID string, opts minio.ObjectOptions) error {
	return ToMinioError(a.layer.SetObjectRetention(ctx, bucket, object, versionID, fromMinioObjectOptions(opts)))
}

func (a *adapter) GetObjectRetention(ctx context.Context, bucket, object, versionID string) (*objectlock.ObjectRetention, error) {
	retention, err := a.layer.GetObjectRetention(ctx, bucket, object, versionID)
	if retention == nil {
		return nil, ToMinioError(err)
	}
	return &objectlock.ObjectRetention{
		Mode:            objectlock.RetMode(retention.Mode),
		RetainUntilDate: objectlock.RetentionDate{Time: retention.RetainUntilDate},
	}, ToMinioError(err)
}

func (a *adapter) SetObjectLegalHold(ctx context.Context, bucket, object, versionID string, legalHold *objectlock.ObjectLegalHold) error {
	var hold *objectlayer.ObjectLegalHold
	if legalHold != nil {
		hold = &objectlayer.ObjectLegalHold{XMLNS: legalHold.XMLNS, Status: objectlayer.LegalHoldStatus(legalHold.Status)}
	}
	return ToMinioError(a.layer.SetObjectLegalHold(ctx, bucket, object, versionID, hold))
}

func (a *adapter) GetObjectLegalHold(ctx context.Context, bucket, object, versionID string) (*objectlock.ObjectLegalHold, error) {
	hold, err := a.layer.GetObjectLegalHold(ctx, bucket, object, versionID)
	if hold == nil {
		return nil, ToMinioError(err)
	}
	return &objectlock.ObjectLegalHold{XMLNS: hold.XMLNS, Status: objectlock.LegalHoldStatus(hold.Status)}, ToMinioError(err)
}

func (a *adapter) PutObjectTags(ctx context.Context, bucket, object, t string, opts minio.ObjectOptions) (minio.ObjectInfo, error) {
	info, err := a.layer.PutObjectTags(ctx, bucket, object, t, fromMinioObjectOptions(opts))
	return toMinioObjectInfo(info), ToMinioError(err)
}

func (a *adapter) GetObjectTags(ctx context.Context, bucket, object string, opts minio.ObjectOptions) (*tags.Tags, error) {
	t, err := a.layer.GetObjectTags(ctx, bucket, object, fromMinioObjectOptions(opts))
	return t, ToMinioError(err)
}

func (a *adapter) DeleteObjectTags(ctx context.Context, bucket, object string, opts minio.ObjectOptions) (minio.ObjectInfo, error) {
	info, err := a.layer.DeleteObjectTags(ctx, bucket, object, fromMinioObjectOptions(opts))
	return toMinioObjectInfo(info), ToMinioError(err)
}

func (a *adapter) ListMultipartUploads(ctx context.Context, bucket, prefix, keyMarker, uploadIDMarker, delimiter string, maxUploads int) (minio.ListMultipartsInfo, error) {
	info, err := a.layer.ListMultipartUploads(ctx, bucket, prefix, keyMarker, uploadIDMarker, delimiter, maxUploads)
	var uploads []minio.MultipartInfo
	if info.Uploads != nil {
		uploads = make([]minio.MultipartInfo, len(info.Uploads))
	}
	for i, upload := range info.Uploads {
		uploads[i] = minio.MultipartInfo{
			Bucket:      upload.Bucket,
			Object:      upload.Object,
			UploadID:    upload.UploadID,
			Initiated:   upload.Initiated,
			UserDefined: upload.UserDefined,
		}
	}
	return minio.ListMultipartsInfo{
		KeyMarker:          info.KeyMarker,
		UploadIDMarker:     info.UploadIDMarker,
		NextKeyMarker:      info.NextKeyMarker,
		NextUploadIDMarker: info.NextUploadIDMarker,
		MaxUploads:         info.MaxUploads,
		IsTruncated:        info.IsTruncated,
		Uploads:            uploads,
		Prefix:             info.Prefix,
		Delimiter:          info.Delimiter,
		CommonPrefixes:     info.CommonPrefixes,
	}, ToMinioError(err)
}

func (a *adapter) NewMultipartUpload(ctx context.Context, bucket, object string, opts minio.ObjectOptions) (string, error) {
	result, err := a.layer.NewMultipartUpload(ctx, bucket, object, fromMinioObjectOptions(opts))
	return result.UploadID, ToMinioError(err)
}

func (a *adapter) CopyObjectPart(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject, uploadID string, partID int, startOffset, length int64, srcInfo minio.ObjectInfo, srcOpts, dstOpts minio.ObjectOptions) (minio.PartInfo, error) {
	info, err := a.layer.CopyObjectPart(ctx, srcBucket, srcObject, dstBucket, dstObject, uploadID, partID, startOffset, length, fromMinioObjectInfo(srcInfo), fromMinioObjectOptions(srcOpts), fromMinioObjectOptions(dstOpts))
	return toMinioPartInfo(info), ToMinioError(err)
}

func (a *adapter) PutObjectPart(ctx context.Context, bucket, object, uploadID string, partID int, data *minio.PutObjReader, opts minio.ObjectOptions) (minio.PartInfo, error) {
	info, err := a.layer.PutObjectPart(ctx, bucket, object, uploadID, partID, fromMinioPutObjReader(data), fromMinioObjectOptions(opts))
	return toMinioPartInfo(info), ToMinioError(err)
}

func (a *adapter) ListObjectParts(ctx context.Context, bucket, object, uploadID string, partNumberMarker, maxParts int, opts minio.ObjectOptions) (minio.ListPartsInfo, error) {
	info, err := a.layer.ListObjectParts(ctx, bucket, object, uploadID, partNumberMarker, maxParts, fromMinioObjectOptions(opts))
	var parts []minio.PartInfo
	if info.Parts != nil {
		parts = make([]minio.PartInfo, len(info.Parts))
	}
	for i, part := range info.Parts {
		parts[i] = toMinioPartInfo(part)
	}
	return minio.ListPartsInfo{
		Bucket:               info.Bucket,
		Object:               info.Object,
		UploadID:             info.UploadID,
		StorageClass:         info.StorageClass,
		PartNumberMarker:     info.PartNumberMarker,
		NextPartNumberMarker: info.NextPartNumberMarker,
		MaxParts:             info.MaxParts,
		IsTruncated:          info.IsTruncated,
		Parts:                parts,
		UserDefined:          info.UserDefined,
	}, ToMinioError(err)
}

func (a *adapter) AbortMultipartUpload(ctx context.Context, bucket, object, uploadID string, opts minio.ObjectOptions) error {
	return ToMinioError(a.layer.AbortMultipartUpload(ctx, bucket, object, uploadID, fromMinioObjectOptions(opts)))
}

func (a *adapter) CompleteMultipartUpload(ctx context.Context, bucket, object, uploadID string, parts []minio.CompletePart, opts minio.ObjectOptions) (minio.ObjectInfo, error) {
	var completeParts []objectlayer.CompletePart
	if parts != nil {
		completeParts = make([]objectlayer.CompletePart, len(parts))
	}
	for i, part := range parts {
		completeParts[i] = objectlayer.CompletePart{PartNumber: part.PartNumber, ETag: part.ETag}
	}
	info, err := a.layer.CompleteMultipartUpload(ctx, bucket, object, uploadID, completeParts, fromMinioObjectOptions(opts))
	return toMinioObjectInfo(info), ToMinioError(err)
}

func toMinioObjectInfo(info objectlayer.ObjectInfo) minio.ObjectInfo {
	return minio.ObjectInfo{
		Bucket:          info.Bucket,
		Name:            info.Name,
		ModTime:         info.ModTime,
		Size:            info.Size,
		ETag:            info.ETag,
		VersionID:       info.VersionID,
		IsLatest:        info.IsLatest,
		DeleteMarker:    info.DeleteMarker,
		ContentType:     info.ContentType,
		ContentEncoding: info.ContentEncoding,
		Expires:         info.Expires,
		StorageClass:    info.StorageClass,
		UserDefined:     info.UserDefined,
		UserTags:        info.UserTags,
	}
}

func toMinioObjectInfos(infos []objectlayer.ObjectInfo) []minio.ObjectInfo {
	if infos == nil {
		return nil
	}
	minioInfos := make([]minio.ObjectInfo, len(infos))
	for i, info := range infos {
		minioInfos[i] = toMinioObjectInfo(info)
	}
	return minioInfos
}

func fromMinioObjectInfo(info minio.ObjectInfo) objectlayer.ObjectInfo {
	return objectlayer.ObjectInfo{
		Bucket:          info.Bucket,
		Name:            info.Name,
		ModTime:         info.ModTime,
		Size:            info.Size,
		ETag:            info.ETag,
		VersionID:       info.VersionID,
		IsLatest:        info.IsLatest,
		DeleteMarker:    info.DeleteMarker,
		ContentType:     info.ContentType,
		ContentEncoding: info.ContentEncoding,
		Expires:         info.Expires,
		StorageClass:    info.StorageClass,
		UserDefined:     info.UserDefined,
		UserTags:        info.UserTags,
	}
}

// fromMinioObjectOptions returns opts as objectlayer.ObjectOptions. The part number is dropped,
// because minio's handlers read parts as ranges of the entire object, which they take objects
// from the layer to be.
func fromMinioObjectOptions(opts minio.ObjectOptions) objectlayer.ObjectOptions {
	var conditions []objectlayer.PostPolicyCondition
	if opts.PostPolicy.Conditions.Items != nil {
		conditions = make([]objectlayer.PostPolicyCondition, len(opts.PostPolicy.Conditions.Items))
	}
	for i, condition := range opts.PostPolicy.Conditions.Items {
		conditions[i] = objectlayer.PostPolicyCondition(condition)
	}

	var checkPrecondFn objectlayer.CheckPreconditionFn
	if fn := opts.CheckPrecondFn; fn != nil {
		checkPrecondFn = func(info objectlayer.ObjectInfo) bool { return fn(toMinioObjectInfo(info)) }
	}

	var retention *objectlayer.ObjectRetention
	if r := opts.Retention; r != nil {
		retention = &objectlayer.ObjectRetention{Mode: objectlayer.RetentionMode(r.Mode), RetainUntilDate: r.RetainUntilDate.Time}
	}
	var legalHold *objectlayer.LegalHoldStatus
	if opts.LegalHold != nil {
		status := objectlayer.LegalHoldStatus(*opts.LegalHold)
		legalHold = &status
	}

	return objectlayer.ObjectOptions{
		VersionID: opts.VersionID,
		PostPolicy: objectlayer.PostPolicyForm{
			Expiration: opts.PostPolicy.Expiration,
			Conditions: objectlayer.PostPolicyConditions{
				Items:              conditions,
				ContentLengthRange: objectlayer.ContentLengthRange(opts.PostPolicy.Conditions.ContentLengthRange),
			},
		},
		Retention:                 retention,
		BypassGovernanceRetention: opts.BypassGovernanceRetention,
		LegalHold:                 legalHold,
		IfNoneMatch:               opts.IfNoneMatch,
		UserDefined:               opts.UserDefined,
		CheckPrecondFn:            checkPrecondFn,
		Quiet:                     opts.Quiet,
	}
}

func toMinioPartInfo(info objectlayer.PartInfo) minio.PartInfo {
	return minio.PartInfo{
		PartNumber:   info.PartNumber,
		LastModified: info.LastModified,
		ETag:         info.ETag,
		Size:         info.Size,
		ActualSize:   info.ActualSize,
	}
}

// fromMinioPutObjReader returns data as an objectlayer.PutObjReader, or nil for nil data.
func fromMinioPutObjReader(data *minio.PutObjReader) *objectlayer.PutObjReader {
	if data == nil {
		return nil
	}
	return objectlayer.NewPutObjReader(hashReader{data.Reader}, data.Size())
}

// hashReader is a minio hash.Reader as an awsig.Reader.
type hashReader struct {
	hash.Reader
}

// Checksums implements awsig.Reader.
func (r hashReader) Checksums() (map[awsig.ChecksumAlgorithm][]byte, error) {
	checksums, err := r.Reader.Checksums()
	if err != nil {
		return nil, err
	}
	awsigChecksums := make(map[awsig.ChecksumAlgorithm][]byte, len(checksums))
	for algorithm, sum := range checksums {
		if awsigAlgorithm, ok := hash.AlgorithmToAwsig(algorithm); ok {
			awsigChecksums[awsigAlgorithm] = sum
		}
	}
	return awsigChecksums, nil
}

// ToMinioError returns the object layer's error as minio's, whose handlers match errors by their
// type. Other errors are returned as they are. Handlers that call an objectlayer.ObjectLayer
// directly, rather than through New, need it to answer the layer's errors.
func ToMinioError(err error) error {
	switch e := err.(type) { //nolint:errorlint // minio's handlers match the layer's errors by type, which the layer returns unwrapped.
	case nil:
		return nil
	case objectlayer.BucketNameInvalid:
		return minio.BucketNameInvalid(e)
	case objectlayer.BucketNotFound:
		return minio.BucketNotFound(e)
	case objectlayer.BucketAlreadyExists:
		return minio.BucketAlreadyExists(e)
	case objectlayer.BucketNotEmpty:
		return minio.BucketNotEmpty(e)
	case objectlayer.BucketTaggingNotFound:
		return minio.BucketTaggingNotFound(e)
	case objectlayer.BucketObjectLockConfigNotFound:
		return minio.BucketObjectLockConfigNotFound(e)
	case objectlayer.ObjectNameInvalid:
		return minio.ObjectNameInvalid(e)
	case objectlayer.ObjectNameTooLong:
		return minio.ObjectNameTooLong(e)
	case objectlayer.ObjectNotFound:
		return minio.ObjectNotFound(e)
	case objectlayer.VersionNotFound:
		return minio.VersionNotFound(e)
	case objectlayer.ObjectTooSmall:
		return minio.ObjectTooSmall(e)
	case objectlayer.ObjectTooLarge:
		return minio.ObjectTooLarge(e)
	case objectlayer.InvalidArgument:
		return minio.InvalidArgument(e)
	case objectlayer.IncompleteBody:
		return minio.IncompleteBody(e)
	case objectlayer.MethodNotAllowed:
		return minio.MethodNotAllowed(e)
	case objectlayer.PrefixAccessDenied:
		return minio.PrefixAccessDenied(e)
	case objectlayer.InvalidUploadID:
		return minio.InvalidUploadID(e)
	case objectlayer.InvalidPart:
		return minio.InvalidPart(e)
	case objectlayer.PartTooSmall:
		return minio.PartTooSmall(e)
	case objectlayer.InvalidRange:
		return minio.InvalidRange(e)
	case objectlayer.NotImplemented:
		return minio.NotImplemented(e)
	case objectlayer.OperationTimedOut:
		return minio.OperationTimedOut{}
	case objectlayer.PreConditionFailed:
		return minio.PreConditionFailed{}
	case apierr.Response:
		// minio's handlers answer minio-go's error response with its code, message and status.
		return miniogo.ErrorResponse{Code: e.Code, Message: e.Description, StatusCode: e.HTTPStatusCode}
	case apierr.Code:
		// Codes of the apierr table, such as the tag errors that miniogw returns, are answered
		// like apierr.Response.
		if resp, ok := e.ToResponse(); ok {
			return miniogo.ErrorResponse{Code: resp.Code, Message: resp.Description, StatusCode: resp.HTTPStatusCode}
		}
	}
	return err
}
