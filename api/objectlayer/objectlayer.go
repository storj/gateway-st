// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.
// This file incorporates code from MinIO Cloud Storage and includes changes made by Storj Labs, Inc.

/*
 * MinIO Cloud Storage, (C) 2016-2020 MinIO, Inc.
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

// Package objectlayer contains the object layer interface that the api package serves requests
// with, and the types it uses.
//
// The types are defined here, except those of bucket settings, which are still aliases of
// storj.io/minio types. minioobjectlayer adapts an ObjectLayer to minio's cmd.ObjectLayer for
// minio's handlers.
package objectlayer

import (
	"context"
	"net/http"
	"time"

	objectlock "storj.io/minio/pkg/bucket/object/lock"
	"storj.io/minio/pkg/bucket/versioning"
	"storj.io/minio/pkg/event"
	"storj.io/minio/pkg/tags"
)

// ObjectLayer is the storage backend of the api package. It's the subset of minio's
// cmd.ObjectLayer that the api package uses, plus GetBucketLocation and Storj's extensions.
type ObjectLayer interface {
	MakeBucketWithLocation(ctx context.Context, bucket string, opts BucketOptions) error
	GetBucketInfo(ctx context.Context, bucket string) (BucketInfo, error)
	// GetBucketLocation returns the bucket's location, or "" for the default location. minio's
	// handlers don't ask their object layer for it.
	GetBucketLocation(ctx context.Context, bucket string) (string, error)
	ListBuckets(ctx context.Context) ([]BucketInfo, error)
	// ListBucketsWithAttribution, Storj's extension, is ListBuckets with the attribution that the
	// satellite has for each bucket.
	ListBucketsWithAttribution(ctx context.Context) ([]BucketWithAttributionInfo, error)
	// ListLicenses, Storj's extension, returns the licenses of licenseType that the requester's
	// account has for bucket.
	ListLicenses(ctx context.Context, bucket, licenseType string) ([]License, error)
	DeleteBucket(ctx context.Context, bucket string, forceDelete bool) error

	ListObjects(ctx context.Context, bucket, prefix, marker, delimiter string, maxKeys int) (ListObjectsInfo, error)
	ListObjectsV2(ctx context.Context, bucket, prefix, continuationToken, delimiter string, maxKeys int, fetchOwner bool, startAfter string) (ListObjectsV2Info, error)
	ListObjectVersions(ctx context.Context, bucket, prefix, marker, versionMarker, delimiter string, maxKeys int) (ListObjectVersionsInfo, error)

	SetBucketVersioning(ctx context.Context, bucket string, v *Versioning) error
	GetBucketVersioning(ctx context.Context, bucket string) (*Versioning, error)

	GetBucketTagging(ctx context.Context, bucket string) (*Tags, error)
	SetBucketTagging(ctx context.Context, bucket string, tags *Tags) error

	GetObjectLockConfig(ctx context.Context, bucket string) (*ObjectLockConfig, error)
	SetObjectLockConfig(ctx context.Context, bucket string, config *ObjectLockConfig) error

	GetBucketNotificationConfig(ctx context.Context, bucket string) (*EventConfig, error)
	SetBucketNotificationConfig(ctx context.Context, bucket string, config *EventConfig) error

	GetObjectNInfo(ctx context.Context, bucket, object string, rs *HTTPRangeSpec, h http.Header, lockType LockType, opts ObjectOptions) (*GetObjectReader, error)
	GetObjectInfo(ctx context.Context, bucket, object string, opts ObjectOptions) (ObjectInfo, error)
	PutObject(ctx context.Context, bucket, object string, data *PutObjReader, opts ObjectOptions) (ObjectInfo, error)
	CopyObject(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject string, srcInfo ObjectInfo, srcOpts, dstOpts ObjectOptions) (ObjectInfo, error)
	DeleteObject(ctx context.Context, bucket, object string, opts ObjectOptions) (ObjectInfo, error)
	DeleteObjects(ctx context.Context, bucket string, objects []ObjectToDelete, opts ObjectOptions) ([]DeletedObject, []DeleteObjectsError, error)

	SetObjectRetention(ctx context.Context, bucket, object, versionID string, opts ObjectOptions) error
	GetObjectRetention(ctx context.Context, bucket, object, versionID string) (*ObjectRetention, error)
	SetObjectLegalHold(ctx context.Context, bucket, object, versionID string, legalHold *ObjectLegalHold) error
	GetObjectLegalHold(ctx context.Context, bucket, object, versionID string) (*ObjectLegalHold, error)

	PutObjectTags(ctx context.Context, bucket, object, tags string, opts ObjectOptions) (ObjectInfo, error)
	DeleteObjectTags(ctx context.Context, bucket, object string, opts ObjectOptions) (ObjectInfo, error)

	ListMultipartUploads(ctx context.Context, bucket, prefix, keyMarker, uploadIDMarker, delimiter string, maxUploads int) (ListMultipartsInfo, error)
	NewMultipartUpload(ctx context.Context, bucket, object string, opts ObjectOptions) (NewMultipartUploadResult, error)
	CopyObjectPart(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject, uploadID string, partID int, startOffset, length int64, srcInfo ObjectInfo, srcOpts, dstOpts ObjectOptions) (PartInfo, error)
	PutObjectPart(ctx context.Context, bucket, object, uploadID string, partID int, data *PutObjReader, opts ObjectOptions) (PartInfo, error)
	ListObjectParts(ctx context.Context, bucket, object, uploadID string, partNumberMarker, maxParts int, opts ObjectOptions) (ListPartsInfo, error)
	AbortMultipartUpload(ctx context.Context, bucket, object, uploadID string, opts ObjectOptions) error
	CompleteMultipartUpload(ctx context.Context, bucket, object, uploadID string, parts []CompletePart, opts ObjectOptions) (ObjectInfo, error)
}

// BucketInfo describes a bucket.
type BucketInfo struct {
	Name    string
	Created time.Time
}

// BucketOptions are the options of a bucket that MakeBucketWithLocation creates.
type BucketOptions struct {
	// Location is the bucket's location, or "" for the default location.
	Location string
	// LockEnabled is whether the bucket has object lock, which enables versioning.
	LockEnabled bool
}

// ObjectToDelete is an object or version that DeleteObjects deletes.
type ObjectToDelete struct {
	ObjectName string
	VersionID  string
}

// DeletedObject is an object or version that DeleteObjects deleted.
type DeletedObject struct {
	// DeleteMarker is whether the deletion created a delete marker, or deleted one.
	DeleteMarker          bool
	DeleteMarkerVersionID string
	ObjectName            string
	VersionID             string
}

// DeleteObjectsError is an object or version that DeleteObjects failed to delete.
type DeleteObjectsError struct {
	ObjectName string
	VersionID  string
	Error      error
}

// HTTPRangeSpec is the range of an object to read.
type HTTPRangeSpec struct {
	// IsSuffixLength is whether the range is the last -Start bytes of the object.
	IsSuffixLength bool
	// Start and End are the offsets of the first and last bytes, and End is -1 for the rest of the
	// object.
	Start, End int64
}

// OffsetLength returns the offset and length of the bytes that rs selects of an object of the given
// size, which is the entire object for a nil rs, and false for a range that starts after the end
// of the object.
func (rs *HTTPRangeSpec) OffsetLength(size int64) (offset, length int64, ok bool) {
	switch {
	case rs == nil:
		return 0, size, true
	case rs.IsSuffixLength:
		length = min(-rs.Start, size)
		return size - length, length, true
	case rs.Start >= size:
		return 0, 0, false
	case rs.End > -1:
		return rs.Start, min(rs.End, size-1) - rs.Start + 1, true
	default:
		return rs.Start, size - rs.Start, true
	}
}

// LockType is the kind of lock that GetObjectNInfo takes, which the object layers ignore.
type LockType int

//nolint:revive // aliases of minio types, which document them
type (
	Versioning       = versioning.Versioning
	Tags             = tags.Tags
	ObjectLockConfig = objectlock.Config
	ObjectRetention  = objectlock.ObjectRetention
	ObjectLegalHold  = objectlock.ObjectLegalHold
	EventConfig      = event.Config
	VersioningState  = versioning.State
	RetentionMode    = objectlock.RetMode
	RetentionDate    = objectlock.RetentionDate
	DefaultRetention = objectlock.DefaultRetention
	LegalHoldStatus  = objectlock.LegalHoldStatus
)

// BucketWithAttributionInfo is a bucket and its attribution, which is empty for a bucket without
// one.
type BucketWithAttributionInfo struct {
	Name        string
	Created     time.Time
	Attribution string
}

// License is a license that an account has.
type License struct {
	Type      string
	ExpiresAt time.Time
	Key       []byte
}

// The versioning states of a bucket, and the retention modes and legal hold statuses of an object.
const (
	VersioningEnabled   = versioning.Enabled
	VersioningSuspended = versioning.Suspended
	RetentionGovernance = objectlock.RetGovernance
	RetentionCompliance = objectlock.RetCompliance
	LegalHoldOn         = objectlock.LegalHoldOn
	LegalHoldOff        = objectlock.LegalHoldOff
)

// MaxObjectKeyLength is the longest object key in bytes that the object layers write, like S3:
// miniogw refuses longer keys on PutObject, the destination of CopyObject, CreateMultipartUpload and
// UploadPartCopy, and fsobjects on its writes.
//
// Unlike S3, it isn't enforced on reads and deletes, such as GetObject, HeadObject, DeleteObject and
// DeleteObjects. The satellite limits the encrypted key instead, which is longer than the key by an
// amount that depends on its path components, so objects with longer keys written through uplink
// may exist and must stay readable and deletable.
const MaxObjectKeyLength = 1024
