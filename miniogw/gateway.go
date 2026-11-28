// Copyright (C) 2019 Storj Labs, Inc.
// See LICENSE for copying information.

package miniogw

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/amwolff/awsig"
	miniogo "github.com/minio/minio-go/v7"
	"github.com/spacemonkeygo/monkit/v3"
	"github.com/zeebo/errs"

	"storj.io/common/memory"
	"storj.io/common/storj"
	"storj.io/common/sync2"
	"storj.io/common/version"
	"storj.io/eventkit"
	"storj.io/gateway/api/objectlayer"
	"storj.io/gateway/miniogw/minioobjectlayer"
	minio "storj.io/minio/cmd"
	"storj.io/minio/cmd/config/storageclass"
	xhttp "storj.io/minio/cmd/http"
	"storj.io/minio/pkg/auth"
	objectlock "storj.io/minio/pkg/bucket/object/lock"
	"storj.io/minio/pkg/bucket/versioning"
	"storj.io/minio/pkg/event"
	"storj.io/minio/pkg/madmin"
	"storj.io/minio/pkg/tags"
	"storj.io/uplink"
	"storj.io/uplink/private/bucket"
	"storj.io/uplink/private/license"
	"storj.io/uplink/private/metaclient"
	versioned "storj.io/uplink/private/object"
	privateProject "storj.io/uplink/private/project"
)

var (
	mon, ek = monkit.Package(), eventkit.Package()

	// ErrInternalError is a generic error response for internal errors.
	ErrInternalError = miniogo.ErrorResponse{
		Code:       "InternalError",
		StatusCode: http.StatusInternalServerError,
		Message:    "An internal error occurred.",
	}

	// ErrAccessDenied indicates that a user is not allowed to perform the requested operation.
	ErrAccessDenied = miniogo.ErrorResponse{
		Code:       "AccessDenied",
		StatusCode: http.StatusForbidden,
		Message:    "Access Denied.",
	}

	// ErrBandwidthLimitExceeded is a custom error for when a user has reached their
	// Satellite bandwidth limit.
	//
	// Note: we went with 403 Forbidden over 509 Bandwidth Limit Exceeded, as 509
	// is not an official status code and rarely used outside of Apache/cPanel.
	// In this case though the user can solve it themselves by getting a
	// limit increase, so it should be treated as a 4xx level error, not 5xx.
	ErrBandwidthLimitExceeded = miniogo.ErrorResponse{
		Code:       "BandwidthLimitExceeded",
		StatusCode: http.StatusForbidden,
		Message:    "You have reached your project bandwidth limit.",
	}

	// ErrStorageLimitExceeded is a custom error for when a user has reached their
	// Satellite storage limit.
	//
	// Note: we went with 403 Forbidden over 507 Insufficient Storage, as 507
	// doesn't fit this case exactly. 507 is for when the server cannot
	// physically store any further data, e.g. the disk has filled up. In this
	// case though the user can solve this themselves by upgrading their plan,
	// so it should be treated as a 4xx level error, not 5xx.
	ErrStorageLimitExceeded = miniogo.ErrorResponse{
		Code:       "StorageLimitExceeded",
		StatusCode: http.StatusForbidden,
		Message:    "You have reached your project storage limit.",
	}

	// ErrSegmentsLimitExceeded is a custom error for when a user has reached their
	// Satellite segment limit.
	ErrSegmentsLimitExceeded = miniogo.ErrorResponse{
		Code:       "SegmentsLimitExceeded",
		StatusCode: http.StatusForbidden,
		Message:    "You have reached your project segment limit.",
	}

	// ErrInvalidTTL indicates that the value under
	// X-Amz-Meta-Object-Expires/X-Minio-Meta-Object-Expires couldn't be parsed.
	ErrInvalidTTL = miniogo.ErrorResponse{
		Code:       "InvalidTTL",
		Message:    "The TTL you have specified is invalid.",
		StatusCode: http.StatusBadRequest,
	}

	// objectTTLKeyAliases is the list of all supported object TTL keys in custom metadata.
	objectTTLKeyAliases = []string{
		"X-Amz-Meta-Object-Expires",
		"X-Minio-Meta-Object-Expires",
		"X-Amz-Meta-Storj-Expires",
		"X-Minio-Meta-Storj-Expires",
	}

	// ErrSlowDown is a custom error for when a user is exceeding Satellite
	// request rate limits. We don't use the built-in `minio.SlowDown{}` error
	// because minio doesn't expect this error would be returned by the object
	// API. e.g. it would map errors like `minio.InsufficientWriteQuorum` to
	// `minio.SlowDown`, but not SlowDown to itself.
	ErrSlowDown = miniogo.ErrorResponse{
		Code:       "SlowDown",
		StatusCode: http.StatusTooManyRequests,
		Message:    "Please reduce your request rate.",
	}

	// ErrBucketObjectLockNotEnabled is a custom error for when a user is trying to perform OL operation for a bucket
	// with no OL enabled.
	ErrBucketObjectLockNotEnabled = miniogo.ErrorResponse{
		Code:       "InvalidRequest",
		StatusCode: http.StatusBadRequest,
		Message:    "Bucket is missing Object Lock Configuration",
	}

	// ErrBucketInvalidObjectLockConfig is a custom error for when a user attempts to set
	// an invalid Object Lock configuration on a bucket.
	ErrBucketInvalidObjectLockConfig = miniogo.ErrorResponse{
		Code:       "InvalidArgument",
		StatusCode: http.StatusBadRequest,
		Message:    "Bucket Object Lock configuration is invalid",
	}

	// ErrBucketInvalidStateObjectLock is a custom error for when a user attempts to upload an object with retention
	// configuration but the bucket does not have versioning enabled. It's also for the case of suspending versioning
	// on a bucket when object lock is enabled.
	ErrBucketInvalidStateObjectLock = miniogo.ErrorResponse{
		Code:       "InvalidBucketState",
		StatusCode: http.StatusConflict,
		Message:    "Object lock requires bucket versioning to be enabled",
	}

	// ErrRetentionNotFound is a custom error returned when attempting to get retention config for an object
	// that doesn't have any.
	ErrRetentionNotFound = miniogo.ErrorResponse{
		Code:       "NoSuchObjectLockConfiguration",
		StatusCode: http.StatusNotFound,
		Message:    "Object is missing retention configuration",
	}

	// ErrObjectProtected is a custom error returned when attempting to make any action with an object protected by
	// object lock configuration.
	ErrObjectProtected = miniogo.ErrorResponse{
		Code:       "AccessDenied",
		StatusCode: http.StatusForbidden,
		Message:    "Access Denied because object protected by object lock",
	}

	// ErrBucketTooManyTags is a custom error returned when a user attempts to set more than 50 tags on a bucket.
	// Note: https://docs.aws.amazon.com/AmazonS3/latest/API/ErrorResponses.html documents "TooManyTags"
	// but in practice it actually responds with "BadRequest".
	ErrBucketTooManyTags = miniogo.ErrorResponse{
		Code:       "BadRequest",
		StatusCode: http.StatusBadRequest,
		Message:    "The number of tags exceeds the limit of 50 tags.",
	}

	// ErrBucketInvalidTag is a custom error returned when a user attempts to set an invalid tag on a bucket.
	ErrBucketInvalidTag = miniogo.ErrorResponse{
		Code:       "InvalidTag",
		StatusCode: http.StatusBadRequest,
		Message:    "This request contains a tag key or value that isn't valid.",
	}

	// ErrBucketDuplicateTag is a custom error returned when a user attempts to set duplicate tags on a bucket.
	ErrBucketDuplicateTag = miniogo.ErrorResponse{
		Code:       "InvalidTag",
		StatusCode: http.StatusBadRequest,
		Message:    "There are duplicate tag keys in your request.",
	}

	// ErrBucketInvalidPlacement is returned when a bucket is created with a location constraint that isn't a placement
	// available to the project.
	ErrBucketInvalidPlacement = miniogo.ErrorResponse{
		Code:       "InvalidLocationConstraint",
		StatusCode: http.StatusBadRequest,
		Message:    "The specified location constraint is not valid.",
	}

	// ErrBucketConflictingPlacement is returned when a bucket is created with a location constraint in a project that
	// has a default placement.
	ErrBucketConflictingPlacement = miniogo.ErrorResponse{
		Code:       "InvalidLocationConstraint",
		StatusCode: http.StatusBadRequest,
		Message:    "A location constraint can't be specified because the project has a default placement.",
	}

	// ErrTooManyBuckets is returned when the project has reached its bucket limit.
	ErrTooManyBuckets = miniogo.ErrorResponse{
		Code:       "TooManyBuckets",
		StatusCode: http.StatusBadRequest,
		Message:    "You have attempted to create more buckets than allowed.",
	}

	// ErrNoUplinkProject is a custom error that indicates there was no
	// `*uplink.Project` in the context for the gateway to pick up. This error
	// may signal that passing credentials down to the object layer is working
	// incorrectly.
	ErrNoUplinkProject = errs.Class("uplink project")

	// ErrObjectKeyMissing is returned by DeleteObjects when an object key is missing.
	ErrObjectKeyMissing = miniogo.ErrorResponse{
		Code:       "UserKeyMustBeSpecified",
		Message:    "An object key was not provided.",
		StatusCode: http.StatusBadRequest,
	}

	// ErrObjectKeyTooLong is returned by DeleteObjects when the length of an object key exceeds the limit.
	ErrObjectKeyTooLong = miniogo.ErrorResponse{
		Code:       "KeyTooLongError",
		Message:    "A provided object key is too long.",
		StatusCode: http.StatusBadRequest,
	}

	// ErrMetadataTooLarge is returned when an object's metadata is larger than the satellite allows
	// once encrypted.
	ErrMetadataTooLarge = miniogo.ErrorResponse{
		Code:       "MetadataTooLarge",
		Message:    "Your metadata headers exceed the maximum allowed metadata size.",
		StatusCode: http.StatusBadRequest,
	}

	// ErrObjectVersionInvalid is returned by DeleteObjects when an object version is malformed.
	ErrObjectVersionInvalid = miniogo.ErrorResponse{
		Code:       "InvalidVersion",
		Message:    "A provided object version ID is invalid.",
		StatusCode: http.StatusBadRequest,
	}

	// ErrDeleteObjectsNoItems is returned by DeleteObjects when no objects are specified for deletion.
	ErrDeleteObjectsNoItems = miniogo.ErrorResponse{
		Code:       "MalformedXML",
		Message:    "The list of objects must contain at least one item.",
		StatusCode: http.StatusBadRequest,
	}

	// ErrDeleteObjectsTooManyItems is returned by DeleteObjects when too many objects are specified for deletion.
	ErrDeleteObjectsTooManyItems = miniogo.ErrorResponse{
		Code:       "MalformedXML",
		Message:    "The list of objects contains too many items.",
		StatusCode: http.StatusBadRequest,
	}

	// ErrFailedPrecondition is returned when a precondition is not met, such as If-None-Match for conditional writes.
	ErrFailedPrecondition = miniogo.ErrorResponse{
		Code:       "PreconditionFailed",
		Message:    "At least one of the pre-conditions you specified did not hold",
		StatusCode: http.StatusPreconditionFailed,
	}
)

// DeleteMarkerError is returned by GetObjectInfo and GetObjectNInfo when the
// requested object version is a delete marker.
type DeleteMarkerError struct {
	objectlayer.MethodNotAllowed

	VersionID string
}

// DeleteMarkerVersionID returns the version ID of the delete marker.
func (e DeleteMarkerError) DeleteMarkerVersionID() string { return e.VersionID }

// Unwrap returns the underlying MethodNotAllowed error.
func (e DeleteMarkerError) Unwrap() error { return e.MethodNotAllowed }

// ToAPIError implements minio.APIErrorProvider, because minio.ToAPIError matches
// MethodNotAllowed by its concrete type and would answer 500 for DeleteMarkerError.
func (e DeleteMarkerError) ToAPIError() minio.APIError {
	return minio.GetAPIError(minio.ErrMethodNotAllowed)
}

// Gateway is the implementation of cmd.Gateway.
type Gateway struct {
	compatibilityConfig S3CompatibilityConfig
}

// NewStorjGateway creates a new Storj S3 gateway.
func NewStorjGateway(compatibilityConfig S3CompatibilityConfig) *Gateway {
	return &Gateway{
		compatibilityConfig: compatibilityConfig,
	}
}

// Name implements cmd.Gateway.
func (gateway *Gateway) Name() string {
	return "storj"
}

// NewGatewayLayer implements cmd.Gateway. It's the layer of NewObjectLayer adapted for minio's
// handlers.
func (gateway *Gateway) NewGatewayLayer(creds auth.Credentials) (minio.ObjectLayer, error) {
	layer, err := gateway.NewObjectLayer()
	if err != nil {
		return nil, err
	}
	return minioobjectlayer.New(layer), nil
}

// NewObjectLayer returns the object layer that serves requests with the project in their context,
// which WithCredentials puts there.
func (gateway *Gateway) NewObjectLayer() (minioobjectlayer.ObjectLayer, error) {
	rawCOPConfig := gateway.compatibilityConfig.UploadPartCopy.EnabledCombinations

	copConfig, err := newCopyObjectPartConfig(rawCOPConfig)
	if err != nil {
		return nil, errs.New("failed to parse UploadPartCopy enabled combinations: %w", err)
	}

	var unsupportedListingDeadline time.Time
	if gateway.compatibilityConfig.UnsupportedListingDeadline != "" {
		unsupportedListingDeadline, err = time.Parse(time.RFC3339, gateway.compatibilityConfig.UnsupportedListingDeadline)
		if err != nil {
			return nil, errs.New("failed to parse UnsupportedListingDeadline: %w", err)
		}
	}

	defaultChecksumAlgorithm, err := objectlayer.ParseChecksumAlgorithm(gateway.compatibilityConfig.DefaultChecksumAlgorithm)
	if err != nil {
		return nil, errs.New("failed to parse DefaultChecksumAlgorithm: %w", err)
	}
	// Uploads in parts without a requested algorithm get full object checksums, like S3, which
	// only CRC algorithms can combine from the parts' checksums.
	switch defaultChecksumAlgorithm {
	case objectlayer.ChecksumAlgorithmNone, objectlayer.ChecksumAlgorithmCRC32, objectlayer.ChecksumAlgorithmCRC32C, objectlayer.ChecksumAlgorithmCRC64NVME:
	default:
		return nil, errs.New("DefaultChecksumAlgorithm must be CRC32, CRC32C, CRC64NVME or empty, not %s", gateway.compatibilityConfig.DefaultChecksumAlgorithm)
	}
	if !gateway.compatibilityConfig.ObjectChecksums {
		defaultChecksumAlgorithm = objectlayer.ChecksumAlgorithmNone
	}

	return &gatewayLayer{
		compatibilityConfig:        gateway.compatibilityConfig,
		copyObjectPartConfig:       copConfig,
		unsupportedListingDeadline: unsupportedListingDeadline,
		defaultChecksumAlgorithm:   defaultChecksumAlgorithm,
	}, nil
}

// Production implements cmd.Gateway.
func (gateway *Gateway) Production() bool {
	return version.Build.Release
}

type gatewayLayer struct {
	compatibilityConfig        S3CompatibilityConfig
	copyObjectPartConfig       copyObjectPartConfig
	unsupportedListingDeadline time.Time
	// defaultChecksumAlgorithm is ChecksumAlgorithmNone unless object checksums are on.
	defaultChecksumAlgorithm objectlayer.ChecksumAlgorithm
}

// Shutdown is a no-op.
func (layer *gatewayLayer) Shutdown(ctx context.Context) (err error) {
	return nil
}

func (layer *gatewayLayer) StorageInfo(ctx context.Context) (minio.StorageInfo, []error) {
	return minio.StorageInfo{
		Backend: madmin.BackendInfo{
			Type:          madmin.Gateway,
			GatewayOnline: true,
		},
	}, nil
}

func (layer *gatewayLayer) MakeBucketWithLocation(ctx context.Context, name string, opts objectlayer.BucketOptions) (err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, name); err != nil {
		return objectlayer.BucketNameInvalid{Bucket: name}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return err
	}

	_, err = bucket.CreateBucketWithObjectLock(ctx, project, bucket.CreateBucketWithObjectLockParams{
		Name:              name,
		Placement:         opts.Location,
		ObjectLockEnabled: opts.LockEnabled,
	})

	return ConvertError(err, name, "")
}

func (layer *gatewayLayer) GetBucketInfo(ctx context.Context, bucketName string) (bucketInfo objectlayer.BucketInfo, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucketName); err != nil {
		return objectlayer.BucketInfo{}, objectlayer.BucketNameInvalid{Bucket: bucketName}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return objectlayer.BucketInfo{}, err
	}

	bucket, err := project.StatBucket(ctx, bucketName)
	if err != nil {
		return objectlayer.BucketInfo{}, ConvertError(err, bucketName, "")
	}

	return objectlayer.BucketInfo{
		Name:    bucket.Name,
		Created: bucket.Created,
	}, nil
}

// GetBucketLocation returns the location that the bucket's placement is annotated with on the
// satellite, which is empty for a placement without one.
func (layer *gatewayLayer) GetBucketLocation(ctx context.Context, bucketName string) (location string, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucketName); err != nil {
		return "", objectlayer.BucketNameInvalid{Bucket: bucketName}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return "", err
	}

	location, err = bucket.GetBucketLocation(ctx, project, bucketName)
	return location, ConvertError(err, bucketName, "")
}

func (layer *gatewayLayer) ListBuckets(ctx context.Context) (items []objectlayer.BucketInfo, err error) {
	defer mon.Task()(&ctx)(&err)

	project, err := projectFromContext(ctx)
	if err != nil {
		return nil, err
	}

	buckets := project.ListBuckets(ctx, nil)
	for buckets.Next() {
		info := buckets.Item()
		items = append(items, objectlayer.BucketInfo{
			Name:    info.Name,
			Created: info.Created,
		})
	}
	if buckets.Err() != nil {
		return nil, ConvertError(buckets.Err(), "", "")
	}
	return items, nil
}

// ListBucketsWithAttribution is ListBuckets with the attribution that the satellite has for each
// bucket.
func (layer *gatewayLayer) ListBucketsWithAttribution(ctx context.Context) (items []objectlayer.BucketWithAttributionInfo, err error) {
	defer mon.Task()(&ctx)(&err)

	project, err := projectFromContext(ctx)
	if err != nil {
		return nil, err
	}

	buckets := bucket.ListBucketsWithAttribution(ctx, project, nil)
	for buckets.Next() {
		info := buckets.Item()
		items = append(items, objectlayer.BucketWithAttributionInfo{
			Name:        info.Name,
			Created:     info.Created,
			Attribution: info.Attribution,
		})
	}
	if buckets.Err() != nil {
		return nil, ConvertError(buckets.Err(), "", "")
	}
	return items, nil
}

// ListLicenses returns the licenses of licenseType that the requester's account has for
// bucketName.
func (layer *gatewayLayer) ListLicenses(ctx context.Context, bucketName, licenseType string) (licenses []objectlayer.License, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucketName); err != nil {
		return nil, objectlayer.BucketNameInvalid{Bucket: bucketName}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return nil, err
	}

	entries, err := license.List(ctx, project, licenseType, bucketName)
	if err != nil {
		return nil, ConvertError(err, bucketName, "")
	}
	for _, entry := range entries {
		licenses = append(licenses, objectlayer.License{
			Type:      entry.Type,
			ExpiresAt: entry.ExpiresAt,
			Key:       entry.Key,
		})
	}
	return licenses, nil
}

func (layer *gatewayLayer) DeleteBucket(ctx context.Context, bucket string, forceDelete bool) (err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucket); err != nil {
		return objectlayer.BucketNameInvalid{Bucket: bucket}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return err
	}

	if forceDelete {
		_, err = project.DeleteBucketWithObjects(ctx, bucket)
		return ConvertError(err, bucket, "")
	}

	_, err = project.DeleteBucket(ctx, bucket)
	if errs.Is(err, uplink.ErrBucketNotEmpty) {
		// Check if the bucket contains any non-pending objects. If it
		// doesn't, this would mean there were initiated non-committed
		// and non-aborted multipart uploads. Other S3 implementations
		// allow deletion of such buckets, but with uplink, we need to
		// explicitly force bucket deletion.
		list, more, listErr := versioned.ListObjects(ctx, project, bucket, &versioned.ListObjectsOptions{
			Recursive: true,
			Limit:     1,
		})
		if listErr != nil {
			return ConvertError(listErr, bucket, "")
		}
		monLstNext(1, singleListing)
		if len(list) == 0 && !more {
			_, err = project.DeleteBucketWithObjects(ctx, bucket)
			// err is handled by the return call (below) this path falls
			// into.
		}
	}

	return ConvertError(err, bucket, "")
}

func (layer *gatewayLayer) GetObjectLockConfig(ctx context.Context, bucketName string) (objectLockConfig *objectlock.Config, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucketName); err != nil {
		return &objectlock.Config{}, objectlayer.BucketNameInvalid{Bucket: bucketName}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return &objectlock.Config{}, err
	}

	config, err := bucket.GetBucketObjectLockConfiguration(ctx, project, bucketName)
	if err != nil {
		if errors.Is(err, bucket.ErrBucketNoLock) {
			return &objectlock.Config{}, objectlayer.BucketObjectLockConfigNotFound{Bucket: bucketName}
		}
		return &objectlock.Config{}, ConvertError(err, bucketName, "")
	}

	if !config.Enabled {
		return &objectlock.Config{}, objectlayer.BucketObjectLockConfigNotFound{Bucket: bucketName}
	}
	minioConfig := toMinioObjectLockConfiguration(config)

	return &minioConfig, nil
}

func (layer *gatewayLayer) SetObjectLockConfig(ctx context.Context, bucketName string, config *objectlock.Config) (err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucketName); err != nil {
		return objectlayer.BucketNameInvalid{Bucket: bucketName}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return err
	}

	var uplinkCfg *metaclient.BucketObjectLockConfiguration
	if config != nil {
		if config.ObjectLockEnabled != "Enabled" {
			return objectlock.ErrMalformedXML
		}
		uplinkCfg = &metaclient.BucketObjectLockConfiguration{
			Enabled: true,
		}
		if config.Rule != nil {
			mode, err := parseRetentionMode(config.Rule.DefaultRetention.Mode)
			if err != nil {
				return objectlock.ErrMalformedXML
			}

			uplinkCfg.DefaultRetention = &metaclient.DefaultRetention{
				Mode: mode,
			}
			if config.Rule.DefaultRetention.Days != nil {
				uplinkCfg.DefaultRetention.Days = *config.Rule.DefaultRetention.Days
			}
			if config.Rule.DefaultRetention.Years != nil {
				uplinkCfg.DefaultRetention.Years = *config.Rule.DefaultRetention.Years
			}
		}
	}

	err = bucket.SetBucketObjectLockConfiguration(ctx, project, bucketName, uplinkCfg)

	return ConvertError(err, bucketName, "")
}

func (layer *gatewayLayer) GetObjectNInfo(ctx context.Context, bucket, object string, rs *objectlayer.HTTPRangeSpec, h http.Header, lockType objectlayer.LockType, opts objectlayer.ObjectOptions) (reader *objectlayer.GetObjectReader, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucket); err != nil {
		return nil, objectlayer.BucketNameInvalid{Bucket: bucket}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return nil, err
	}

	// TODO this should be removed and implemented on satellite side
	defer func() {
		err = checkBucketError(ctx, project, bucket, object, err)
	}()

	downloadOpts, err := rangeSpecToDownloadOptions(rs)
	if err != nil {
		return nil, err
	}

	version, err := decodeVersionID(opts.VersionID)
	if err != nil {
		return nil, ConvertError(err, bucket, object)
	}

	var objectInfo objectlayer.ObjectInfo
	// TODO: reading a part costs an object lookup, a segment listing and the download, where
	// uplink and the satellite downloading a part by its number would cost one request.
	if opts.PartNumber > 0 {
		var listed *versioned.VersionedObject
		var parts []objectlayer.ObjectPart
		listed, parts, err = layer.objectParts(ctx, project, bucket, object, version)
		if err != nil {
			return nil, convertReadError(err, bucket, object, opts.VersionID)
		}
		objectInfo = layer.minioVersionedObjectInfo(bucket, listed)
		objectlayer.SelectParts(&objectInfo, parts, opts)
		switch {
		case len(objectInfo.Parts) == 1:
			downloadOpts = &versioned.DownloadObjectOptions{Offset: objectInfo.Parts[0].Offset, Length: objectInfo.Parts[0].Size}
		case objectInfo.PartsCount > 0 || opts.PartNumber > 1:
			// The part doesn't exist, which the caller decides how to answer. Part 1 of an object
			// that wasn't uploaded in parts is the entire object.
			return objectlayer.NewGetObjectReader(strings.NewReader(""), objectInfo, opts, func() {})
		}
		// The version whose parts were listed is downloaded, rather than a newer latest one.
		version = listed.Version
	}

	download, err := versioned.DownloadObject(ctx, project, bucket, object, version, downloadOpts)
	if err != nil {
		return nil, convertReadError(err, bucket, object, opts.VersionID)
	}

	if opts.PartNumber == 0 {
		objectInfo = layer.minioVersionedObjectInfo(bucket, download.Info())
	}
	downloadCloser := func() { _ = download.Close() }

	r := newComplainingReader(download, ctxCredentialsToTags(ctx))
	return objectlayer.NewGetObjectReader(r, objectInfo, opts, downloadCloser)
}

func rangeSpecToDownloadOptions(rs *objectlayer.HTTPRangeSpec) (opts *versioned.DownloadObjectOptions, err error) {
	switch {
	// Case 1: Not present -> represented by a nil RangeSpec
	case rs == nil:
		return nil, nil
	// Case 2: bytes=1-10 (absolute start and end offsets) -> RangeSpec{false, 1, 10}
	case rs.Start >= 0 && rs.End >= 0 && !rs.IsSuffixLength:
		return &versioned.DownloadObjectOptions{
			Offset: rs.Start,
			Length: rs.End - rs.Start + 1,
		}, nil
	// Case 3: bytes=10- (absolute start offset with end offset unspecified) -> RangeSpec{false, 10, -1}
	case rs.Start >= 0 && rs.End == -1 && !rs.IsSuffixLength:
		return &versioned.DownloadObjectOptions{
			Offset: rs.Start,
			Length: -1,
		}, nil
	// Case 4: bytes=-30 (suffix length specification) -> RangeSpec{true, -30, -1}
	case rs.Start <= 0 && rs.End == -1 && rs.IsSuffixLength:
		if rs.Start == 0 {
			return &versioned.DownloadObjectOptions{Offset: 0, Length: 0}, nil
		}
		return &versioned.DownloadObjectOptions{
			Offset: rs.Start,
			Length: -1,
		}, nil
	default:
		// note: we do not specify ResourceSize here because that would require
		// an additional stat call to get the ContentLength from metadata.
		return nil, objectlayer.InvalidRange{OffsetBegin: rs.Start, OffsetEnd: rs.End}
	}
}

type complainingReader struct {
	r    io.Reader
	tags []eventkit.Tag
}

func (r *complainingReader) Read(p []byte) (n int, err error) {
	if n, err = r.r.Read(p); err != nil && !errors.Is(err, io.EOF) {
		tags := []eventkit.Tag{
			eventkit.Int64("read", int64(n)),
			eventkit.String("error", err.Error()),
		}
		ek.Event("GetObjectNInfo_Read_errors", slices.Concat(r.tags, tags)...)
	}
	return n, err
}

func newComplainingReader(r io.Reader, tags []eventkit.Tag) *complainingReader {
	return &complainingReader{
		r:    r,
		tags: tags,
	}
}

func (layer *gatewayLayer) GetObjectInfo(ctx context.Context, bucket, objectPath string, opts objectlayer.ObjectOptions) (objInfo objectlayer.ObjectInfo, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucket); err != nil {
		return objectlayer.ObjectInfo{}, objectlayer.BucketNameInvalid{Bucket: bucket}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return objectlayer.ObjectInfo{}, err
	}

	version, err := decodeVersionID(opts.VersionID)
	if err != nil {
		return objectlayer.ObjectInfo{}, ConvertError(err, bucket, objectPath)
	}

	// Parts cost another request, so they're only listed when asked for.
	if opts.PartNumber > 0 || opts.ObjectParts != nil {
		object, parts, err := layer.objectParts(ctx, project, bucket, objectPath, version)
		if err != nil {
			err = checkBucketError(ctx, project, bucket, objectPath, err)
			return objectlayer.ObjectInfo{}, convertReadError(err, bucket, objectPath, opts.VersionID)
		}
		info := layer.minioVersionedObjectInfo(bucket, object)
		objectlayer.SelectParts(&info, parts, opts)
		return info, nil
	}

	object, err := versioned.StatObject(ctx, project, bucket, objectPath, version)
	if err != nil {
		// TODO this should be removed and implemented on satellite side
		err = checkBucketError(ctx, project, bucket, objectPath, err)
		return objectlayer.ObjectInfo{}, convertReadError(err, bucket, objectPath, opts.VersionID)
	}

	return layer.minioVersionedObjectInfo(bucket, object), nil
}

// objectParts returns an object version, or its latest version if version is nil, and its parts in
// order, which are empty for an object that wasn't uploaded in parts. The parts only have checksums
// with object checksums on.
//
// TODO: it looks the object up, even when the caller already has, because uplink lists the parts
// by the stream ID, which uplink doesn't return with the object.
func (layer *gatewayLayer) objectParts(ctx context.Context, project *uplink.Project, bucket, key string, version []byte) (_ *versioned.VersionedObject, _ []objectlayer.ObjectPart, err error) {
	defer mon.Task()(&ctx)(&err)

	iter, err := versioned.ListObjectParts(ctx, project, bucket, key, version, nil)
	if err != nil {
		return nil, nil, err
	}
	object := iter.Info()
	algorithm := checksumAlgorithmFromStorj[object.Checksum.Algorithm]

	var parts []objectlayer.ObjectPart
	var offset int64
	for iter.Next() {
		item := iter.Item()
		// The segments of an object that wasn't uploaded in parts are in part 0.
		if item.PartNumber == 0 {
			continue
		}
		part := objectlayer.ObjectPart{PartNumber: int(item.PartNumber), Offset: offset, Size: item.Size}
		if len(item.Checksum) > 0 && layer.compatibilityConfig.ObjectChecksums {
			part.Checksum = objectlayer.Checksum{Algorithm: algorithm, Value: string(item.Checksum)}
		}
		parts = append(parts, part)
		offset += item.Size
	}
	return object, parts, iter.Err()
}

// convertReadError is ConvertError for reads of a single object. The
// satellite only refuses such reads as not allowed when the requested version
// is a delete marker.
//
// TODO: no Last-Modified for the marker and nothing for a latest delete
// marker (the satellite reports that as object not found); both need the
// satellite to return marker details or an extra version listing.
func convertReadError(err error, bucket, object, versionID string) error {
	if errors.Is(err, versioned.ErrMethodNotAllowed) {
		return DeleteMarkerError{
			MethodNotAllowed: objectlayer.MethodNotAllowed{Bucket: bucket, Object: object},
			VersionID:        versionID,
		}
	}
	return ConvertError(err, bucket, object)
}

func (layer *gatewayLayer) PutObject(ctx context.Context, bucket, object string, data *objectlayer.PutObjReader, opts objectlayer.ObjectOptions) (objInfo objectlayer.ObjectInfo, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucket); err != nil {
		return objectlayer.ObjectInfo{}, objectlayer.BucketNameInvalid{Bucket: bucket}
	}

	if len(object) > memory.KiB.Int() { // https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html
		return objectlayer.ObjectInfo{}, objectlayer.ObjectNameTooLong{Bucket: bucket, Object: object}
	}

	if storageClass, ok := opts.UserDefined[xhttp.AmzStorageClass]; ok && storageClass != storageclass.STANDARD {
		return objectlayer.ObjectInfo{}, objectlayer.NotImplemented{Message: "PutObject (storage class)"}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return objectlayer.ObjectInfo{}, err
	}

	if data == nil {
		data = objectlayer.NewPutObjReader(emptyData{}, 0)
	}

	e, err := parseTTL(opts.UserDefined)
	if err != nil {
		return objectlayer.ObjectInfo{}, ErrInvalidTTL
	}

	var retention metaclient.Retention
	if opts.Retention != nil {
		retMode, err := parseRetentionMode(opts.Retention.Mode)
		if err != nil {
			return objectlayer.ObjectInfo{}, err
		}

		retention.Mode = retMode
		retention.RetainUntil = opts.Retention.RetainUntilDate.Time
	}
	legalHold := false
	if opts.LegalHold != nil {
		legalHold, err = parseLegalHoldStatus(*opts.LegalHold)
		if err != nil {
			return objectlayer.ObjectInfo{}, ConvertError(err, bucket, object)
		}
	}

	if err := verifyIfNoneMatch(opts.IfNoneMatch); err != nil {
		return objectlayer.ObjectInfo{}, err
	}

	upload, err := versioned.UploadObject(ctx, project, bucket, object, &metaclient.UploadOptions{
		Expires:     e,
		Retention:   retention,
		LegalHold:   legalHold,
		IfNoneMatch: opts.IfNoneMatch,
	})
	if err != nil {
		return objectlayer.ObjectInfo{}, ConvertError(err, bucket, object)
	}

	requestedChecksum := opts.ChecksumAlgorithm
	if !layer.compatibilityConfig.ObjectChecksums {
		requestedChecksum = objectlayer.ChecksumAlgorithmNone
	}
	checksum := objectlayer.NewPutChecksum(data, requestedChecksum, layer.defaultChecksumAlgorithm)

	size, err := sync2.Copy(ctx, upload, checksum.Reader())
	if err != nil {
		abortErr := upload.Abort()
		err = errs.Combine(err, abortErr)
		return objectlayer.ObjectInfo{}, ConvertError(err, bucket, object)
	}

	lengthRange := opts.PostPolicy.Conditions.ContentLengthRange
	if lengthRange.Valid {
		// The size error is returned alone, so that minio's handlers, which match errors by their
		// type, answer it. The layer has no logger, so a failed abort is only counted.
		if size < lengthRange.Min {
			if upload.Abort() != nil {
				mon.Event("PutObject_abort_failed")
			}
			return objectlayer.ObjectInfo{}, objectlayer.ObjectTooSmall{}
		}

		if size > lengthRange.Max {
			if upload.Abort() != nil {
				mon.Event("PutObject_abort_failed")
			}
			return objectlayer.ObjectInfo{}, objectlayer.ObjectTooLarge{}
		}
	}

	if tagsStr, ok := opts.UserDefined[xhttp.AmzObjectTagging]; ok {
		opts.UserDefined["s3:tags"] = tagsStr
		delete(opts.UserDefined, xhttp.AmzObjectTagging)
	}

	eTag, err := data.MD5HexString()
	if err != nil {
		err = errs.Combine(err, upload.Abort())
		return objectlayer.ObjectInfo{}, ConvertError(err, bucket, object)
	}

	err = upload.SetETag(ctx, []byte(eTag))
	if err != nil {
		abortErr := upload.Abort()
		err = errs.Combine(err, abortErr)
		return objectlayer.ObjectInfo{}, ConvertError(err, bucket, object)
	}

	objectChecksum, err := checksum.Checksum()
	if err != nil {
		err = errs.Combine(err, upload.Abort())
		return objectlayer.ObjectInfo{}, ConvertError(err, bucket, object)
	}
	if objectChecksum.Algorithm != objectlayer.ChecksumAlgorithmNone {
		err = upload.SetChecksum(metaclient.ObjectChecksum{
			Algorithm: checksumAlgorithmToStorj[objectChecksum.Algorithm],
			Value:     []byte(objectChecksum.Value),
		})
		if err != nil {
			err = errs.Combine(err, upload.Abort())
			return objectlayer.ObjectInfo{}, ConvertError(err, bucket, object)
		}
	}

	err = upload.SetCustomMetadata(ctx, opts.UserDefined)
	if err != nil {
		abortErr := upload.Abort()
		err = errs.Combine(err, abortErr)
		return objectlayer.ObjectInfo{}, ConvertError(err, bucket, object)
	}

	err = upload.Commit()
	if err != nil {
		return objectlayer.ObjectInfo{}, ConvertError(err, bucket, object)
	}

	return layer.minioVersionedObjectInfo(bucket, upload.Info()), nil
}

func (layer *gatewayLayer) CopyObject(ctx context.Context, srcBucket, srcObject, destBucket, destObject string, srcInfo objectlayer.ObjectInfo, srcOpts, destOpts objectlayer.ObjectOptions) (objInfo objectlayer.ObjectInfo, err error) {
	defer mon.Task()(&ctx)(&err)

	// S3 doesn't support destination VersionID but let's handle this just in case
	if destOpts.VersionID != "" {
		return objectlayer.ObjectInfo{}, objectlayer.NotImplemented{}
	}

	srcAndDestSame := srcBucket == destBucket && srcObject == destObject

	if layer.compatibilityConfig.DisableCopyObject && !srcAndDestSame {
		return objectlayer.ObjectInfo{}, objectlayer.NotImplemented{Message: "CopyObject"}
	}

	if len(destObject) > memory.KiB.Int() { // https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html
		return objectlayer.ObjectInfo{}, objectlayer.ObjectNameTooLong{Bucket: destBucket, Object: destObject}
	}

	if storageClass, ok := srcInfo.UserDefined[xhttp.AmzStorageClass]; ok && storageClass != storageclass.STANDARD {
		return objectlayer.ObjectInfo{}, objectlayer.NotImplemented{Message: "CopyObject (storage class)"}
	}

	switch {
	case srcObject == "":
		return objectlayer.ObjectInfo{}, objectlayer.ObjectNameInvalid{Bucket: srcBucket}
	case destObject == "":
		return objectlayer.ObjectInfo{}, objectlayer.ObjectNameInvalid{Bucket: destBucket}
	}

	if err := ValidateBucket(ctx, srcBucket); err != nil {
		return objectlayer.ObjectInfo{}, objectlayer.BucketNameInvalid{Bucket: srcBucket}
	}
	if err := ValidateBucket(ctx, destBucket); err != nil {
		return objectlayer.ObjectInfo{}, objectlayer.BucketNameInvalid{Bucket: destBucket}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return objectlayer.ObjectInfo{}, err
	}

	// Without object checksums, a requested algorithm is ignored, as it was before they existed.
	expectedChecksum := storj.ObjectChecksumAlgorithmNone
	if layer.compatibilityConfig.ObjectChecksums && destOpts.ChecksumAlgorithm != objectlayer.ChecksumAlgorithmNone {
		expectedChecksum = checksumAlgorithmToStorj[destOpts.ChecksumAlgorithm]
	}

	if srcAndDestSame && srcInfo.VersionID == "" {
		// TODO this should be removed and implemented on satellite side
		_, err = project.StatBucket(ctx, srcBucket)
		if err != nil {
			return objectlayer.ObjectInfo{}, ConvertError(err, srcBucket, "")
		}

		// Source and destination are the same. Do nothing, apart from ensuring
		// metadata is updated. Tools like rclone sync use CopyObject with the
		// same source and destination as a way of updating existing metadata
		// like last modified date/time, as there's no S3 endpoint for
		// manipulating existing object's metadata.
		info, err := versioned.StatObject(ctx, project, srcBucket, srcObject, nil)
		if err != nil {
			return objectlayer.ObjectInfo{}, ConvertError(err, srcBucket, srcObject)
		}
		if expectedChecksum != storj.ObjectChecksumAlgorithmNone && expectedChecksum != info.Checksum.Algorithm {
			return objectlayer.ObjectInfo{}, objectlayer.ErrCopyChecksumAlgorithm
		}

		// The destination is the source, so it exists and If-None-Match: * can't hold.
		if err := verifyIfNoneMatch(destOpts.IfNoneMatch); err != nil {
			return objectlayer.ObjectInfo{}, err
		}
		if len(destOpts.IfNoneMatch) > 0 {
			return objectlayer.ObjectInfo{}, ErrFailedPrecondition
		}

		upsertObjectMetadata(srcInfo.UserDefined, info.Custom)

		err = versioned.UpdateObjectMetadata(ctx, project, srcBucket, srcObject, metaclient.ObjectUserData{
			Custom:   srcInfo.UserDefined,
			ETag:     info.ETag,
			Checksum: info.Checksum,
		})
		if err != nil {
			return objectlayer.ObjectInfo{}, ConvertError(err, srcBucket, srcObject)
		}

		return srcInfo, nil
	}

	version, err := decodeVersionID(srcInfo.VersionID)
	if err != nil {
		return objectlayer.ObjectInfo{}, ConvertError(err, srcBucket, srcObject)
	}

	var retention metaclient.Retention
	if destOpts.Retention != nil {
		var mode storj.RetentionMode
		switch destOpts.Retention.Mode {
		case objectlock.RetCompliance:
			mode = storj.ComplianceMode
		case objectlock.RetGovernance:
			mode = storj.GovernanceMode
		default:
			return objectlayer.ObjectInfo{}, objectlock.ErrUnknownWORMModeDirective
		}
		retention = metaclient.Retention{
			Mode:        mode,
			RetainUntil: destOpts.Retention.RetainUntilDate.Time,
		}
	}

	if err := verifyIfNoneMatch(destOpts.IfNoneMatch); err != nil {
		return objectlayer.ObjectInfo{}, err
	}

	object, err := versioned.CopyObject(ctx, project, srcBucket, srcObject, version, destBucket, destObject, versioned.CopyObjectOptions{
		Retention:                 retention,
		LegalHold:                 destOpts.LegalHold != nil && *destOpts.LegalHold == objectlock.LegalHoldOn,
		IfNoneMatch:               destOpts.IfNoneMatch,
		ExpectedChecksumAlgorithm: expectedChecksum,
	})
	if err != nil {
		// TODO how we can improve it, its ugly
		if errors.Is(err, uplink.ErrBucketNotFound) {
			if strings.Contains(err.Error(), srcBucket) {
				return objectlayer.ObjectInfo{}, objectlayer.BucketNotFound{Bucket: srcBucket}
			} else if strings.Contains(err.Error(), destBucket) {
				return objectlayer.ObjectInfo{}, objectlayer.BucketNotFound{Bucket: destBucket}
			}
		}
		return objectlayer.ObjectInfo{}, ConvertError(err, destBucket, destObject)
	}

	// TODO most probably we need better condition
	if len(srcInfo.UserDefined) > 0 {
		// TODO currently we need to set metadata as a separate step because we
		// don't have a solution to not override ETag stored in custom metadata
		upsertObjectMetadata(srcInfo.UserDefined, object.Custom)

		err = versioned.UpdateObjectMetadata(ctx, project, destBucket, destObject, metaclient.ObjectUserData{
			Custom:   srcInfo.UserDefined,
			ETag:     object.ETag,
			Checksum: object.Checksum,
		})
		if err != nil {
			return objectlayer.ObjectInfo{}, ConvertError(err, destBucket, destObject)
		}
		object.Custom = uplink.CustomMetadata(srcInfo.UserDefined)
	}

	return layer.minioVersionedObjectInfo(destBucket, object), nil
}

func (layer *gatewayLayer) DeleteObject(ctx context.Context, bucket, objectPath string, opts objectlayer.ObjectOptions) (objInfo objectlayer.ObjectInfo, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucket); err != nil {
		return objectlayer.ObjectInfo{}, objectlayer.BucketNameInvalid{Bucket: bucket}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return objectlayer.ObjectInfo{}, err
	}

	version, err := decodeVersionID(opts.VersionID)
	if err != nil {
		return objectlayer.ObjectInfo{}, ConvertError(err, bucket, objectPath)
	}

	delOpts := &metaclient.DeleteObjectOptions{BypassGovernanceRetention: opts.BypassGovernanceRetention}
	object, err := versioned.DeleteObject(ctx, project, bucket, objectPath, version, delOpts)
	if err != nil {
		return objectlayer.ObjectInfo{}, ConvertError(err, bucket, objectPath)
	}

	if object == nil {
		// TODO this should be removed and implemented on satellite side.
		//
		// This call needs to occur with DeleteObject call, because project.DeleteObject
		// will return a nil error for a missing bucket. To maintain consistency,
		// we need to manually check if the bucket exists.
		_, err = project.StatBucket(ctx, bucket)
		if err != nil {
			return objectlayer.ObjectInfo{}, ConvertError(err, bucket, objectPath)
		}
	}

	return layer.minioVersionedObjectInfo(bucket, object), nil
}

func (layer *gatewayLayer) DeleteObjects(ctx context.Context, bucket string, objects []objectlayer.ObjectToDelete, opts objectlayer.ObjectOptions) (deletedObjects []objectlayer.DeletedObject, deleteErrors []objectlayer.DeleteObjectsError, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucket); err != nil {
		return nil, nil, objectlayer.BucketNameInvalid{Bucket: bucket}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return nil, nil, err
	}

	items := make([]versioned.DeleteObjectsItem, 0, len(objects))
	for _, object := range objects {
		version, err := decodeVersionID(object.VersionID)
		if err != nil {
			return nil, nil, ErrObjectVersionInvalid
		}
		items = append(items, metaclient.DeleteObjectsItem{
			ObjectKey: object.ObjectName,
			Version:   version,
		})
	}

	results, err := versioned.DeleteObjects(ctx, project, bucket, items, &metaclient.DeleteObjectsOptions{
		BypassGovernanceRetention: opts.BypassGovernanceRetention,
		Quiet:                     opts.Quiet,
	})
	if err != nil {
		if errors.Is(err, versioned.ErrDeleteObjectsUnimplemented) {
			deletedObjects, deleteErrors = layer.deleteObjectsFallback(ctx, bucket, objects, opts)
			return deletedObjects, deleteErrors, nil
		}
		return nil, nil, ConvertError(err, bucket, "")
	}

	var numErrs int
	for _, result := range results {
		if result.Status != storj.DeleteObjectsStatusNotFound && result.Status != storj.DeleteObjectsStatusOK {
			numErrs++
		}
	}

	deletedObjects = make([]objectlayer.DeletedObject, 0, len(results)-numErrs)
	deleteErrors = make([]objectlayer.DeleteObjectsError, 0, numErrs)
	for _, result := range results {
		switch result.Status {
		case storj.DeleteObjectsStatusOK:
			deleted := objectlayer.DeletedObject{
				ObjectName: result.ObjectKey,
			}
			if result.Removed != nil {
				if result.Removed.IsDeleteMarker {
					deleted.DeleteMarker = true
					deleted.DeleteMarkerVersionID = encodeVersionID(result.Removed.Version)
				}
				deleted.VersionID = encodeVersionID(result.Removed.Version)
			}
			if result.Marker != nil {
				deleted.DeleteMarker = true
				deleted.DeleteMarkerVersionID = encodeVersionID(result.Marker.Version)
			}
			deletedObjects = append(deletedObjects, deleted)
		case storj.DeleteObjectsStatusNotFound:
			deletedObjects = append(deletedObjects, objectlayer.DeletedObject{
				ObjectName: result.ObjectKey,
				VersionID:  encodeVersionID(result.RequestedVersion),
			})
		default:
			deleteErrors = append(deleteErrors, objectlayer.DeleteObjectsError{
				ObjectName: result.ObjectKey,
				VersionID:  encodeVersionID(result.RequestedVersion),
				Error:      convertDeleteObjectsStatus(result.Status),
			})
		}
	}

	return deletedObjects, deleteErrors, nil
}

func convertDeleteObjectsStatus(status storj.DeleteObjectsStatus) error {
	switch status {
	case storj.DeleteObjectsStatusLocked:
		return ErrObjectProtected
	case storj.DeleteObjectsStatusUnauthorized:
		return ErrAccessDenied
	default:
		return ErrInternalError
	}
}

func (layer *gatewayLayer) deleteObjectsFallback(ctx context.Context, bucket string, objects []objectlayer.ObjectToDelete, opts objectlayer.ObjectOptions) ([]objectlayer.DeletedObject, []objectlayer.DeleteObjectsError) {
	deletedObjects, deleteErrors := make([]objectlayer.DeletedObject, 0, len(objects)), make([]objectlayer.DeleteObjectsError, 0, len(objects))

	limiter := sync2.NewLimiter(layer.compatibilityConfig.DeleteObjectsConcurrency)

	type deleteResult struct {
		index       int
		deleted     *objectlayer.DeletedObject
		deleteError *objectlayer.DeleteObjectsError
	}

	finished := make(map[int]struct{}, len(objects))
	resultCh := make(chan deleteResult)

	go func() {
		defer close(resultCh)

		for i, object := range objects {
			opts := opts
			opts.VersionID = object.VersionID

			limiter.Go(ctx, func() {
				deleted, deleteError := layer.deleteObjectsFallbackSingle(ctx, bucket, object, opts)
				resultCh <- deleteResult{
					index:       i,
					deleted:     deleted,
					deleteError: deleteError,
				}
			})
		}

		limiter.Wait()
	}()

	for result := range resultCh {
		if result.deleteError != nil {
			deleteErrors = append(deleteErrors, *result.deleteError)
		} else if result.deleted != nil {
			deletedObjects = append(deletedObjects, *result.deleted)
		}
		finished[result.index] = struct{}{}
	}

	if ctx.Err() != nil {
		for i, object := range objects {
			if _, ok := finished[i]; !ok {
				deleteErrors = append(deleteErrors, objectlayer.DeleteObjectsError{
					ObjectName: object.ObjectName,
					VersionID:  object.VersionID,
					Error:      objectlayer.OperationTimedOut{},
				})
			}
		}
	}

	return deletedObjects, deleteErrors
}

func (layer *gatewayLayer) deleteObjectsFallbackSingle(ctx context.Context, bucket string, object objectlayer.ObjectToDelete, opts objectlayer.ObjectOptions) (*objectlayer.DeletedObject, *objectlayer.DeleteObjectsError) {
	info, err := layer.DeleteObject(ctx, bucket, object.ObjectName, opts)
	if err != nil && !errors.As(err, &objectlayer.ObjectNotFound{}) {
		return nil, &objectlayer.DeleteObjectsError{
			ObjectName: object.ObjectName,
			VersionID:  object.VersionID,
			Error:      ConvertError(err, bucket, object.ObjectName),
		}
	}

	deleted := &objectlayer.DeletedObject{
		ObjectName:   object.ObjectName,
		VersionID:    info.VersionID,
		DeleteMarker: info.DeleteMarker,
	}
	if deleted.DeleteMarker {
		deleted.DeleteMarkerVersionID = info.VersionID
	}

	return deleted, nil
}

func (layer *gatewayLayer) IsTaggingSupported() bool {
	return true
}

func (layer *gatewayLayer) PutObjectTags(ctx context.Context, bucket, objectPath string, tags string, opts objectlayer.ObjectOptions) (_ objectlayer.ObjectInfo, err error) {
	defer mon.Task()(&ctx)(&err)

	// TODO(ver): not implemented yet
	if opts.VersionID != "" {
		return objectlayer.ObjectInfo{}, objectlayer.NotImplemented{}
	}

	if err := ValidateBucket(ctx, bucket); err != nil {
		return objectlayer.ObjectInfo{}, objectlayer.BucketNameInvalid{Bucket: bucket}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return objectlayer.ObjectInfo{}, err
	}

	object, err := versioned.StatObject(ctx, project, bucket, objectPath, nil)
	if err != nil {
		// TODO this should be removed and implemented on satellite side
		err = checkBucketError(ctx, project, bucket, objectPath, err)
		return objectlayer.ObjectInfo{}, ConvertError(err, bucket, objectPath)
	}

	if _, ok := object.Custom["s3:tags"]; !ok && tags == "" {
		return layer.minioVersionedObjectInfo(bucket, object), nil
	}

	newMetadata := object.Custom.Clone()
	if tags == "" {
		delete(newMetadata, "s3:tags")
	} else {
		newMetadata["s3:tags"] = tags
	}

	err = versioned.UpdateObjectMetadata(ctx, project, bucket, objectPath, metaclient.ObjectUserData{
		Custom:   newMetadata,
		ETag:     object.ETag,
		Checksum: object.Checksum,
	})
	if err != nil {
		return objectlayer.ObjectInfo{}, ConvertError(err, bucket, objectPath)
	}

	return layer.minioVersionedObjectInfo(bucket, object), nil
}

func (layer *gatewayLayer) GetObjectTags(ctx context.Context, bucket, objectPath string, opts objectlayer.ObjectOptions) (t *tags.Tags, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucket); err != nil {
		return nil, objectlayer.BucketNameInvalid{Bucket: bucket}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return nil, err
	}

	version, err := decodeVersionID(opts.VersionID)
	if err != nil {
		return nil, ConvertError(err, bucket, objectPath)
	}

	object, err := versioned.StatObject(ctx, project, bucket, objectPath, version)
	if err != nil {
		// TODO this should be removed and implemented on satellite side
		err = checkBucketError(ctx, project, bucket, objectPath, err)
		return nil, ConvertError(err, bucket, objectPath)
	}

	t, err = tags.ParseObjectTags(object.Custom["s3:tags"])
	if err != nil {
		return nil, ConvertError(err, bucket, objectPath)
	}

	return t, nil
}

func (layer *gatewayLayer) DeleteObjectTags(ctx context.Context, bucket, objectPath string, opts objectlayer.ObjectOptions) (_ objectlayer.ObjectInfo, err error) {
	defer mon.Task()(&ctx)(&err)

	// TODO(ver): not implemented yet
	if opts.VersionID != "" {
		return objectlayer.ObjectInfo{}, objectlayer.NotImplemented{}
	}

	if err := ValidateBucket(ctx, bucket); err != nil {
		return objectlayer.ObjectInfo{}, objectlayer.BucketNameInvalid{Bucket: bucket}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return objectlayer.ObjectInfo{}, err
	}

	object, err := versioned.StatObject(ctx, project, bucket, objectPath, nil)
	if err != nil {
		// TODO this should be removed and implemented on satellite side
		err = checkBucketError(ctx, project, bucket, objectPath, err)
		return objectlayer.ObjectInfo{}, ConvertError(err, bucket, objectPath)
	}

	if _, ok := object.Custom["s3:tags"]; !ok {
		return layer.minioVersionedObjectInfo(bucket, object), nil
	}

	newMetadata := object.Custom.Clone()
	delete(newMetadata, "s3:tags")

	err = versioned.UpdateObjectMetadata(ctx, project, bucket, objectPath, metaclient.ObjectUserData{
		Custom:   newMetadata,
		ETag:     object.ETag,
		Checksum: object.Checksum,
	})
	if err != nil {
		return objectlayer.ObjectInfo{}, ConvertError(err, bucket, objectPath)
	}

	return layer.minioVersionedObjectInfo(bucket, object), nil
}

// GetBucketVersioning retrieves versioning configuration of a bucket.
func (layer *gatewayLayer) GetBucketVersioning(ctx context.Context, bucketName string) (_ *versioning.Versioning, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucketName); err != nil {
		return nil, objectlayer.BucketNameInvalid{Bucket: bucketName}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return nil, err
	}

	state, err := bucket.GetBucketVersioning(ctx, project, bucketName)
	if err != nil {
		return nil, ConvertError(err, bucketName, "")
	}

	// TODO(ver): replace magic numbers with consts on libuplink side
	v := &versioning.Versioning{}
	switch state {
	case 2:
		v.Status = versioning.Enabled
	case 3:
		v.Status = versioning.Suspended
	}

	return v, nil
}

// SetBucketVersioning enables/suspends versioning for a bucket.
func (layer *gatewayLayer) SetBucketVersioning(ctx context.Context, bucketName string, v *versioning.Versioning) (err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucketName); err != nil {
		return objectlayer.BucketNameInvalid{Bucket: bucketName}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return err
	}

	versioning := true
	if v.Suspended() {
		versioning = false

		// TODO(ver): workaround for not being able to change from unversionded to suspended
		// https://github.com/storj/storj/issues/6591
		state, err := bucket.GetBucketVersioning(ctx, project, bucketName)
		if err != nil {
			return ConvertError(err, bucketName, "")
		}

		if state == 1 {
			err = bucket.SetBucketVersioning(ctx, project, bucketName, true)
			if err != nil {
				return ConvertError(err, bucketName, "")
			}
		}
	}

	err = bucket.SetBucketVersioning(ctx, project, bucketName, versioning)
	if err != nil {
		return ConvertError(err, bucketName, "")
	}

	return nil
}

// GetObjectLegalHold retrieves object lock legal hold configuration of an object.
func (layer *gatewayLayer) GetObjectLegalHold(ctx context.Context, bucketName, object, version string) (_ *objectlock.ObjectLegalHold, err error) {
	defer mon.Task()(&ctx)(&err)

	if err = ValidateBucket(ctx, bucketName); err != nil {
		return nil, objectlayer.BucketNameInvalid{Bucket: bucketName}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return nil, ConvertError(err, bucketName, object)
	}

	versionID, err := decodeVersionID(version)
	if err != nil {
		return nil, ConvertError(err, bucketName, object)
	}

	enabled, err := versioned.GetObjectLegalHold(ctx, project, bucketName, object, versionID)
	if err != nil {
		return nil, ConvertError(err, bucketName, object)
	}

	lh := &objectlock.ObjectLegalHold{
		Status: toMinioLegalHoldStatus(enabled),
	}

	return lh, nil
}

// SetObjectLegalHold sets object lock legal hold configuration for an object.
func (layer *gatewayLayer) SetObjectLegalHold(ctx context.Context, bucketName, object, version string, lh *objectlock.ObjectLegalHold) (err error) {
	defer mon.Task()(&ctx)(&err)

	if err = ValidateBucket(ctx, bucketName); err != nil {
		return objectlayer.BucketNameInvalid{Bucket: bucketName}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return ConvertError(err, bucketName, object)
	}

	versionID, err := decodeVersionID(version)
	if err != nil {
		return ConvertError(err, bucketName, object)
	}

	enabled, err := parseLegalHoldStatus(lh.Status)
	if err != nil {
		return ConvertError(err, bucketName, object)
	}

	err = versioned.SetObjectLegalHold(ctx, project, bucketName, object, versionID, enabled)

	return ConvertError(err, bucketName, object)
}

// GetObjectRetention retrieves object lock configuration of an object.
func (layer *gatewayLayer) GetObjectRetention(ctx context.Context, bucketName, object, version string) (_ *objectlock.ObjectRetention, err error) {
	defer mon.Task()(&ctx)(&err)

	if err = ValidateBucket(ctx, bucketName); err != nil {
		return nil, objectlayer.BucketNameInvalid{Bucket: bucketName}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return nil, ConvertError(err, bucketName, object)
	}

	versionID, err := decodeVersionID(version)
	if err != nil {
		return nil, ConvertError(err, bucketName, object)
	}

	retention, err := versioned.GetObjectRetention(ctx, project, bucketName, object, versionID)
	if err != nil {
		return nil, ConvertError(err, bucketName, object)
	}

	r := &objectlock.ObjectRetention{
		Mode: toMinioRetentionMode(retention.Mode),
		RetainUntilDate: objectlock.RetentionDate{
			Time: retention.RetainUntil,
		},
	}

	return r, nil
}

// SetObjectRetention sets object lock configuration for an object.
func (layer *gatewayLayer) SetObjectRetention(ctx context.Context, bucketName, object, version string, opts objectlayer.ObjectOptions) (err error) {
	defer mon.Task()(&ctx)(&err)

	if err = ValidateBucket(ctx, bucketName); err != nil {
		return objectlayer.BucketNameInvalid{Bucket: bucketName}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return ConvertError(err, bucketName, object)
	}

	var retention metaclient.Retention
	if opts.Retention != nil {
		retMode, err := parseRetentionMode(opts.Retention.Mode)
		if err != nil {
			return err
		}

		retention.Mode = retMode
		retention.RetainUntil = opts.Retention.RetainUntilDate.Time
	}

	versionID, err := decodeVersionID(version)
	if err != nil {
		return ConvertError(err, bucketName, object)
	}

	err = versioned.SetObjectRetention(ctx, project, bucketName, object, versionID, retention, &metaclient.SetObjectRetentionOptions{
		BypassGovernanceRetention: opts.BypassGovernanceRetention,
	})
	return ConvertError(err, bucketName, object)
}

// GetBucketTagging retrieves tags for a bucket.
func (layer *gatewayLayer) GetBucketTagging(ctx context.Context, bucketName string) (_ *tags.Tags, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucketName); err != nil {
		return nil, objectlayer.BucketNameInvalid{Bucket: bucketName}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return nil, ConvertError(err, bucketName, "")
	}

	bucketTags, err := bucket.GetBucketTagging(ctx, project, bucketName)
	if err != nil {
		return nil, ConvertError(err, bucketName, "")
	}

	parsedTags, err := convertToMinioBucketTags(bucketTags)
	if err != nil {
		return nil, ConvertError(err, bucketName, "")
	}

	return parsedTags, nil
}

// SetBucketTagging sets tags for a bucket.
func (layer *gatewayLayer) SetBucketTagging(ctx context.Context, bucketName string, tags *tags.Tags) (err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucketName); err != nil {
		return objectlayer.BucketNameInvalid{Bucket: bucketName}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return ConvertError(err, bucketName, "")
	}

	if err := bucket.SetBucketTagging(ctx, project, bucketName, convertToUplinkBucketTags(tags)); err != nil {
		return ConvertError(err, bucketName, "")
	}

	return nil
}

func convertToMinioBucketTags(t []bucket.Tag) (*tags.Tags, error) {
	if len(t) == 0 {
		return nil, nil
	}

	tagMap := make(map[string]string, len(t))
	for _, tag := range t {
		tagMap[tag.Key] = tag.Value
	}

	return tags.MapToBucketTags(tagMap)
}

func convertToUplinkBucketTags(t *tags.Tags) (bucketTags []bucket.Tag) {
	if t == nil {
		return nil
	}
	for k, v := range t.ToMap() {
		bucketTags = append(bucketTags, bucket.Tag{
			Key:   k,
			Value: v,
		})
	}
	return bucketTags
}

// IsNotificationSupported returns whether bucket notification is supported.
func (layer *gatewayLayer) IsNotificationSupported() bool {
	return true
}

// GetBucketNotificationConfig retrieves notification configuration for a bucket.
func (layer *gatewayLayer) GetBucketNotificationConfig(ctx context.Context, bucketName string) (_ *event.Config, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucketName); err != nil {
		return nil, objectlayer.BucketNameInvalid{Bucket: bucketName}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return nil, ConvertError(err, bucketName, "")
	}

	config, err := bucket.GetBucketNotificationConfiguration(ctx, project, bucketName)
	if err != nil {
		return nil, ConvertError(err, bucketName, "")
	}

	// Convert from metaclient to MinIO event.Config
	result, err := convertToMinioEventConfig(config)
	if err != nil {
		return nil, ConvertError(err, bucketName, "")
	}
	return result, nil
}

// SetBucketNotificationConfig sets notification configuration for a bucket.
func (layer *gatewayLayer) SetBucketNotificationConfig(ctx context.Context, bucketName string, config *event.Config) (err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucketName); err != nil {
		return objectlayer.BucketNameInvalid{Bucket: bucketName}
	}

	if config != nil {
		// Validate that only Google Pub/Sub (Topic) destinations are used
		// Reject SQS queues and Lambda functions
		if len(config.QueueList) > 0 || len(config.LambdaList) > 0 {
			return objectlayer.NotImplemented{
				Message: "SQS queues and Lambda functions are not supported. Only Google Pub/Sub topic destinations are allowed.",
			}
		}
		// Only a single Topic destination is supported
		if len(config.TopicList) > 1 {
			return objectlayer.InvalidArgument{
				Bucket: bucketName,
				Err:    errs.New("only a single topic destination is supported per bucket"),
			}
		}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return ConvertError(err, bucketName, "")
	}

	// Convert from MinIO event.Config to metaclient
	uplinkConfig := convertFromMinioEventConfig(config)

	if err := bucket.SetBucketNotificationConfiguration(ctx, project, bucketName, uplinkConfig); err != nil {
		return ConvertError(err, bucketName, "")
	}

	return nil
}

func convertToMinioEventConfig(config *metaclient.BucketNotificationConfiguration) (*event.Config, error) {
	if config == nil {
		return &event.Config{}, nil
	}

	// Parse topic name in Google Pub/Sub format: projects/PROJECT_ID/topics/TOPIC_ID
	arn := event.ARN{}
	if config.TopicName == "@log" {
		arn.ResourceID = config.TopicName
	} else {
		parts := strings.Split(config.TopicName, "/")
		if len(parts) != 4 || parts[0] != "projects" || parts[2] != "topics" {
			return nil, errs.New("invalid GCP Pub/Sub topic name format: %q, expected projects/PROJECT_ID/topics/TOPIC_ID", config.TopicName)
		}
		arn.AccountID = parts[1]
		arn.ResourceID = parts[3]
	}

	// Convert events to MinIO event.Name
	var events []event.Name
	for _, e := range config.Events {
		name, err := event.ParseName(e)
		if err != nil {
			return nil, err
		}
		events = append(events, name)
	}

	// Create filter rules
	var filterRules []event.FilterRule
	if config.FilterRule.Prefix != "" {
		filterRules = append(filterRules, event.FilterRule{
			Name:  "prefix",
			Value: config.FilterRule.Prefix,
		})
	}
	if config.FilterRule.Suffix != "" {
		filterRules = append(filterRules, event.FilterRule{
			Name:  "suffix",
			Value: config.FilterRule.Suffix,
		})
	}

	topic := event.Topic{}
	topic.ID = config.ID
	topic.ARN = arn
	topic.Events = events
	topic.Filter = event.S3Key{
		RuleList: event.FilterRuleList{
			Rules: filterRules,
		},
	}

	return &event.Config{
		TopicList: []event.Topic{topic},
	}, nil
}

func convertFromMinioEventConfig(config *event.Config) *metaclient.BucketNotificationConfiguration {
	if config == nil || len(config.TopicList) == 0 {
		// Empty config means delete
		return nil
	}

	// Take the first topic configuration. Only one is supported.
	topic := config.TopicList[0]
	var topicName string
	switch topic.ARN.ResourceID {
	case "@log":
		topicName = topic.ARN.ResourceID
	default:
		topicName = "projects/" + topic.ARN.AccountID + "/topics/" + topic.ARN.ResourceID
	}

	// Convert events from MinIO event.Name to strings
	events := make([]string, len(topic.Events))
	for i, e := range topic.Events {
		events[i] = e.String()
	}

	// Extract filter rules from RuleList
	var prefix, suffix string
	for _, rule := range topic.Filter.RuleList.Rules {
		switch rule.Name {
		case "prefix":
			prefix = rule.Value
		case "suffix":
			suffix = rule.Value
		}
	}

	return &metaclient.BucketNotificationConfiguration{
		ID:        topic.ID,
		TopicName: topicName,
		Events:    events,
		FilterRule: metaclient.FilterRule{
			Prefix: prefix,
			Suffix: suffix,
		},
	}
}

// emptyData is the data of an empty object.
type emptyData struct{}

func (emptyData) Read([]byte) (int, error) { return 0, io.EOF }

func (emptyData) Checksums() (map[awsig.ChecksumAlgorithm][]byte, error) {
	md5 := md5.Sum(nil)
	return map[awsig.ChecksumAlgorithm][]byte{awsig.AlgorithmMD5: md5[:]}, nil
}

// ConvertError translates Storj-specific err associated with object to
// MinIO/S3-specific error. It returns nil if err is nil.
func ConvertError(err error, bucketName, object string) error {
	if convertedErr := asObjectLockError(bucketName, object, err); convertedErr != nil {
		return convertedErr
	}
	if convertedErr := asDeleteObjectsError(err); convertedErr != nil {
		return convertedErr
	}
	if convertedErr := asBucketTaggingError(bucketName, err); convertedErr != nil {
		return convertedErr
	}

	switch {
	case err == nil:
		return nil
	case errors.Is(err, uplink.ErrBucketNameInvalid):
		return objectlayer.BucketNameInvalid{Bucket: bucketName}
	case errors.Is(err, uplink.ErrBucketAlreadyExists):
		return objectlayer.BucketAlreadyExists{Bucket: bucketName}
	case errors.Is(err, bucket.ErrInvalidPlacement):
		return ErrBucketInvalidPlacement
	case errors.Is(err, bucket.ErrConflictingPlacement):
		return ErrBucketConflictingPlacement
	case errors.Is(err, uplink.ErrBucketNotFound):
		return objectlayer.BucketNotFound{Bucket: bucketName}
	case errors.Is(err, uplink.ErrBucketNotEmpty):
		return objectlayer.BucketNotEmpty{Bucket: bucketName}
	case errors.Is(err, uplink.ErrObjectKeyInvalid):
		return objectlayer.ObjectNameInvalid{Bucket: bucketName, Object: object}
	case errors.Is(err, uplink.ErrObjectNotFound):
		return objectlayer.ObjectNotFound{Bucket: bucketName, Object: object}
	case errors.Is(err, uplink.ErrBandwidthLimitExceeded):
		return ErrBandwidthLimitExceeded
	case errors.Is(err, uplink.ErrStorageLimitExceeded):
		return ErrStorageLimitExceeded
	case errors.Is(err, uplink.ErrSegmentsLimitExceeded):
		return ErrSegmentsLimitExceeded
	case errors.Is(err, uplink.ErrPermissionDenied):
		return objectlayer.PrefixAccessDenied{Bucket: bucketName, Object: object}
	case errors.Is(err, uplink.ErrTooManyRequests):
		return ErrSlowDown
	case errors.Is(err, uplink.ErrBucketLimitExceeded):
		return ErrTooManyBuckets
	case errors.Is(err, versioned.ErrMethodNotAllowed):
		return objectlayer.MethodNotAllowed{Bucket: bucketName, Object: object}
	case errors.Is(err, versioned.ErrMetadataTooLarge):
		return ErrMetadataTooLarge
	case errors.Is(err, io.ErrUnexpectedEOF):
		// MinIO's handlers can't tell a truncated request body from a backend error, so every
		// io.ErrUnexpectedEOF is IncompleteBody. Err keeps the cause for the api package, which can.
		//
		// TODO: return the error unchanged once storj.io/minio is dropped.
		return objectlayer.IncompleteBody{Bucket: bucketName, Object: object, Err: err}
	case errors.Is(err, versioned.ErrFailedPrecondition):
		return ErrFailedPrecondition
	case errors.Is(err, versioned.ErrUnexpectedChecksumAlgorithm):
		return objectlayer.ErrCopyChecksumAlgorithm
	case errors.Is(err, versioned.ErrUnimplemented), errors.Is(err, bucket.ErrUnimplemented), errors.Is(err, versioned.ErrChecksumsUnsupported):
		return objectlayer.NotImplemented{Message: err.Error()}
	case errors.Is(err, syscall.ECONNRESET):
		// This specific error happens when the satellite shuts down or is
		// extremely busy. An event like this might happen during, e.g.
		// production deployment.
		//
		// TODO(artur): what other information we should add to the monkit
		// event?
		mon.Event("connection reset by peer")
		// There's not much we can do at this point but report that we won't
		// continue with this request.
		return objectlayer.OperationTimedOut{}
	default:
		return err
	}
}

func asObjectLockError(bucketName, object string, err error) error {
	switch {
	case noLockEnabledErr(err):
		return ErrBucketObjectLockNotEnabled
	case errors.Is(err, bucket.ErrBucketInvalidStateObjectLock):
		return ErrBucketInvalidStateObjectLock
	case errors.Is(err, bucket.ErrBucketInvalidObjectLockConfig):
		return ErrBucketInvalidObjectLockConfig
	case errors.Is(err, versioned.ErrObjectLockInvalidObjectState):
		return objectlayer.MethodNotAllowed{Bucket: bucketName, Object: object}
	case errors.Is(err, versioned.ErrRetentionNotFound):
		return ErrRetentionNotFound
	case errors.Is(err, versioned.ErrObjectProtected):
		return ErrObjectProtected
	case errors.Is(err, privateProject.ErrLockNotEnabled):
		return objectlayer.NotImplemented{Message: "Object Lock feature is not enabled"}
	default:
		return nil
	}
}

func noLockEnabledErr(err error) bool {
	return errors.Is(err, bucket.ErrBucketNoLock) ||
		errors.Is(err, versioned.ErrNoObjectLockConfiguration)
}

func asDeleteObjectsError(err error) error {
	switch {
	case errors.Is(err, versioned.ErrObjectKeyMissing):
		return ErrObjectKeyMissing
	case errors.Is(err, versioned.ErrObjectKeyTooLong):
		return ErrObjectKeyTooLong
	case errors.Is(err, versioned.ErrObjectVersionInvalid):
		return ErrObjectVersionInvalid
	case errors.Is(err, versioned.ErrDeleteObjectsNoItems):
		return ErrDeleteObjectsNoItems
	case errors.Is(err, versioned.ErrDeleteObjectsTooManyItems):
		return ErrDeleteObjectsTooManyItems
	}
	return nil
}

// asBucketTaggingError converts bucket tagging errors. For the most part, minio will already
// validate tags when parsing the request before the object API layer is called, so these
// are a fallback incase that doesn't happen.
func asBucketTaggingError(bucketName string, err error) error {
	switch {
	case errors.Is(err, bucket.ErrTagsNotFound):
		return objectlayer.BucketTaggingNotFound{Bucket: bucketName}
	case errors.Is(err, bucket.ErrTooManyTags):
		return ErrBucketTooManyTags
	case errors.Is(err, bucket.ErrTagKeyInvalid), errors.Is(err, bucket.ErrTagValueInvalid):
		return ErrBucketInvalidTag
	case errors.Is(err, bucket.ErrTagKeyDuplicate):
		return ErrBucketDuplicateTag
	}
	return nil
}

func upsertObjectMetadata(metadata map[string]string, existingMetadata uplink.CustomMetadata) {
	// if X-Amz-Metadata-Directive header is provided and is set to "REPLACE",
	// then srcInfo.UserDefined will contain new metadata from the copy request.
	// If the directive is "COPY", or undefined, the source object's metadata
	// will be contained in srcInfo.UserDefined instead. This is done by the
	// caller handler in minio.

	// if X-Amz-Tagging-Directive is set to "REPLACE", we need to set the copied
	// object's tags to the tags provided in the copy request. If the directive
	// is "COPY", or undefined, copy over any existing tags from the source
	// object.
	if td, ok := metadata[xhttp.AmzTagDirective]; ok && td == "REPLACE" {
		metadata["s3:tags"] = metadata[xhttp.AmzObjectTagging]
	} else if tags, ok := existingMetadata["s3:tags"]; ok {
		metadata["s3:tags"] = tags
	}

	delete(metadata, xhttp.AmzObjectTagging)
	delete(metadata, xhttp.AmzTagDirective)

	// if X-Amz-Metadata-Directive header is set to "REPLACE", then
	// srcInfo.UserDefined will be missing s3:etag, so make sure it's copied.
	if v, ok := existingMetadata["s3:etag"]; ok {
		metadata["s3:etag"] = v
	}
}

// checkBucketError will stat the bucket if the provided error is not nil, in
// order to check if the proper error to return is really a bucket not found
// error. If the satellite has already returned this error, do not make an
// additional check.
func checkBucketError(ctx context.Context, project *uplink.Project, bucketName, object string, err error) error {
	if err != nil && !errors.Is(err, uplink.ErrBucketNotFound) {
		_, statErr := project.StatBucket(ctx, bucketName)
		if statErr != nil {
			return ConvertError(statErr, bucketName, object)
		}
	}
	return err
}

func parseRetentionMode(mode objectlock.RetMode) (storj.RetentionMode, error) {
	switch {
	case strings.EqualFold(string(mode), string(objectlock.RetCompliance)):
		return storj.ComplianceMode, nil
	case strings.EqualFold(string(mode), string(objectlock.RetGovernance)):
		return storj.GovernanceMode, nil
	default:
		return storj.NoRetention, objectlock.ErrUnknownWORMModeDirective
	}
}

func toMinioRetentionMode(mode storj.RetentionMode) objectlock.RetMode {
	switch mode {
	case storj.ComplianceMode:
		return objectlock.RetCompliance
	case storj.GovernanceMode:
		return objectlock.RetGovernance
	default:
		return objectlock.RetMode(fmt.Sprintf("Unknown (%d)", mode))
	}
}

func parseLegalHoldStatus(status objectlock.LegalHoldStatus) (bool, error) {
	if status != objectlock.LegalHoldOff && status != objectlock.LegalHoldOn {
		return false, objectlock.ErrMalformedXML
	}

	return status == objectlock.LegalHoldOn, nil
}

func toMinioLegalHoldStatus(enabled bool) objectlock.LegalHoldStatus {
	if enabled {
		return objectlock.LegalHoldOn
	} else {
		return objectlock.LegalHoldOff
	}
}

func toMinioObjectLockConfiguration(configuration *metaclient.BucketObjectLockConfiguration) objectlock.Config {
	config := objectlock.Config{
		ObjectLockEnabled: "Enabled",
	}

	if configuration.DefaultRetention == nil || configuration.DefaultRetention.Mode == storj.NoRetention {
		return config
	}

	defaultRetention := objectlock.DefaultRetention{
		Mode: toMinioRetentionMode(configuration.DefaultRetention.Mode),
	}
	if configuration.DefaultRetention.Days > 0 {
		defaultRetention.Days = &configuration.DefaultRetention.Days
	}
	if configuration.DefaultRetention.Years > 0 {
		defaultRetention.Years = &configuration.DefaultRetention.Years
	}
	config.Rule = &struct {
		DefaultRetention objectlock.DefaultRetention `xml:"DefaultRetention"`
	}{
		DefaultRetention: defaultRetention,
	}

	return config
}

func minioObjectInfo(bucket, etag string, object *uplink.Object) objectlayer.ObjectInfo {
	if object == nil {
		object = &uplink.Object{}
	}

	contentType := ""
	for k, v := range object.Custom {
		if strings.ToLower(k) == "content-type" {
			contentType = v
			break
		}
	}
	if etag == "" {
		etag = object.Custom["s3:etag"]
	}
	return objectlayer.ObjectInfo{
		Bucket:      bucket,
		Name:        object.Key,
		Size:        object.System.ContentLength,
		ETag:        etag,
		ModTime:     object.System.Created,
		ContentType: contentType,
		UserDefined: object.Custom,
	}
}

func (layer *gatewayLayer) minioVersionedObjectInfo(bucket string, object *versioned.VersionedObject) objectlayer.ObjectInfo {
	if object == nil {
		object = &versioned.VersionedObject{}
	}

	if object.Retention != nil && object.Retention.Mode != storj.NoRetention {
		if object.Custom == nil {
			object.Custom = uplink.CustomMetadata{}
		}
		lockMode := objectlock.RetCompliance
		if object.Retention.Mode == storj.GovernanceMode {
			lockMode = objectlock.RetGovernance
		}
		object.Custom[strings.ToLower(objectlock.AmzObjectLockMode)] = string(lockMode)
		object.Custom[strings.ToLower(objectlock.AmzObjectLockRetainUntilDate)] = object.Retention.RetainUntil.Format(time.RFC3339Nano)
	}

	if object.LegalHold != nil {
		if object.Custom == nil {
			object.Custom = uplink.CustomMetadata{}
		}
		legalHoldStatus := objectlock.LegalHoldOff
		if *object.LegalHold {
			legalHoldStatus = objectlock.LegalHoldOn
		}
		object.Custom[strings.ToLower(objectlock.AmzObjectLockLegalHold)] = string(legalHoldStatus)
	}

	minioObject := minioObjectInfo(bucket, string(object.ETag), &object.Object)

	minioObject.VersionID = encodeVersionID(object.Version)
	minioObject.DeleteMarker = object.IsDeleteMarker
	minioObject.IsLatest = object.IsLatest
	// Without object checksums, stored checksums aren't reported either, like before the gateway
	// stored any.
	if algorithm, ok := checksumAlgorithmFromStorj[object.Checksum.Algorithm]; ok && layer.compatibilityConfig.ObjectChecksums {
		minioObject.Checksum = objectlayer.Checksum{
			Algorithm: algorithm,
			Composite: object.Checksum.IsComposite,
			Value:     string(object.Checksum.Value),
		}
	}

	return minioObject
}

var (
	checksumAlgorithmToStorj = map[objectlayer.ChecksumAlgorithm]storj.ObjectChecksumAlgorithm{
		objectlayer.ChecksumAlgorithmCRC32:     storj.ObjectChecksumAlgorithmCRC32,
		objectlayer.ChecksumAlgorithmCRC32C:    storj.ObjectChecksumAlgorithmCRC32C,
		objectlayer.ChecksumAlgorithmCRC64NVME: storj.ObjectChecksumAlgorithmCRC64NVME,
		objectlayer.ChecksumAlgorithmSHA1:      storj.ObjectChecksumAlgorithmSHA1,
		objectlayer.ChecksumAlgorithmSHA256:    storj.ObjectChecksumAlgorithmSHA256,
	}
	checksumAlgorithmFromStorj = invertMap(checksumAlgorithmToStorj)
)

func invertMap[K, V comparable](m map[K]V) map[V]K {
	inverted := make(map[V]K, len(m))
	for k, v := range m {
		inverted[v] = k
	}
	return inverted
}

func parseTTL(userDefined map[string]string) (time.Time, error) {
	for _, alias := range objectTTLKeyAliases {
		date, ok := userDefined[alias]
		if !ok {
			continue
		}
		switch {
		case date == "none":
			return time.Time{}, nil
		case date == "":
			return time.Time{}, nil
		case strings.HasPrefix(date, "+"):
			d, err := time.ParseDuration(date)
			return time.Now().Add(d), err
		default:
			return time.Parse(time.RFC3339, date)
		}
	}

	return time.Time{}, nil
}

// verifyIfNoneMatch verifies the requested value is correct.
// The only supported value is "*".
// Note for S3 compatibility we return 501 instead of 400 for anything unknown.
// This function should be kept in sync with metabase.(IfNoneMatch).Verify() if
// that changes.
func verifyIfNoneMatch(val []string) error {
	if len(val) == 0 {
		return nil
	}
	if len(val) > 1 || val[0] != "*" {
		return objectlayer.NotImplemented{Message: "If-None-Match only supports a single value of '*'"}
	}
	return nil
}

func decodeVersionID(versionID string) ([]byte, error) {
	if versionID == "" {
		return nil, nil
	}

	version, err := hex.DecodeString(versionID)
	return version, err
}

func encodeVersionID(version []byte) string {
	return hex.EncodeToString(version)
}
