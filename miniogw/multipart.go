// Copyright (C) 2019 Storj Labs, Inc.
// See LICENSE for copying information.

package miniogw

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/zeebo/errs"

	"storj.io/common/base58"
	"storj.io/common/encryption"
	"storj.io/common/memory"
	"storj.io/common/paths"
	"storj.io/common/storj"
	"storj.io/common/sync2"
	"storj.io/eventkit"
	"storj.io/gateway/api/objectlayer"
	"storj.io/gateway/miniogw/internal/streamidpb"
	"storj.io/minio/cmd/config/storageclass"
	xhttp "storj.io/minio/cmd/http"
	"storj.io/picobuf"
	"storj.io/uplink"
	"storj.io/uplink/private/metaclient"
	versioned "storj.io/uplink/private/object"
)

// maxSameKeyUploadsFactor times MaxUploadsLimit is the most uploads of a single key that
// ListMultipartUploads returns in a page.
const maxSameKeyUploadsFactor = 10

// ListMultipartUploads lists all multipart uploads.
func (layer *gatewayLayer) ListMultipartUploads(ctx context.Context, bucket, prefix, keyMarker, uploadIDMarker, delimiter string, maxUploads int) (result objectlayer.ListMultipartsInfo, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucket); err != nil {
		return objectlayer.ListMultipartsInfo{}, objectlayer.BucketNameInvalid{Bucket: bucket}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return objectlayer.ListMultipartsInfo{}, err
	}

	if delimiter != "" && delimiter != "/" {
		return objectlayer.ListMultipartsInfo{}, objectlayer.NotImplemented{Message: fmt.Sprintf("Unsupported delimiter: %q", delimiter)}
	}

	marker, err := layer.validateUploadIDMarker(ctx, bucket, keyMarker, uploadIDMarker)
	if err != nil {
		return objectlayer.ListMultipartsInfo{}, err
	}

	recursive := delimiter == ""

	var fetchedCount int64
	now := time.Now()
	defer func() {
		tags := ctxCredentialsToTags(ctx)
		tags = append(tags, eventkit.Int64("fetched_count", fetchedCount))
		tags = append(tags, eventkit.Duration("duration", time.Since(now)))
		tags = append(tags, eventkit.String("upload_id", uploadIDMarker))
		tags = append(tags, eventkit.Bool("recursive", recursive))
		tags = append(tags, eventkit.Int64("limit", int64(maxUploads)))
		ek.Event("ListMultipartUploads", tags...)
	}()

	limit := limitResultsWithAlignment(maxUploads, layer.compatibilityConfig.MaxUploadsLimit)

	var items []*uplink.UploadInfo
	var nextKeyMarker, nextUploadIDMarker string
	// The upload listing can start only from the bucket or from a prefix that ends with a slash.
	// A prefix in the middle of a key lists from its parent and is filtered below.
	if exhaustive := prefix != "" && !strings.HasSuffix(prefix, "/"); exhaustive {
		if limit > 0 {
			all, err := layer.exhaustiveUploads(ctx, project, bucket, prefix, keyMarker, marker, uploadIDMarker, delimiter)
			if err != nil {
				return result, convertMultipartError(err, bucket, "", "")
			}
			if len(all) > limit {
				items = all[:limit]
			} else {
				items = all
			}
			if len(all) > limit && len(items) > 0 {
				last := items[len(items)-1]
				nextKeyMarker = last.Key
				if !last.IsPrefix {
					nextUploadIDMarker = last.UploadID
				}
			}
		}
	} else {
		// With a delimiter, S3 skips the rest of the key marker's folder instead of continuing
		// inside the key marker's uploads.
		cursor := strings.TrimPrefix(keyMarker, prefix)
		if delimiter != "" && keyMarker != "" && uploadIDMarker != "" {
			folder := keyMarker + delimiter
			if commonPrefix, ok := collapseKey(prefix, delimiter, keyMarker); ok {
				folder = commonPrefix
			}
			if strings.HasPrefix(folder, prefix) {
				relative := strings.TrimPrefix(folder, prefix)
				if relative != "" {
					// The cursor is exclusive, but a folder is a prefix rather than a key, so
					// advance to the first key after every key in the folder.
					cursor = relative[:len(relative)-1] + string(relative[len(relative)-1]+1)
				}
			}
		}

		list := project.ListUploads(ctx, bucket, &uplink.ListUploadsOptions{
			Prefix:    prefix,
			Cursor:    cursor,
			Recursive: recursive,
			System:    true,
			// AWS S3 ListMultipartUploads doesn't include metadata in the response.
			// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html
			Custom: false,
		})

		// The listing's key cursor skips the uploads of keyMarker, which upload-id-marker asks to
		// continue, so fetch them separately and put them before the uploads of the keys after
		// keyMarker. The cursor only works for the whole bucket and slash-terminated prefixes.
		keyCursor := prefix == "" || strings.HasSuffix(prefix, "/")
		if limit > 0 && keyCursor && delimiter == "" && keyMarker != "" && uploadIDMarker != "" && strings.HasPrefix(keyMarker, prefix) && !strings.HasSuffix(keyMarker, "/") {
			maxItems := maxSameKeyUploadsFactor * layer.compatibilityConfig.MaxUploadsLimit
			if maxItems < limit {
				maxItems = limit
			}
			var more bool
			items, more, err = layer.uploadsAfter(ctx, project, bucket, keyMarker, marker, uploadIDMarker, maxItems)
			if err != nil {
				return result, convertMultipartError(err, bucket, "", "")
			}
			if (more || len(items) > limit) && len(items) > 0 {
				if len(items) > limit {
					items = items[:limit]
				}
				// The page ends in the middle of keyMarker's uploads, which the markers continue
				// from.
				nextKeyMarker = keyMarker
				nextUploadIDMarker = items[len(items)-1].UploadID
			}
		}

		if nextUploadIDMarker == "" {
			for len(items) < limit && list.Next() {
				items = append(items, list.Item())
			}
			if list.Err() != nil {
				return result, convertMultipartError(list.Err(), bucket, "", "")
			}

			more := list.Next()
			// The next page starts after NextKeyMarker, so a page must not end in the middle of a
			// key's uploads.
			if more && len(items) > 0 && list.Item().Key == items[len(items)-1].Key {
				key := list.Item().Key
				n := len(items)
				for n > 0 && items[n-1].Key == key {
					n--
				}
				if n > 0 {
					items = items[:n]
				} else {
					// The page holds only uploads of this key, so it ends after all of them, even when
					// there are more than maxUploads.
					//
					// The page is capped to bound the memory and satellite requests of a key with many
					// uploads. The uploads past the cap aren't listed.
					maxItems := maxSameKeyUploadsFactor * layer.compatibilityConfig.MaxUploadsLimit
					for more && list.Item().Key == key && len(items) < maxItems {
						items = append(items, list.Item())
						more = list.Next()
					}
					if more && list.Item().Key == key {
						mon.Event("ListMultipartUploads_same_key_truncated")
					}
				}
			}
			if list.Err() != nil {
				return result, convertMultipartError(list.Err(), bucket, "", "")
			}
			if more && len(items) > 0 {
				nextKeyMarker = items[len(items)-1].Key
			}
		}
		sortUploadsWithinKeys(items)
	}
	fetchedCount = int64(len(items))

	var (
		uploads  []objectlayer.MultipartInfo
		prefixes []string
	)
	for _, object := range items {
		if object.IsPrefix {
			prefixes = append(prefixes, object.Key)
			continue
		}
		info := minioMultipartInfo(bucket, object)
		// The satellite's upload IDs always decode.
		id, _ := parseUploadID(object.UploadID)
		info.Checksum, err = layer.uploadChecksum(id, bucket, object.Key, object.UploadID)
		if err != nil {
			return objectlayer.ListMultipartsInfo{}, err
		}
		uploads = append(uploads, info)
	}

	return objectlayer.ListMultipartsInfo{
		KeyMarker:          keyMarker,
		NextKeyMarker:      nextKeyMarker,
		UploadIDMarker:     uploadIDMarker,
		NextUploadIDMarker: nextUploadIDMarker,
		MaxUploads:         maxUploads,
		IsTruncated:        nextKeyMarker != "" || nextUploadIDMarker != "",
		Uploads:            uploads,
		Prefix:             prefix,
		Delimiter:          delimiter,
		CommonPrefixes:     prefixes,
	}, nil
}

// exhaustiveUploads returns the uploads and common prefixes that prefix, delimiter and the
// markers select, ordered by key and then by creation time. The upload listing can start only
// from a prefix that ends with a slash, so for other prefixes it lists the prefix's parent and
// filters here.
func (layer *gatewayLayer) exhaustiveUploads(ctx context.Context, project *uplink.Project, bucket, prefix, keyMarker string, marker *streamidpb.StreamID, uploadIDMarker, delimiter string) (entries []*uplink.UploadInfo, err error) {
	// A prefix in the middle of a key can only be listed by scanning the prefix's parent, which
	// the deadline and the exhaustive cap bound like object listing.
	if err := layer.validateListing(ctx, false, true); err != nil {
		return nil, err
	}

	parent := ""
	if i := strings.LastIndex(prefix, "/"); i >= 0 {
		parent = prefix[:i+1]
	}
	list := project.ListUploads(ctx, bucket, &uplink.ListUploadsOptions{
		Prefix:    parent,
		Recursive: true,
		System:    true,
	})

	seenPrefixes := make(map[string]struct{})
	scanned := 0
	for list.Next() {
		if scanned == layer.compatibilityConfig.MaxKeysExhaustiveLimit {
			return nil, ErrTooManyItemsToList
		}
		scanned++

		upload := list.Item()
		if !strings.HasPrefix(upload.Key, prefix) {
			continue
		}
		if delimiter != "" {
			if i := strings.Index(upload.Key[len(prefix):], delimiter); i >= 0 {
				commonPrefix := upload.Key[:len(prefix)+i+len(delimiter)]
				if _, ok := seenPrefixes[commonPrefix]; ok {
					continue
				}
				seenPrefixes[commonPrefix] = struct{}{}
				upload = &uplink.UploadInfo{Key: commonPrefix, IsPrefix: true}
			}
		}

		// A key marker that ends with the delimiter is a common prefix from the previous page;
		// start after everything it contains.
		if delimiter != "" && strings.HasSuffix(keyMarker, delimiter) && strings.HasPrefix(upload.Key, keyMarker) {
			continue
		}
		if upload.Key < keyMarker {
			continue
		}
		if upload.Key == keyMarker {
			if upload.IsPrefix || uploadIDMarker == "" {
				continue
			}
			if marker != nil {
				created := uploadCreated(upload)
				if created.Before(marker.CreationDate) || created.Equal(marker.CreationDate) && upload.UploadID <= uploadIDMarker {
					continue
				}
			}
		}
		entries = append(entries, upload)
	}
	if list.Err() != nil {
		return nil, list.Err()
	}

	slices.SortFunc(entries, func(a, b *uplink.UploadInfo) int {
		if cmp := strings.Compare(a.Key, b.Key); cmp != 0 {
			return cmp
		}
		if a.IsPrefix != b.IsPrefix {
			if a.IsPrefix {
				return -1
			}
			return 1
		}
		if cmp := uploadCreated(a).Compare(uploadCreated(b)); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.UploadID, b.UploadID)
	})
	return entries, nil
}

// sortUploadsWithinKeys orders each key's uploads by creation time, like S3, without changing
// the order of the keys.
func sortUploadsWithinKeys(items []*uplink.UploadInfo) {
	for i := 0; i < len(items); {
		j := i + 1
		for j < len(items) && items[j].Key == items[i].Key {
			j++
		}
		if !items[i].IsPrefix {
			slices.SortFunc(items[i:j], func(a, b *uplink.UploadInfo) int {
				if cmp := uploadCreated(a).Compare(uploadCreated(b)); cmp != 0 {
					return cmp
				}
				return strings.Compare(a.UploadID, b.UploadID)
			})
		}
		i = j
	}
}

// validateUploadIDMarker returns the parsed upload ID marker, or an
// InvalidArgument error if it isn't an upload ID of keyMarker's key.
func (layer *gatewayLayer) validateUploadIDMarker(ctx context.Context, bucket, keyMarker, uploadIDMarker string) (*streamidpb.StreamID, error) {
	if keyMarker == "" || uploadIDMarker == "" {
		return nil, nil
	}

	invalid := objectlayer.InvalidArgument{Bucket: bucket, Object: keyMarker, Err: errs.New("Invalid uploadId marker")}
	id, ok := parseUploadID(uploadIDMarker)
	if !ok || string(id.Bucket) != bucket {
		return nil, invalid
	}
	store, err := encryptionStore(ctx)
	if err != nil {
		return nil, err
	}
	encKey, err := encryption.EncryptPathWithStoreCipher(bucket, paths.NewUnencrypted(keyMarker), store)
	if err != nil {
		return nil, ConvertError(err, bucket, keyMarker)
	}
	if string(id.EncryptedObjectKey) != encKey.Raw() {
		return nil, invalid
	}
	return id, nil
}

// uploadCreated returns the upload's creation time, which the upload ID carries. Uploads
// listed without system metadata fall back to the listing's creation date.
func uploadCreated(upload *uplink.UploadInfo) time.Time {
	if id, ok := parseUploadID(upload.UploadID); ok && !id.CreationDate.IsZero() {
		return id.CreationDate
	}
	return upload.System.Created
}

// uploadsAfter returns the uploads of key that were created after the marker, up to maxUploads
// of them, sorted by creation time. S3 orders a key's uploads by creation time, not upload ID.
// more reports whether there are more uploads of key past that limit.
func (layer *gatewayLayer) uploadsAfter(ctx context.Context, project *uplink.Project, bucket, key string, marker *streamidpb.StreamID, uploadIDMarker string, maxUploads int) (uploads []*uplink.UploadInfo, more bool, err error) {
	list := project.ListUploads(ctx, bucket, &uplink.ListUploadsOptions{
		Prefix:    key,
		Recursive: true,
		System:    true,
	})
	for list.Next() {
		if item := list.Item(); item.Key == key {
			uploads = append(uploads, item)
		}
	}
	if list.Err() != nil {
		return nil, false, list.Err()
	}

	markerCreated := marker.CreationDate
	slices.SortFunc(uploads, func(a, b *uplink.UploadInfo) int {
		if cmp := uploadCreated(a).Compare(uploadCreated(b)); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.UploadID, b.UploadID)
	})
	uploads = slices.DeleteFunc(uploads, func(upload *uplink.UploadInfo) bool {
		created := uploadCreated(upload)
		return created.Before(markerCreated) || created.Equal(markerCreated) && upload.UploadID <= uploadIDMarker
	})
	if len(uploads) > maxUploads {
		return uploads[:maxUploads], true, nil
	}
	return uploads, false, nil
}

func (layer *gatewayLayer) NewMultipartUpload(ctx context.Context, bucket, object string, opts objectlayer.ObjectOptions) (_ objectlayer.NewMultipartUploadResult, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucket); err != nil {
		return objectlayer.NewMultipartUploadResult{}, objectlayer.BucketNameInvalid{Bucket: bucket}
	}

	if len(object) > memory.KiB.Int() { // https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html
		return objectlayer.NewMultipartUploadResult{}, objectlayer.ObjectNameTooLong{Bucket: bucket, Object: object}
	}

	if storageClass, ok := opts.UserDefined[xhttp.AmzStorageClass]; ok && storageClass != storageclass.STANDARD {
		return objectlayer.NewMultipartUploadResult{}, objectlayer.NotImplemented{Message: "NewMultipartUpload (storage class)"}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return objectlayer.NewMultipartUploadResult{}, err
	}

	if tagsStr, ok := opts.UserDefined[xhttp.AmzObjectTagging]; ok {
		opts.UserDefined["s3:tags"] = tagsStr
		delete(opts.UserDefined, xhttp.AmzObjectTagging)
	}

	e, err := parseTTL(opts.UserDefined)
	if err != nil {
		return objectlayer.NewMultipartUploadResult{}, ErrInvalidTTL
	}

	var retention metaclient.Retention
	if opts.Retention != nil {
		retMode, err := parseRetentionMode(opts.Retention.Mode)
		if err != nil {
			return objectlayer.NewMultipartUploadResult{}, objectlayer.InvalidArgument{Bucket: bucket, Object: object, Err: err}
		}

		retention.Mode = retMode
		retention.RetainUntil = opts.Retention.RetainUntilDate
	}
	legalHold := false
	if opts.LegalHold != nil {
		legalHold, err = parseLegalHoldStatus(*opts.LegalHold)
		if err != nil {
			return objectlayer.NewMultipartUploadResult{}, objectlayer.InvalidArgument{Bucket: bucket, Object: object, Err: err}
		}
	}

	var upload objectlayer.Checksum
	var checksum metaclient.ObjectChecksum
	if layer.compatibilityConfig.ObjectChecksums {
		upload = objectlayer.NewUploadChecksum(opts.ChecksumAlgorithm, opts.ChecksumType, layer.defaultChecksumAlgorithm)
		checksum = metaclient.ObjectChecksum{Algorithm: checksumAlgorithmToStorj[upload.Algorithm], IsComposite: upload.Composite, IsDefault: upload.Default}
	}

	info, err := versioned.BeginUpload(ctx, project, bucket, object, &versioned.MultipartUploadOptions{
		Expires: e,
		UserData: metaclient.ObjectUserData{
			Custom:   uplink.CustomMetadata(opts.UserDefined).Clone(),
			Checksum: checksum,
		},
		Retention: retention,
		LegalHold: legalHold,
	})
	if err != nil {
		return objectlayer.NewMultipartUploadResult{}, convertMultipartError(err, bucket, object, "")
	}

	return objectlayer.NewMultipartUploadResult{UploadID: info.UploadID, Checksum: upload}, nil
}

func (layer *gatewayLayer) PutObjectPart(ctx context.Context, bucket, object, uploadID string, partID int, data *objectlayer.PutObjReader, opts objectlayer.ObjectOptions) (info objectlayer.PartInfo, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucket); err != nil {
		return objectlayer.PartInfo{}, objectlayer.BucketNameInvalid{Bucket: bucket}
	}

	if partID < 1 || int64(partID) > math.MaxUint32 {
		return objectlayer.PartInfo{}, objectlayer.InvalidArgument{
			Bucket: bucket,
			Object: object,
			Err:    errs.New("partID is out of range."),
		}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return objectlayer.PartInfo{}, err
	}

	id, err := checkUploadID(ctx, bucket, object, uploadID)
	if err != nil {
		return objectlayer.PartInfo{}, err
	}

	upload, err := layer.uploadChecksum(id, bucket, object, uploadID)
	if err != nil {
		return objectlayer.PartInfo{}, err
	}
	checksum, err := objectlayer.NewPartChecksum(data, upload, opts.ChecksumAlgorithm)
	if err != nil {
		return objectlayer.PartInfo{}, err
	}

	partUpload, err := versioned.UploadPart(ctx, project, bucket, object, uploadID, uint32(partID))
	if err != nil {
		return objectlayer.PartInfo{}, convertMultipartError(err, bucket, object, uploadID)
	}

	_, err = sync2.Copy(ctx, partUpload, checksum.Reader())
	if err != nil {
		abortErr := partUpload.Abort()
		err = errs.Combine(err, abortErr)
		return objectlayer.PartInfo{}, convertMultipartError(err, bucket, object, uploadID)
	}

	partChecksum, err := checksum.Checksum()
	if err != nil {
		err = errs.Combine(err, partUpload.Abort())
		return objectlayer.PartInfo{}, convertMultipartError(err, bucket, object, uploadID)
	}
	if partChecksum.Value != "" {
		if err := partUpload.SetChecksum([]byte(partChecksum.Value)); err != nil {
			err = errs.Combine(err, partUpload.Abort())
			return objectlayer.PartInfo{}, convertMultipartError(err, bucket, object, uploadID)
		}
	}

	eTag, err := data.MD5HexString()
	if err != nil {
		err = errs.Combine(err, partUpload.Abort())
		return objectlayer.PartInfo{}, convertMultipartError(err, bucket, object, uploadID)
	}

	err = partUpload.SetETag([]byte(eTag))
	if err != nil {
		abortErr := partUpload.Abort()
		err = errs.Combine(err, abortErr)
		return objectlayer.PartInfo{}, convertMultipartError(err, bucket, object, uploadID)
	}

	err = partUpload.Commit()
	if err != nil {
		return objectlayer.PartInfo{}, convertMultipartError(err, bucket, object, uploadID)
	}

	part := partUpload.Info()
	partChecksum.Default = upload.Default
	return objectlayer.PartInfo{
		PartNumber:   int(part.PartNumber),
		Size:         part.Size,
		ActualSize:   part.Size,
		ETag:         string(part.ETag),
		LastModified: part.Modified,
		Checksum:     partChecksum,
	}, nil
}

// uploadChecksum returns the algorithm and type of the checksums of the upload with id, which the
// satellite keeps in its upload ID. They're only read with object checksums on.
func (layer *gatewayLayer) uploadChecksum(id *streamidpb.StreamID, bucket, object, uploadID string) (objectlayer.Checksum, error) {
	if !layer.compatibilityConfig.ObjectChecksums || id == nil || id.Checksum == nil {
		return objectlayer.Checksum{}, nil
	}
	algorithm, ok := checksumAlgorithmFromStorj[storj.ObjectChecksumAlgorithm(id.Checksum.Algorithm)]
	if !ok {
		return objectlayer.Checksum{}, errs.New("upload %q of %s/%s has unknown checksum algorithm %d", uploadID, bucket, object, id.Checksum.Algorithm)
	}
	return objectlayer.Checksum{Algorithm: algorithm, Composite: id.Checksum.IsComposite, Default: id.Checksum.IsDefault}, nil
}

func (layer *gatewayLayer) ListObjectParts(ctx context.Context, bucket, object, uploadID string, partNumberMarker int, maxParts int, opts objectlayer.ObjectOptions) (result objectlayer.ListPartsInfo, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucket); err != nil {
		return objectlayer.ListPartsInfo{}, objectlayer.BucketNameInvalid{Bucket: bucket}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return objectlayer.ListPartsInfo{}, err
	}

	var fetchedCount int64
	now := time.Now()
	defer func() {
		tags := ctxCredentialsToTags(ctx)
		tags = append(tags, eventkit.Int64("fetched_count", fetchedCount))
		tags = append(tags, eventkit.Duration("duration", time.Since(now)))
		tags = append(tags, eventkit.String("upload_id", uploadID))
		tags = append(tags, eventkit.Int64("part_number_marker", int64(partNumberMarker)))
		tags = append(tags, eventkit.Int64("limit", int64(maxParts)))
		ek.Event("ListParts", tags...)
	}()

	id, err := checkUploadID(ctx, bucket, object, uploadID)
	if err != nil {
		return objectlayer.ListPartsInfo{}, err
	}

	list := versioned.ListUploadParts(ctx, project, bucket, object, uploadID, &uplink.ListUploadPartsOptions{
		Cursor: uint32(partNumberMarker),
	})

	parts := make([]objectlayer.PartInfo, 0, maxParts)

	for fetchedCount < int64(maxParts) && list.Next() {
		fetchedCount++
		part := list.Item()
		parts = append(parts, objectlayer.PartInfo{
			PartNumber:   int(part.PartNumber),
			LastModified: part.Modified,
			ETag:         string(part.ETag), // Entity tag returned when the part was initially uploaded.
			Size:         part.Size,         // Size in bytes of the part.
			ActualSize:   part.Size,         // Decompressed Size.
			Checksum:     objectlayer.Checksum{Value: string(part.Checksum)},
		})
	}
	if list.Err() != nil {
		return result, convertMultipartError(list.Err(), bucket, object, uploadID)
	}

	more := list.Next()
	if list.Err() != nil {
		return result, convertMultipartError(list.Err(), bucket, object, uploadID)
	}
	nextPartNumberMarker := partNumberMarker
	if len(parts) > 0 {
		nextPartNumberMarker = parts[len(parts)-1].PartNumber
	}

	// The parts' checksums have their upload's algorithm, which every page reports, even one
	// without parts.
	upload, err := layer.uploadChecksum(id, bucket, object, uploadID)
	if err != nil {
		return objectlayer.ListPartsInfo{}, err
	}
	for i := range parts {
		if upload.Algorithm == objectlayer.ChecksumAlgorithmNone || parts[i].Checksum.Value == "" {
			parts[i].Checksum = objectlayer.Checksum{}
			continue
		}
		parts[i].Checksum.Algorithm = upload.Algorithm
		parts[i].Checksum.Default = upload.Default
	}

	return objectlayer.ListPartsInfo{
		Bucket:               bucket,
		Object:               object,
		UploadID:             uploadID,
		StorageClass:         storageclass.STANDARD,
		PartNumberMarker:     partNumberMarker,     // Part number after which listing begins.
		NextPartNumberMarker: nextPartNumberMarker, // NextPartNum is really more like last part num.
		MaxParts:             maxParts,
		IsTruncated:          more,
		Parts:                parts,
		Checksum:             upload,
		// also available: UserDefined map[string]string
	}, nil
}

func (layer *gatewayLayer) AbortMultipartUpload(ctx context.Context, bucket, object, uploadID string, _ objectlayer.ObjectOptions) (err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucket); err != nil {
		return objectlayer.BucketNameInvalid{Bucket: bucket}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return err
	}

	if _, err := checkUploadID(ctx, bucket, object, uploadID); err != nil {
		return err
	}

	err = project.AbortUpload(ctx, bucket, object, uploadID)
	if err != nil {
		// AWS S3 returns NoSuchUpload for an upload that doesn't exist.
		if errors.Is(err, uplink.ErrObjectNotFound) {
			return objectlayer.InvalidUploadID{Bucket: bucket, Object: object, UploadID: uploadID}
		}
		return convertMultipartError(err, bucket, object, uploadID)
	}
	return nil
}

func (layer *gatewayLayer) CompleteMultipartUpload(ctx context.Context, bucket, object, uploadID string, uploadedParts []objectlayer.CompletePart, opts objectlayer.ObjectOptions) (objInfo objectlayer.ObjectInfo, err error) {
	defer mon.Task()(&ctx)(&err)

	if err := ValidateBucket(ctx, bucket); err != nil {
		return objectlayer.ObjectInfo{}, objectlayer.BucketNameInvalid{Bucket: bucket}
	}

	project, err := projectFromContext(ctx)
	if err != nil {
		return objectlayer.ObjectInfo{}, err
	}

	// The satellite commits whatever upload the ID points to, so reject IDs
	// that belong to another key.
	id, err := checkUploadID(ctx, bucket, object, uploadID)
	if err != nil {
		return objectlayer.ObjectInfo{}, err
	}
	upload, err := layer.uploadChecksum(id, bucket, object, uploadID)
	if err != nil {
		return objectlayer.ObjectInfo{}, err
	}

	userData, err := versioned.GetUploadMetadata(ctx, project, bucket, object, uploadID)
	if err != nil {
		if errors.Is(err, uplink.ErrObjectNotFound) {
			return objectlayer.ObjectInfo{}, objectlayer.InvalidUploadID{Bucket: bucket, Object: object, UploadID: uploadID}
		}
		return objectlayer.ObjectInfo{}, convertMultipartError(err, bucket, object, uploadID)
	}
	metadata := userData.Custom

	var idx int
	var storedChecksums []objectlayer.PartChecksum
	list := versioned.ListUploadParts(ctx, project, bucket, object, uploadID, nil)
	for ; list.Next(); idx++ {
		part := list.Item()
		storedChecksums = append(storedChecksums, objectlayer.PartChecksum{Value: string(part.Checksum), Size: part.Size})
		// Are we listing past what we received?
		if idx >= len(uploadedParts) {
			return objectlayer.ObjectInfo{}, objectlayer.InvalidPart{
				PartNumber: int(part.PartNumber),
				ExpETag:    string(part.ETag),
				GotETag:    "",
			}
		}
		// Is size okay for everything except the last part?
		if idx != len(uploadedParts)-1 {
			if part.Size < layer.compatibilityConfig.MinPartSize {
				return objectlayer.ObjectInfo{}, objectlayer.PartTooSmall{
					PartSize:   part.Size,
					PartNumber: int(part.PartNumber),
					PartETag:   string(part.ETag),
				}
			}
		}
		// Do we agree on the part number?
		if uploadedParts[idx].PartNumber != int(part.PartNumber) {
			return objectlayer.ObjectInfo{}, objectlayer.InvalidPart{
				PartNumber: uploadedParts[idx].PartNumber,
				ExpETag:    "",
				GotETag:    uploadedParts[idx].ETag,
			}
		}
		// Do we agree on ETag?
		if uploadedParts[idx].ETag != string(part.ETag) {
			return objectlayer.ObjectInfo{}, objectlayer.InvalidPart{
				PartNumber: int(part.PartNumber),
				ExpETag:    string(part.ETag),
				GotETag:    uploadedParts[idx].ETag,
			}
		}
	}
	if list.Err() != nil {
		return objectlayer.ObjectInfo{}, convertMultipartError(list.Err(), bucket, object, uploadID)
	}

	if len(uploadedParts) > idx { // We didn't list enough
		return objectlayer.ObjectInfo{}, objectlayer.InvalidPart{
			PartNumber: uploadedParts[idx].PartNumber, // Condition guarantees safe access
			ExpETag:    "",                            // We expected nothing
			GotETag:    uploadedParts[idx].ETag,
		}
	}

	// Without object checksums, an upload's checksums aren't checked or stored.
	var checksum objectlayer.Checksum
	if layer.compatibilityConfig.ObjectChecksums {
		checksum, err = objectlayer.CompleteChecksum(upload, uploadedParts, storedChecksums, opts)
		if err != nil {
			return objectlayer.ObjectInfo{}, err
		}
	}

	etag := objectlayer.MultipartETag(uploadedParts)

	if tagsStr, ok := opts.UserDefined[xhttp.AmzObjectTagging]; ok {
		opts.UserDefined["s3:tags"] = tagsStr
		delete(opts.UserDefined, xhttp.AmzObjectTagging)
	}

	if err := verifyIfNoneMatch(opts.IfNoneMatch); err != nil {
		return objectlayer.ObjectInfo{}, err
	}

	obj, err := versioned.CommitUpload(ctx, project, bucket, object, uploadID, &metaclient.CommitUploadOptions{
		UserData: metaclient.ObjectUserData{
			Custom: metadata,
			ETag:   []byte(etag),
			Checksum: metaclient.ObjectChecksum{
				Algorithm:   checksumAlgorithmToStorj[checksum.Algorithm],
				IsComposite: checksum.Composite,
				Value:       []byte(checksum.Value),
			},
		},
		IfNoneMatch: opts.IfNoneMatch,
	})
	if err != nil {
		return objectlayer.ObjectInfo{}, convertMultipartError(err, bucket, object, uploadID)
	}

	return layer.minioVersionedObjectInfo(bucket, obj), nil
}

func minioMultipartInfo(bucket string, object *uplink.UploadInfo) objectlayer.MultipartInfo {
	if object == nil {
		object = &uplink.UploadInfo{}
	}

	return objectlayer.MultipartInfo{
		Bucket:      bucket,
		Object:      object.Key,
		Initiated:   object.System.Created,
		UploadID:    object.UploadID,
		UserDefined: object.Custom,
	}
}

// checkUploadID returns InvalidUploadID unless uploadID is an upload of
// bucket/object. The satellite acts on the upload the ID points to and doesn't
// check it against the key in the request. The ID is signed by the satellite,
// so comparing its bucket and encrypted key with the request's is enough.
func checkUploadID(ctx context.Context, bucket, object, uploadID string) (*streamidpb.StreamID, error) {
	// Let uplink reject empty and malformed IDs with its own errors.
	if object == "" || uploadID == "" {
		return nil, nil
	}
	invalid := objectlayer.InvalidUploadID{Bucket: bucket, Object: object, UploadID: uploadID}

	id, ok := parseUploadID(uploadID)
	if !ok || string(id.Bucket) != bucket {
		return nil, invalid
	}
	store, err := encryptionStore(ctx)
	if err != nil {
		return nil, err
	}
	encKey, err := encryption.EncryptPathWithStoreCipher(bucket, paths.NewUnencrypted(object), store)
	if err != nil {
		return nil, ConvertError(err, bucket, object)
	}
	if string(id.EncryptedObjectKey) != encKey.Raw() {
		return nil, invalid
	}
	return id, nil
}

// parseUploadID decodes an upload ID, which is a base58 encoding of the
// satellite's signed StreamID message. ok reports whether the ID could be
// decoded and has a stream ID.
//
// A repeated field decodes to its last value here, as it does on the
// satellite, which re-encodes the message before checking the signature.
func parseUploadID(uploadID string) (id *streamidpb.StreamID, ok bool) {
	data, version, err := base58.CheckDecode(uploadID)
	if err != nil || version != 1 {
		return nil, false
	}
	id = new(streamidpb.StreamID)
	if err := picobuf.Unmarshal(data, id); err != nil {
		return nil, false
	}
	return id, len(id.StreamId) > 0
}

func convertMultipartError(err error, bucket, object, uploadID string) error {
	if errors.Is(err, uplink.ErrUploadIDInvalid) {
		return objectlayer.InvalidUploadID{Bucket: bucket, Object: object, UploadID: uploadID}
	}

	return ConvertError(err, bucket, object)
}
