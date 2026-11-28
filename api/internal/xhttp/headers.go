// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.
// This file incorporates code from MinIO Cloud Storage and includes changes made by Storj Labs, Inc.

/*
 * MinIO Cloud Storage, (C) 2019 MinIO, Inc.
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

// Package xhttp contains the names of the HTTP headers, query parameters and attributes that the
// api package reads and writes.
package xhttp

// Standard HTTP headers.
const (
	LastModified       = "Last-Modified"
	ETag               = "ETag"
	ContentType        = "Content-Type"
	ContentMD5         = "Content-Md5"
	ContentEncoding    = "Content-Encoding"
	Expires            = "Expires"
	ContentLength      = "Content-Length"
	ContentLanguage    = "Content-Language"
	ContentRange       = "Content-Range"
	Connection         = "Connection"
	AcceptRanges       = "Accept-Ranges"
	RetryAfter         = "Retry-After"
	Location           = "Location"
	CacheControl       = "Cache-Control"
	ContentDisposition = "Content-Disposition"
	Authorization      = "Authorization"
	Range              = "Range"
)

// Conditional request headers.
const (
	IfModifiedSince   = "If-Modified-Since"
	IfUnmodifiedSince = "If-Unmodified-Since"
	IfMatch           = "If-Match"
	IfNoneMatch       = "If-None-Match"
	IfRange           = "If-Range"

	AmzIfMatchSize             = "X-Amz-If-Match-Size"
	AmzIfMatchLastModifiedTime = "X-Amz-If-Match-Last-Modified-Time"
)

// XForwardedProto is the scheme of the request that a proxy received.
const XForwardedProto = "X-Forwarded-Proto"

// Prefixes of S3 headers. User-defined metadata keys start with AmzMetaPrefix or MinIOMetaPrefix.
const (
	AmzPrefix           = "X-Amz-"
	AmzMetaPrefix       = "X-Amz-Meta-"
	MinIOMetaPrefix     = "X-Minio-Meta-"
	AmzGrantPrefix      = "X-Amz-Grant-"
	AmzObjectLockPrefix = "X-Amz-Object-Lock-"
)

// S3 headers.
const (
	AmzBucketRegion = "X-Amz-Bucket-Region"
	AmzStorageClass = "X-Amz-Storage-Class"
	AmzVersionID    = "x-amz-version-id"
	AmzDeleteMarker = "x-amz-delete-marker"
	AmzRequestID    = "x-amz-request-id"
	// AmzID2 is the extended request ID.
	AmzID2          = "x-amz-id-2"
	AmzACL          = "x-amz-acl"
	AmzMpPartsCount = "x-amz-mp-parts-count"

	AmzBucketObjectLockEnabled = "X-Amz-Bucket-Object-Lock-Enabled"
	AmzWebsiteRedirectLocation = "X-Amz-Website-Redirect-Location"
	AmzMaxParts                = "X-Amz-Max-Parts"
	AmzPartNumberMarker        = "X-Amz-Part-Number-Marker"

	AmzObjectTagging = "X-Amz-Tagging"
	AmzTagCount      = "x-amz-tagging-count"
	AmzTagDirective  = "X-Amz-Tagging-Directive"

	AmzCopySource                  = "X-Amz-Copy-Source"
	AmzCopySourceVersionID         = "X-Amz-Copy-Source-Version-Id"
	AmzCopySourceRange             = "X-Amz-Copy-Source-Range"
	AmzMetadataDirective           = "X-Amz-Metadata-Directive"
	AmzCopySourceIfModifiedSince   = "x-amz-copy-source-if-modified-since"
	AmzCopySourceIfUnmodifiedSince = "x-amz-copy-source-if-unmodified-since"
	AmzCopySourceIfNoneMatch       = "x-amz-copy-source-if-none-match"
	AmzCopySourceIfMatch           = "x-amz-copy-source-if-match"

	AmzContentSha256        = "X-Amz-Content-Sha256"
	AmzDecodedContentLength = "X-Amz-Decoded-Content-Length"
	AmzTrailer              = "X-Amz-Trailer"

	AmzObjectAttributes = "X-Amz-Object-Attributes"

	AmzMetaUnencryptedContentLength = "X-Amz-Meta-X-Amz-Unencrypted-Content-Length"
	AmzMetaUnencryptedContentMD5    = "X-Amz-Meta-X-Amz-Unencrypted-Content-Md5"

	// MinIOForceDelete asks DeleteBucket to delete a bucket that isn't empty.
	MinIOForceDelete = "x-minio-force-delete"
)

// Checksum headers. An X-Amz-Checksum-<algorithm> header is AmzChecksumPrefix followed by the
// algorithm.
const (
	AmzChecksumPrefix    = "X-Amz-Checksum-"
	AmzChecksumAlgorithm = AmzChecksumPrefix + "Algorithm"
	AmzChecksumType      = AmzChecksumPrefix + "Type"
	AmzChecksumMode      = AmzChecksumPrefix + "Mode"

	AmzChecksumCRC32     = AmzChecksumPrefix + "Crc32"
	AmzChecksumCRC32C    = AmzChecksumPrefix + "Crc32c"
	AmzChecksumCRC64NVME = AmzChecksumPrefix + "Crc64nvme"
	AmzChecksumSHA1      = AmzChecksumPrefix + "Sha1"
	AmzChecksumSHA256    = AmzChecksumPrefix + "Sha256"

	// The headers of algorithms that S3 has but the gateway doesn't support.
	AmzChecksumMD5       = AmzChecksumPrefix + "Md5"
	AmzChecksumSHA512    = AmzChecksumPrefix + "Sha512"
	AmzChecksumXXHash3   = AmzChecksumPrefix + "Xxhash3"
	AmzChecksumXXHash64  = AmzChecksumPrefix + "Xxhash64"
	AmzChecksumXXHash128 = AmzChecksumPrefix + "Xxhash128"

	// AmzSdkChecksumAlgorithm names the algorithm of a checksum that's sent as a trailer.
	AmzSdkChecksumAlgorithm = "X-Amz-Sdk-Checksum-Algorithm"
)

// Object lock headers.
const (
	AmzObjectLockMode                = AmzObjectLockPrefix + "Mode"
	AmzObjectLockRetainUntilDate     = AmzObjectLockPrefix + "Retain-Until-Date"
	AmzObjectLockLegalHold           = AmzObjectLockPrefix + "Legal-Hold"
	AmzObjectLockBypassRetGovernance = "X-Amz-Bypass-Governance-Retention"
)

// The attributes of GetObjectAttributes.
const (
	StorageClass = "StorageClass"
	ObjectSize   = "ObjectSize"
	Checksum     = "Checksum"
	ObjectParts  = "ObjectParts"
)

// Server-side encryption headers and their values.
const (
	AmzServerSideEncryption                      = "X-Amz-Server-Side-Encryption"
	AmzServerSideEncryptionKmsID                 = AmzServerSideEncryption + "-Aws-Kms-Key-Id"
	AmzServerSideEncryptionKmsContext            = AmzServerSideEncryption + "-Context"
	AmzServerSideEncryptionCustomerAlgorithm     = AmzServerSideEncryption + "-Customer-Algorithm"
	AmzServerSideEncryptionCustomerKey           = AmzServerSideEncryption + "-Customer-Key"
	AmzServerSideEncryptionCustomerKeyMD5        = AmzServerSideEncryption + "-Customer-Key-Md5"
	AmzServerSideEncryptionCopyCustomerAlgorithm = "X-Amz-Copy-Source-Server-Side-Encryption-Customer-Algorithm"
	AmzServerSideEncryptionCopyCustomerKey       = "X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key"
	AmzServerSideEncryptionCopyCustomerKeyMD5    = "X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key-Md5"
	AmzServerSideEncryptionBucketKeyEnabled      = AmzServerSideEncryption + "-Bucket-Key-Enabled"

	AmzEncryptionAES = "AES256"
	AmzEncryptionKMS = "aws:kms"
)

// Query parameters.
const (
	VersionID  = "versionId"
	PartNumber = "partNumber"
	UploadID   = "uploadId"
)

// Query parameters of presigned URLs: AmzAlgorithm, AmzCredential and AmzSignature for SigV4, and
// AmzAccessKeyID and AmzSignatureV2 for SigV2.
const (
	AmzAlgorithm   = "X-Amz-Algorithm"
	AmzCredential  = "X-Amz-Credential"
	AmzSignature   = "X-Amz-Signature"
	AmzAccessKeyID = "AWSAccessKeyId"
	AmzSignatureV2 = "Signature"
)
