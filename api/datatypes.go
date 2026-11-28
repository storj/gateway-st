// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.
// This file incorporates code from MinIO Cloud Storage and includes changes made by Storj Labs, Inc.

/*
 * MinIO Cloud Storage, (C) 2015-2020 MinIO, Inc.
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

package api

import (
	"encoding/xml"
	"slices"
	"strings"
	"time"

	"storj.io/gateway/api/objectlayer"
	"storj.io/minio/pkg/tags"
)

// s3XMLNS is the XML namespace of S3 responses.
const s3XMLNS = "http://s3.amazonaws.com/doc/2006-03-01/"

// owner is the owner of a bucket, object or upload.
type owner struct {
	ID string
}

// initiator is who started a multipart upload.
type initiator owner

type commonPrefix struct {
	Prefix string
}

// listBucket is a bucket in a ListBuckets response.
type listBucket struct {
	Name         string
	CreationDate string
}

type locationResponse struct {
	XMLName  xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ LocationConstraint"`
	Location string   `xml:",chardata"`
}

type policyStatus struct {
	XMLName  xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ PolicyStatus"`
	IsPublic string
}

type initiateMultipartUploadResponse struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ InitiateMultipartUploadResult"`

	Bucket   string
	Key      string
	UploadID string `xml:"UploadId"`
}

type grantee struct {
	XMLNS  string `xml:"xmlns:xsi,attr"`
	XMLXSI string `xml:"xsi:type,attr"`
	Type   string `xml:"Type"`
	ID     string `xml:"ID,omitempty"`
	URI    string `xml:"URI,omitempty"`
}

type grant struct {
	Grantee    grantee `xml:"Grantee"`
	Permission string  `xml:"Permission"`
}

type accessControlPolicy struct {
	XMLName           xml.Name `xml:"AccessControlPolicy"`
	XMLNS             string   `xml:"xmlns,attr,omitempty"`
	Owner             owner    `xml:"Owner"`
	AccessControlList struct {
		Grants []grant `xml:"Grant"`
	} `xml:"AccessControlList"`
}

// listPartsResponse is the response of ListParts.
type listPartsResponse struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListPartsResult"`

	Bucket               string
	Key                  string
	UploadID             string `xml:"UploadId"`
	Initiator            initiator
	Owner                owner
	StorageClass         string
	ChecksumAlgorithm    string `xml:",omitempty"`
	ChecksumType         string `xml:",omitempty"`
	PartNumberMarker     int
	NextPartNumberMarker int
	MaxParts             int
	IsTruncated          bool
	Parts                []listPart `xml:"Part"`
}

// listPart is a part in a ListParts response, with its checksum if it has one.
type listPart struct {
	PartNumber   int
	LastModified string
	ETag         string
	Size         int64
	*checksumValues
}

// listMultipartUploadsResponse is the response of ListMultipartUploads.
type listMultipartUploadsResponse struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListMultipartUploadsResult"`

	Bucket             string
	KeyMarker          string
	UploadIDMarker     string `xml:"UploadIdMarker"`
	NextKeyMarker      string
	NextUploadIDMarker string `xml:"NextUploadIdMarker"`
	Delimiter          string `xml:"Delimiter,omitempty"`
	Prefix             string
	EncodingType       string `xml:"EncodingType,omitempty"`
	MaxUploads         int
	IsTruncated        bool
	Uploads            []listUpload `xml:"Upload"`
	CommonPrefixes     []commonPrefix
}

// listUpload is an upload in a ListMultipartUploads response, with the algorithm and type of
// its checksums if it has them.
type listUpload struct {
	Key               string
	UploadID          string `xml:"UploadId"`
	Initiator         initiator
	Owner             owner
	StorageClass      string
	Initiated         string
	ChecksumAlgorithm string `xml:",omitempty"`
	ChecksumType      string `xml:",omitempty"`
}

// completeMultipartUploadResponse is the response of CompleteMultipartUpload, with the object's
// checksum if it has one.
type completeMultipartUploadResponse struct {
	XMLName  xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ CompleteMultipartUploadResult"`
	Location string
	Bucket   string
	Key      string
	ETag     string
	*checksumElements
}

// copyObjectPartResponse is the response of UploadPartCopy, with the part's checksum if it has
// one.
type copyObjectPartResponse struct {
	XMLName      xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ CopyPartResult"`
	LastModified string
	ETag         string
	*checksumValues
}

// copyObjectResponse is the response of CopyObject, with the copy's checksum if it has one.
type copyObjectResponse struct {
	XMLName      xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ CopyObjectResult"`
	LastModified string
	ETag         string
	*checksumElements
}

// listObjectsResponse is the response of ListObjects.
type listObjectsResponse struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListBucketResult"`

	Name           string
	Prefix         string
	Marker         string
	NextMarker     string `xml:"NextMarker,omitempty"`
	MaxKeys        int
	Delimiter      string `xml:"Delimiter,omitempty"`
	IsTruncated    bool
	Contents       []listObject
	CommonPrefixes []commonPrefix
	EncodingType   string `xml:"EncodingType,omitempty"`
}

// listObject is an object in a listing, with its checksum if it has one.
type listObject struct {
	Key               string
	LastModified      string
	ETag              string
	ChecksumAlgorithm string `xml:",omitempty"`
	ChecksumType      string `xml:",omitempty"`
	Size              int64
	Owner             owner
	StorageClass      string
}

// listObjectsV2Response is the response of ListObjectsV2, whose objects' owner is optional.
type listObjectsV2Response struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListBucketResult"`

	Name                  string
	Prefix                string
	StartAfter            string `xml:"StartAfter,omitempty"`
	ContinuationToken     string `xml:"ContinuationToken,omitempty"`
	NextContinuationToken string `xml:"NextContinuationToken,omitempty"`
	KeyCount              int
	MaxKeys               int
	Delimiter             string `xml:"Delimiter,omitempty"`
	IsTruncated           bool
	Contents              []listObjectsV2Object
	CommonPrefixes        []commonPrefix
	EncodingType          string `xml:"EncodingType,omitempty"`
}

// listObjectsV2Object is listObject whose owner is only encoded when requested with fetch-owner.
type listObjectsV2Object struct {
	Key               string
	LastModified      string
	ETag              string
	ChecksumAlgorithm string `xml:",omitempty"`
	ChecksumType      string `xml:",omitempty"`
	Size              int64
	Owner             *owner `xml:",omitempty"`
	StorageClass      string
}

// listVersionsResponse is the response of ListObjectVersions.
type listVersionsResponse struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListVersionsResult"`

	Name                string
	Prefix              string
	KeyMarker           string
	NextKeyMarker       string `xml:"NextKeyMarker,omitempty"`
	NextVersionIDMarker string `xml:"NextVersionIdMarker,omitempty"`
	VersionIDMarker     string `xml:"VersionIdMarker"`
	MaxKeys             int
	Delimiter           string `xml:"Delimiter,omitempty"`
	IsTruncated         bool
	CommonPrefixes      []commonPrefix
	Versions            []objectVersion
	EncodingType        string `xml:"EncodingType,omitempty"`
}

// objectVersion is a version or delete marker in a ListObjectVersions response. It's encoded as a
// Version or DeleteMarker element containing only the elements S3 returns for it.
type objectVersion struct {
	Key               string
	LastModified      string
	ETag              string
	Size              int64
	Owner             owner
	StorageClass      string
	IsLatest          bool
	VersionID         string
	IsDeleteMarker    bool
	ChecksumAlgorithm string
	ChecksumType      string
}

// MarshalXML implements xml.Marshaler.
func (o objectVersion) MarshalXML(e *xml.Encoder, start xml.StartElement) error {
	type deleteMarker struct {
		Key          string
		VersionID    string `xml:"VersionId"`
		IsLatest     bool
		LastModified string
		Owner        owner
	}
	marker := deleteMarker{
		Key:          o.Key,
		VersionID:    o.VersionID,
		IsLatest:     o.IsLatest,
		LastModified: o.LastModified,
		Owner:        o.Owner,
	}

	if o.IsDeleteMarker {
		start.Name.Local = "DeleteMarker"
		return e.EncodeElement(marker, start)
	}

	// Unlike in DeleteMarker, S3 puts Owner last in Version.
	start.Name.Local = "Version"
	return e.EncodeElement(struct {
		Key               string
		VersionID         string `xml:"VersionId"`
		IsLatest          bool
		LastModified      string
		ETag              string
		ChecksumAlgorithm string `xml:",omitempty"`
		ChecksumType      string `xml:",omitempty"`
		Size              int64
		StorageClass      string
		Owner             owner
	}{o.Key, o.VersionID, o.IsLatest, o.LastModified, o.ETag, o.ChecksumAlgorithm, o.ChecksumType, o.Size, o.StorageClass, o.Owner}, start)
}

// listBucketsResponse is the response of ListBuckets.
type listBucketsResponse struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListAllMyBucketsResult"`

	Owner   owner
	Buckets struct {
		Buckets []listBucket `xml:"Bucket"`
	}
	ContinuationToken string `xml:"ContinuationToken,omitempty"`
	Prefix            string `xml:"Prefix,omitempty"`
}

// listBucketsWithAttributionResponse is the response of Storj's ListBucketsWithAttribution
// extension, which is ListBuckets's response with each bucket's attribution.
type listBucketsWithAttributionResponse struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListAllMyBucketsResult"`

	Owner   owner
	Buckets struct {
		Buckets []bucketWithAttribution `xml:"Bucket"`
	}
}

// bucketWithAttribution is listBucket with its attribution.
type bucketWithAttribution struct {
	Name         string
	CreationDate string
	Attribution  string
}

// listLicensesResponse is the response of Storj's ListLicenses extension.
type listLicensesResponse struct {
	XMLName  xml.Name `xml:"ListLicensesResult"`
	Licenses struct {
		Licenses []license `xml:"License"`
	}
}

type license struct {
	Type      string
	ExpiresAt string
	Key       string `xml:",omitempty"`
}

// taggingResponse is tags.Tags with a namespace and its tags sorted by key. tags.Tags encodes
// them in map order.
type taggingResponse struct {
	XMLName xml.Name `xml:"Tagging"`
	XMLNS   string   `xml:"xmlns,attr"`
	TagSet  struct {
		Tags []tags.Tag `xml:"Tag"`
	}
}

func newTaggingResponse(t *tags.Tags) taggingResponse {
	resp := taggingResponse{XMLNS: s3XMLNS}
	if t == nil || t.TagSet == nil {
		return resp
	}
	for key, value := range t.ToMap() {
		resp.TagSet.Tags = append(resp.TagSet.Tags, tags.Tag{Key: key, Value: value})
	}
	slices.SortFunc(resp.TagSet.Tags, func(a, b tags.Tag) int { return strings.Compare(a.Key, b.Key) })
	return resp
}

// postResponse is the response of a POST upload that asks for status 201.
type postResponse struct {
	XMLName  xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ PostResponse"`
	Bucket   string
	Key      string
	ETag     string
	Location string
}

// deleteError is an error in a DeleteObjects response, in S3's element order. Like S3, it reports the VersionId of a
// request that had one, even an empty one, so a nil VersionID is omitted but a pointer to an
// empty string isn't.
type deleteError struct {
	Key       string
	VersionID *string `xml:"VersionId,omitempty"`
	Code      string
	Message   string
}

// deletedObject is objectlayer.DeletedObject without the MinIO extensions, in S3's element order.
type deletedObject struct {
	Key                   string
	VersionID             string `xml:"VersionId,omitempty"`
	DeleteMarker          bool   `xml:",omitempty"`
	DeleteMarkerVersionID string `xml:"DeleteMarkerVersionId,omitempty"`
}

// deleteObjectsResponse is the response of DeleteObjects.
type deleteObjectsResponse struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ DeleteResult"`

	DeletedObjects []deletedObject `xml:"Deleted,omitempty"`
	Errors         []deleteError   `xml:"Error,omitempty"`
}

// objectRetentionResponse is objectlayer.ObjectRetention with a RetainUntilDate in milliseconds.
type objectRetentionResponse struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ Retention"`

	Mode            objectlayer.RetentionMode `xml:"Mode,omitempty"`
	RetainUntilDate string                    `xml:"RetainUntilDate,omitempty"`
}

// newObjectRetentionResponse encodes r's RetainUntilDate in milliseconds, like S3.
func newObjectRetentionResponse(r *objectlayer.ObjectRetention) objectRetentionResponse {
	resp := objectRetentionResponse{Mode: r.Mode}
	if date := r.RetainUntilDate.Time; !date.IsZero() {
		resp.RetainUntilDate = roundUpRetainUntil(date).UTC().Format(iso8601Milli)
	}
	return resp
}

// roundUpRetainUntil rounds a retain until date up to the millisecond, which S3 reports it in.
// Dates are truncated to the millisecond when they're set, but older objects may have a fraction
// of one. Rounding up means a client can delete the object once the reported date has passed, and
// setting the reported date again doesn't shorten a compliance mode retention.
func roundUpRetainUntil(date time.Time) time.Time {
	if rounded := date.Truncate(time.Millisecond); rounded.Before(date) {
		return rounded.Add(time.Millisecond)
	}
	return date
}
