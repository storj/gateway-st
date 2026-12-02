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
	"bytes"
	"context"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/amwolff/awsig"
	"github.com/gorilla/mux"

	"storj.io/common/errs2"
	"storj.io/common/memory"
	"storj.io/gateway/api/apierr"
	"storj.io/gateway/api/internal/xhttp"
	"storj.io/gateway/api/objectlayer"
)

const (
	maxObjectSize = 5 * int64(memory.TiB)
	maxPartSize   = 5 * int64(memory.GiB)
	minPartNumber = 1
	maxPartNumber = 10000

	// maxPutObjectTaggingBodySize is the maximum size of a PutObjectTagging request body.
	maxPutObjectTaggingBodySize = int64(memory.MiB)
	// maxCompleteMultipartUploadBodySize is the maximum size of a CompleteMultipartUpload request body.
	// 10,000 parts with an ETag and a checksum each take roughly 2-3 MB, more if pretty-printed.
	maxCompleteMultipartUploadBodySize = 5 * int64(memory.MiB)
)

// PutObjectAclHandler is the HTTP handler for the PutObjectAcl operation,
// which sets an object's access control list.
func (api *API) PutObjectAclHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	body, err := api.verifyWithBody(r, false)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	data, err := readVerifiedBody(body, maxConfigBodySize)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	versionID, err := extractVersionID(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	_, err = api.objectAPI.GetObjectInfo(ctx, bucketName, objectKey, objectlayer.ObjectOptions{VersionID: versionID})
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if err := checkACL(r.Header, data); err != nil {
		api.writeErrorResponseWithFallback(w, r, err, apierr.CodeMalformedXML)
		return
	}

	api.writeSuccessResponseHeadersOnly(w, r)
}

// checkACL accepts only the access control lists the gateway already applies: the canned
// private and bucket-owner-full-control ACLs, or a policy that grants nothing but the
// owner's FULL_CONTROL.
func checkACL(h http.Header, body []byte) error {
	hasGrants := false
	for name := range h {
		if strings.HasPrefix(strings.ToLower(name), strings.ToLower(xhttp.AmzGrantPrefix)) {
			hasGrants = true
		}
	}

	if canned := h.Get(xhttp.AmzACL); canned != "" {
		if hasGrants || len(body) > 0 {
			return apierr.CodeInvalidRequest
		}
		if canned != "private" && canned != "bucket-owner-full-control" {
			return apierr.CodeAccessControlListNotSupported
		}
		return nil
	}

	if hasGrants {
		return apierr.CodeAccessControlListNotSupported
	}

	acl := &accessControlPolicy{}
	if err := xmlDecoder(bytes.NewReader(body), acl); err != nil {
		if errors.Is(err, io.EOF) {
			return apierr.CodeMissingSecurityHeader
		}
		return err
	}

	grants := acl.AccessControlList.Grants
	if len(grants) == 0 {
		return apierr.CodeAccessControlListNotSupported
	}
	for _, g := range grants {
		if g.Permission != "FULL_CONTROL" || g.Grantee.ID != defaultOwnerID || g.Grantee.URI != "" {
			return apierr.CodeAccessControlListNotSupported
		}
	}
	return nil
}

// PutObjectLegalHoldHandler is the HTTP handler for the PutObjectLegalHold operation,
// which sets an object's legal hold configuration.
func (api *API) PutObjectLegalHoldHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	body, err := api.verifyWithBody(r, true)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	data, err := readVerifiedBody(body, maxConfigBodySize)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	legalHold, err := parseLegalHoldXML(data)
	if err != nil {
		api.writeErrorResponseWithFallback(w, r, err, apierr.CodeMalformedXML)
		return
	}

	versionID, err := extractVersionID(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if err = api.objectAPI.SetObjectLegalHold(ctx, bucketName, objectKey, versionID, legalHold); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	api.writeSuccessResponseHeadersOnly(w, r)
}

// PutObjectRetentionHandler is the HTTP handler for the PutObjectRetention operation,
// which sets an object's retention configuration.
func (api *API) PutObjectRetentionHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	body, err := api.verifyWithBody(r, true)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	data, err := readVerifiedBody(body, maxConfigBodySize)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	retention, err := parseRetentionXML(data)
	if err != nil {
		api.writeErrorResponseWithFallback(w, r, err, apierr.CodeMalformedXML)
		return
	}
	// S3 keeps the date in milliseconds.
	retention.RetainUntilDate = retention.RetainUntilDate.Truncate(time.Millisecond)

	// if requesting governance bypass, object layer only removes the active
	// retention if retention is nil.
	governanceBypassSet := governanceBypassSet(r.Header)
	if governanceBypassSet && retention.Mode == "" && retention.RetainUntilDate.IsZero() {
		retention = nil
	}

	versionID, err := extractVersionID(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if err = api.objectAPI.SetObjectRetention(ctx, bucketName, objectKey, versionID, objectlayer.ObjectOptions{
		Retention:                 retention,
		BypassGovernanceRetention: governanceBypassSet,
	}); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	api.writeSuccessResponseHeadersOnly(w, r)
}

// PutObjectTaggingHandler is the HTTP handler for the PutObjectTagging operation,
// which places a set of tags on an object.
func (api *API) PutObjectTaggingHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	body, err := api.verifyWithBody(r, false)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	data, err := readVerifiedBody(body, maxPutObjectTaggingBodySize)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	if len(data) == 0 {
		api.writeErrorResponse(w, r, apierr.CodeMissingRequestBody)
		return
	}

	tags, err := parseTaggingXML(bytes.NewReader(data), true)
	if err != nil {
		api.writeErrorResponseWithFallback(w, r, err, apierr.CodeMalformedXML)
		return
	}

	versionID, err := extractVersionID(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	objInfo, err := api.objectAPI.PutObjectTags(ctx, bucketName, objectKey, encodeObjectTags(tags), objectlayer.ObjectOptions{
		VersionID: versionID,
	})
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if objInfo.VersionID != "" {
		w.Header()[xhttp.AmzVersionID] = []string{objInfo.VersionID}
	}

	api.writeSuccessResponseHeadersOnly(w, r)
}

// UploadPartHandler is the HTTP handler for the UploadPart operation, which uploads a part
// of a multipart upload.
func (api *API) UploadPartHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	body, err := api.verifyWithBody(r, false)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	// Reject UploadPartCopy requests that may have been routed here due to a misconfiguration.
	if _, ok := r.Header[xhttp.AmzCopySource]; ok {
		api.writeErrorResponse(w, r, apierr.CodeNotImplemented)
		return
	}

	uploadID := r.URL.Query().Get(xhttp.UploadID)
	if uploadID == "" {
		api.writeErrorResponse(w, r, apierr.CodePartNumberWithoutUploadID)
		return
	}

	partNumStr := r.URL.Query().Get(xhttp.PartNumber)
	partNumber, err := strconv.Atoi(partNumStr)
	if err != nil || partNumber < minPartNumber || partNumber > maxPartNumber {
		api.writeErrorResponse(w, r, apierr.CodeInvalidPartNumberArgument)
		return
	}

	if err := checkUploadPartHeaders(r.Header, false); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if sseRequested(r.Header) {
		api.writeErrorResponse(w, r, apierr.CodeNotImplemented)
		return
	}

	size, err := requestObjectSize(r)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if size > maxPartSize {
		api.writeErrorResponse(w, r, apierr.CodeEntityTooLarge)
		return
	}

	putObjReader := objectlayer.NewPutObjReader(body, size)
	var opts objectlayer.ObjectOptions
	opts.ChecksumAlgorithm, err = requestedObjectChecksumAlgorithm(r.Header)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	partInfo, err := api.objectAPI.PutObjectPart(ctx, bucketName, objectKey, uploadID, partNumber, putObjReader, opts)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	// We must not use the http.Header().Set method here because some (broken)
	// clients expect the ETag header key to be literally "ETag" - not "Etag" (case-sensitive).
	// Therefore, we have to set the ETag directly as a map entry.
	w.Header()[xhttp.ETag] = []string{"\"" + partInfo.ETag + "\""}
	// Like S3, a part's checksum is returned without a type, even one computed for its upload.
	if !setChecksumHeaders(w, r.Header, body) && partInfo.Checksum.Algorithm != objectlayer.ChecksumAlgorithmNone && !partInfo.Checksum.Default {
		w.Header().Set(xhttp.AmzChecksumPrefix+partInfo.Checksum.Algorithm.String(), partInfo.Checksum.Value)
	}

	api.writeSuccessResponseHeadersOnly(w, r)
}

// UploadPartCopyHandler is the HTTP handler for the UploadPartCopyHandler operation,
// which uploads a part of a multipart upload using an existing object as a data source.
func (api *API) UploadPartCopyHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	dstBucket := vars["bucket"]
	dstObject, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if _, err := api.verifier.Verify(r, getVirtualHostedBucket(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	for _, header := range []string{
		xhttp.AmzServerSideEncryptionCustomerAlgorithm,
		xhttp.AmzServerSideEncryptionCustomerKey,
		xhttp.AmzServerSideEncryptionCustomerKeyMD5,
		xhttp.AmzServerSideEncryptionCopyCustomerAlgorithm,
		xhttp.AmzServerSideEncryptionCopyCustomerKey,
		xhttp.AmzServerSideEncryptionCopyCustomerKeyMD5,
	} {
		if _, ok := r.Header[header]; ok {
			api.writeErrorResponse(w, r, apierr.CodeNotImplemented)
			return
		}
	}

	uploadID := r.URL.Query().Get(xhttp.UploadID)
	if uploadID == "" {
		api.writeErrorResponse(w, r, apierr.CodePartNumberWithoutUploadID)
		return
	}

	partNumberStr := r.URL.Query().Get(xhttp.PartNumber)
	partNumber, err := strconv.Atoi(partNumberStr)
	if err != nil || partNumber < minPartNumber || partNumber > maxPartNumber {
		api.writeErrorResponse(w, r, apierr.CodeInvalidPartNumberArgument)
		return
	}

	if err := checkUploadPartHeaders(r.Header, true); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	srcBucket, srcObject, srcVersionID, err := parseCopySource(r.Header.Get(xhttp.AmzCopySource))
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	// Like S3, an empty range is malformed, and a malformed one is refused before the source is
	// looked up.
	var rangeSpec *objectlayer.HTTPRangeSpec
	if len(r.Header.Values(xhttp.AmzCopySourceRange)) > 0 {
		rangeSpec, err = parseRangeForCopy(r.Header.Get(xhttp.AmzCopySourceRange))
		if err != nil {
			api.writeErrorResponse(w, r, err)
			return
		}
	}

	srcOpts := objectlayer.ObjectOptions{VersionID: srcVersionID}
	srcInfo, err := api.objectAPI.GetObjectInfo(ctx, srcBucket, srcObject, srcOpts)
	if err != nil {
		api.writeErrorResponse(w, r, copySourceError(err, srcBucket, srcObject, srcVersionID))
		return
	}

	if api.checkCopyPreconditions(w, r, srcInfo) {
		return
	}

	startOffset, length := int64(0), srcInfo.Size
	if rangeSpec != nil {
		// Check the bounds before computing the length, so that it can't overflow.
		switch {
		case rangeSpec.Start > srcInfo.Size:
			api.writeErrorResponse(w, r, apierr.CodeCopyRangeInvalidForSize)
			return
		case rangeSpec.End >= srcInfo.Size:
			api.writeErrorResponse(w, r, apierr.Response{
				Code:           "InvalidArgument",
				Description:    fmt.Sprintf("Range specified is not valid for source object of size: %d", srcInfo.Size),
				HTTPStatusCode: http.StatusBadRequest,
			})
			return
		}
		startOffset, length = rangeSpec.Start, rangeSpec.End-rangeSpec.Start+1
	}
	// S3 reports a range over the limit like a source over it.
	if length > maxPartSize {
		api.writeErrorResponse(w, r, apierr.CodeCopySourceTooLarge)
		return
	}
	if rangeSpec == nil {
		length = -1 // Copy until the end of the source.
	}

	// Copy the version whose metadata and preconditions were checked, even if the
	// source is overwritten between GetObjectInfo and the part download.
	if srcInfo.VersionID != "" {
		srcOpts.VersionID = srcInfo.VersionID
	}

	partInfo, err := api.objectAPI.CopyObjectPart(
		ctx,
		srcBucket, srcObject, dstBucket, dstObject, uploadID,
		partNumber,
		startOffset, length,
		srcInfo,
		srcOpts, objectlayer.ObjectOptions{},
	)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	response := generateCopyObjectPartResponse(partInfo)
	encodedSuccessResponse, err := encodeResponse(response)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if srcInfo.VersionID != "" {
		w.Header().Set(xhttp.AmzCopySourceVersionID, srcInfo.VersionID)
	}

	api.writeSuccessResponseXML(w, r, encodedSuccessResponse)
}

// PutObjectHandler is the HTTP handler for the PutObject operation, which uploads an object.
func (api *API) PutObjectHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	body, err := api.verifyWithBody(r, false)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if err := checkEncryptionHeaders(r.Header); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if api.rejectUnsupportedConditions(w, r, conditionalWrite) {
		return
	}

	// Only whole-object checksums are verified, so a request for another type is rejected rather
	// than answered with FULL_OBJECT.
	if checksumType := r.Header.Get(xhttp.AmzChecksumType); checksumType != "" && !strings.EqualFold(checksumType, "FULL_OBJECT") {
		api.writeErrorResponse(w, r, apierr.CodeInvalidRequest)
		return
	}

	if err := validateStorageClass(requestStorageClass(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	size, err := requestObjectSize(r)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if size > maxObjectSize {
		api.writeErrorResponse(w, r, apierr.CodeEntityTooLarge)
		return
	}

	metadata, err := extractMetadata(r)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	removeSensitiveMetadata(metadata)

	if val, exists := metadata[xhttp.AmzStorageClass]; exists && val == storageClassOneZoneIA {
		delete(metadata, xhttp.AmzStorageClass)
	}

	if objTags := r.Header.Get(xhttp.AmzObjectTagging); objTags != "" {
		objTags, err := validateTaggingHeader(objTags)
		if err != nil {
			api.writeErrorResponse(w, r, err)
			return
		}
		metadata[xhttp.AmzObjectTagging] = objTags
	}

	putReader := objectlayer.NewPutObjReader(body, size)

	opts := objectlayer.ObjectOptions{
		IfNoneMatch: r.Header.Values(xhttp.IfNoneMatch),
		UserDefined: metadata,
	}
	opts.ChecksumAlgorithm, err = requestedObjectChecksumAlgorithm(r.Header)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	retentionMode, retentionDate, legalHold, err := parseObjectLockHeaders(r.Header)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if retentionMode.Valid() {
		if opts.Retention == nil {
			opts.Retention = &objectlayer.ObjectRetention{}
		}
		opts.Retention.Mode = retentionMode
		opts.Retention.RetainUntilDate = retentionDate
	}
	if legalHold.Status.Valid() {
		opts.LegalHold = &legalHold.Status
	}

	objInfo, err := api.objectAPI.PutObject(ctx, bucketName, objectKey, putReader, opts)
	if err != nil {
		api.writeErrorResponse(w, r, withIfNoneMatchCondition(err, r))
		return
	}

	w.Header()[xhttp.ETag] = []string{`"` + objInfo.ETag + `"`}
	setPutChecksumHeaders(w, r.Header, body, objInfo)
	if objInfo.VersionID != "" {
		w.Header()[xhttp.AmzVersionID] = []string{objInfo.VersionID}
	}

	api.writeSuccessResponseHeadersOnly(w, r)
}

// GetObjectAclHandler is the HTTP handler for the GetObjectAclHandler operation,
// which returns an object's access control list.
//
// This is a dummy handler. It always returns a default access control list
// because we do not support placing them on objects.
func (api *API) GetObjectAclHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if _, err := api.verifier.Verify(r, getVirtualHostedBucket(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	versionID, err := extractVersionID(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	_, err = api.objectAPI.GetObjectInfo(ctx, bucketName, objectKey, objectlayer.ObjectOptions{VersionID: versionID})
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	acl := &accessControlPolicy{
		XMLNS: "http://s3.amazonaws.com/doc/2006-03-01/",
		Owner: owner{
			ID: defaultOwnerID,
		},
	}
	acl.AccessControlList.Grants = append(acl.AccessControlList.Grants, grant{
		Grantee: grantee{
			XMLNS:  "http://www.w3.org/2001/XMLSchema-instance",
			XMLXSI: "CanonicalUser",
			Type:   "CanonicalUser",
			ID:     defaultOwnerID,
		},
		Permission: "FULL_CONTROL",
	})

	resp, err := encodeResponse(acl)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	api.writeSuccessResponseXML(w, r, resp)
}

// GetObjectAttributesHandler is the HTTP handler for the GetObjectAttributes operation,
// which returns an object's metadata.
func (api *API) GetObjectAttributesHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if _, err := api.verifier.Verify(r, getVirtualHostedBucket(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	versionID, err := extractVersionID(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	// S3 refuses these rather than ignoring them. The range error mentions partNumber like S3's.
	if r.URL.Query().Has(xhttp.PartNumber) {
		api.writeErrorResponse(w, r, apierr.CodeAttributesWithPartNumber)
		return
	}

	// Like S3, every header line is split on commas, trailing commas are ignored, and a line of
	// commas has no names. The names are refused before anything else is checked.
	var names []string
	var objectParts bool
	for _, line := range r.Header.Values(xhttp.AmzObjectAttributes) {
		trimmed := strings.TrimRight(line, ",")
		if trimmed == "" && line != "" {
			continue
		}
		for name := range strings.SplitSeq(trimmed, ",") {
			name = strings.Trim(name, " ")
			switch name {
			case xhttp.ETag, xhttp.StorageClass, xhttp.ObjectSize, xhttp.Checksum:
			case xhttp.ObjectParts:
				objectParts = true
			default:
				errResp, _ := apierr.CodeInvalidAttributeName.ToResponse()
				errResp.ArgumentName = strings.ToLower(xhttp.AmzObjectAttributes)
				errResp.ArgumentValue = name
				api.writeErrorResponse(w, r, errResp)
				return
			}
			names = append(names, name)
		}
	}

	// The paging headers only matter, and are only validated, if the parts are requested. An
	// empty value is accepted.
	var partsOptions *objectlayer.ObjectPartsOptions
	if objectParts {
		partsOptions = &objectlayer.ObjectPartsOptions{MaxParts: maxPartsList}
		if maxParts := r.Header.Get(xhttp.AmzMaxParts); maxParts != "" {
			value, err := strconv.ParseInt(maxParts, 10, 32)
			if err != nil {
				api.writeErrorResponse(w, r, apierr.CodeInvalidMaxPartsHeader)
				return
			}
			partsOptions.MaxParts = int(value)
		}
		if marker := r.Header.Get(xhttp.AmzPartNumberMarker); marker != "" {
			value, err := strconv.ParseInt(marker, 10, 32)
			if err != nil {
				api.writeErrorResponse(w, r, apierr.CodeInvalidPartNumberMarkerHeader)
				return
			}
			partsOptions.PartNumberMarker = int(value)
		}
	}

	if len(r.Header.Values(xhttp.Range)) > 0 {
		api.writeErrorResponse(w, r, apierr.CodeAttributesWithRange)
		return
	}
	if len(names) == 0 {
		api.writeErrorResponse(w, r, apierr.CodeMissingObjectAttributes)
		return
	}

	objInfo, err := api.objectAPI.GetObjectInfo(ctx, bucketName, objectKey, objectlayer.ObjectOptions{VersionID: versionID})
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	// Listing the parts can cost the object layer more requests, and like S3, only the parts of
	// an object with a composite checksum are reported, so they're only listed for those.
	if partsOptions != nil && objInfo.Checksum.Composite {
		objInfo, err = api.objectAPI.GetObjectInfo(ctx, bucketName, objectKey, objectlayer.ObjectOptions{VersionID: versionID, ObjectParts: partsOptions})
		if err != nil {
			api.writeErrorResponse(w, r, err)
			return
		}
	}

	// ObjectSize is a pointer so that a requested size of 0 is still encoded.
	var resp struct {
		XMLName      xml.Name          `xml:"http://s3.amazonaws.com/doc/2006-03-01/ GetObjectAttributesResponse"`
		ETag         string            `xml:",omitempty"`
		Checksum     *checksumElements `xml:",omitempty"`
		ObjectParts  *attributesParts  `xml:",omitempty"`
		StorageClass string            `xml:",omitempty"`
		ObjectSize   *int64            `xml:",omitempty"`
	}
	for _, name := range names {
		switch name {
		case xhttp.ETag:
			resp.ETag = objInfo.ETag
		case xhttp.Checksum:
			// Unlike GetObject and HeadObject, X-Amz-Checksum-Mode isn't needed, nor checked, and
			// a composite checksum doesn't end with the number of parts.
			checksum := objInfo.Checksum
			checksum.Value, _, _ = strings.Cut(checksum.Value, "-")
			resp.Checksum = newChecksumElements(checksum)
		case xhttp.ObjectParts:
			if objInfo.PartsCount > 0 && objInfo.Checksum.Composite {
				resp.ObjectParts = newAttributesParts(objInfo, *partsOptions)
			}
		case xhttp.StorageClass:
			resp.StorageClass = storageClassStandard
			if objInfo.StorageClass != "" {
				resp.StorageClass = objInfo.StorageClass
			}
		case xhttp.ObjectSize:
			resp.ObjectSize = &objInfo.Size
		}
	}

	// TODO: S3 omits the version ID for objects in a bucket that never had versioning enabled
	// (ceph's test_get_object_attributes and test_versioning_bucket_*_upload_return_version_id),
	// but the satellite returns one for every object, and so do the responses of every operation
	// here. Omitting it needs the bucket's versioning state, which costs a request to the object
	// layer.
	if objInfo.VersionID != "" {
		w.Header().Set(xhttp.AmzVersionID, objInfo.VersionID)
	}
	w.Header().Set(xhttp.LastModified, objInfo.ModTime.UTC().Format(http.TimeFormat))

	encodedResp, err := encodeResponse(resp)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	api.writeSuccessResponseXML(w, r, encodedResp)
}

// attributesParts is the ObjectParts element of a GetObjectAttributes response.
type attributesParts struct {
	PartsCount           int
	PartNumberMarker     int
	NextPartNumberMarker int
	MaxParts             int
	IsTruncated          bool
	Parts                []attributesPart `xml:"Part"`
}

// attributesPart is a part in the ObjectParts element of a GetObjectAttributes response.
type attributesPart struct {
	PartNumber int
	Size       int64
	*checksumValues
}

// newAttributesParts returns the ObjectParts element of a page of an object's parts.
func newAttributesParts(objInfo objectlayer.ObjectInfo, opts objectlayer.ObjectPartsOptions) *attributesParts {
	element := attributesParts{
		PartsCount:       objInfo.PartsCount,
		PartNumberMarker: opts.PartNumberMarker,
		MaxParts:         opts.MaxParts,
		IsTruncated:      objInfo.PartsTruncated,
	}
	for _, part := range objInfo.Parts {
		element.Parts = append(element.Parts, attributesPart{PartNumber: part.PartNumber, Size: part.Size, checksumValues: newChecksumValues(part.Checksum)})
		element.NextPartNumberMarker = part.PartNumber
	}
	return &element
}

// checksumElements are the elements of an object's checksum in the Checksum element of a
// GetObjectAttributes response, a CopyObjectResult and a CompleteMultipartUploadResult.
type checksumElements struct {
	checksumValues
	ChecksumType string
}

// checksumValues are the elements of a checksum's value, of which there is one, named after the
// checksum's algorithm.
type checksumValues struct {
	ChecksumCRC32     string `xml:",omitempty"`
	ChecksumCRC32C    string `xml:",omitempty"`
	ChecksumCRC64NVME string `xml:",omitempty"`
	ChecksumSHA1      string `xml:",omitempty"`
	ChecksumSHA256    string `xml:",omitempty"`
}

// newChecksumElements returns the elements of an object's checksum, or nil if the object has none.
func newChecksumElements(checksum objectlayer.Checksum) *checksumElements {
	values := newChecksumValues(checksum)
	if values == nil {
		return nil
	}
	return &checksumElements{checksumValues: *values, ChecksumType: checksumType(checksum)}
}

// newChecksumValues returns the elements of a checksum's value, or nil if there's no checksum or,
// like S3, a default one of an upload.
func newChecksumValues(checksum objectlayer.Checksum) *checksumValues {
	if checksum.Default {
		return nil
	}
	var values checksumValues
	switch checksum.Algorithm {
	case objectlayer.ChecksumAlgorithmCRC32:
		values.ChecksumCRC32 = checksum.Value
	case objectlayer.ChecksumAlgorithmCRC32C:
		values.ChecksumCRC32C = checksum.Value
	case objectlayer.ChecksumAlgorithmCRC64NVME:
		values.ChecksumCRC64NVME = checksum.Value
	case objectlayer.ChecksumAlgorithmSHA1:
		values.ChecksumSHA1 = checksum.Value
	case objectlayer.ChecksumAlgorithmSHA256:
		values.ChecksumSHA256 = checksum.Value
	default:
		return nil
	}
	return &values
}

// GetObjectLegalHoldHandler is the HTTP handler for the GetObjectLegalHold operation,
// which returns an object's legal hold configuration.
func (api *API) GetObjectLegalHoldHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if _, err := api.verifier.Verify(r, getVirtualHostedBucket(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	versionID, err := extractVersionID(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	legalHold, err := api.objectAPI.GetObjectLegalHold(ctx, bucketName, objectKey, versionID)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if legalHold.IsEmpty() {
		api.writeErrorResponse(w, r, apierr.CodeNoSuchObjectLockConfiguration)
		return
	}

	legalHold.XMLNS = s3XMLNS
	encodedResp, err := encodeResponse(legalHold)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	api.writeSuccessResponseXML(w, r, encodedResp)
}

// GetObjectTaggingHandler is the HTTP handler for the GetObjectTagging operation,
// which returns the set of tags associated with an object.
func (api *API) GetObjectTaggingHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if _, err := api.verifier.Verify(r, getVirtualHostedBucket(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	versionID, err := extractVersionID(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	// The object's info is read instead of only its tags, because the response names the version
	// that was read.
	objInfo, err := api.objectAPI.GetObjectInfo(ctx, bucketName, objectKey, objectlayer.ObjectOptions{VersionID: versionID})
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	objTags, err := parseObjectTags(objectUserTags(objInfo))
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if objInfo.VersionID != "" {
		w.Header()[xhttp.AmzVersionID] = []string{objInfo.VersionID}
	}

	encodedResponse, err := encodeResponse(newTaggingResponse(objTags))
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	api.writeSuccessResponseXML(w, r, encodedResponse)
}

// GetObjectRetentionHandler is the HTTP handler for the GetObjectRetention operation,
// which returns an object's retention configuration.
func (api *API) GetObjectRetentionHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if _, err := api.verifier.Verify(r, getVirtualHostedBucket(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	versionID, err := extractVersionID(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	retention, err := api.objectAPI.GetObjectRetention(ctx, bucketName, objectKey, versionID)
	if err != nil {
		// The object layers have a message of their own for an object without retention.
		if resp, ok := errToResponse(err); ok && resp.Code == "NoSuchObjectLockConfiguration" {
			err = apierr.CodeNoSuchObjectLockConfiguration
		}
		api.writeErrorResponse(w, r, err)
		return
	}

	if !retention.Mode.Valid() {
		api.writeErrorResponse(w, r, apierr.CodeNoSuchObjectLockConfiguration)
		return
	}

	encodedResp, err := encodeResponse(newObjectRetentionResponse(retention))
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	api.writeSuccessResponseXML(w, r, encodedResp)
}

// GetObjectHandler is the HTTP handler for the GetObject operation, which downloads an object.
func (api *API) GetObjectHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if err := api.verifyObjectRead(r); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if len(r.Header.Values(xhttp.AmzServerSideEncryption)) > 0 {
		api.writeErrorResponse(w, r, encryptionError(apierr.CodeServerSideEncryptionNotValidForPart, r.Header))
		return
	}
	if sseRequested(r.Header) {
		api.writeErrorResponse(w, r, apierr.CodeBadRequest)
		return
	}

	opts, err := getObjectReadOptions(r)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	rangeSpec, err := parseRangeForGet(r.Header.Get(xhttp.Range))
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	var preconditionFailed bool
	opts.CheckPrecondFn = func(objInfo objectlayer.ObjectInfo) bool {
		preconditionFailed = api.checkPreconditions(w, r, objInfo, opts)
		return preconditionFailed
	}

	// The lock type is ignored by our object layer.
	var noLock objectlayer.LockType
	reader, err := api.objectAPI.GetObjectNInfo(ctx, bucketName, objectKey, rangeSpec, r.Header, noLock, opts)
	hasIfRange := len(r.Header.Values(xhttp.IfRange)) > 0
	switch {
	case err == nil && rangeSpec != nil && !ifRangeMatches(reader.ObjInfo, r.Header):
		// The object changed since the client got the validator, so the entire object is sent
		// instead of the range. The object layer starts the ranged download before the object is
		// known, so the object is downloaded again.
		_ = reader.Close()
		rangeSpec = nil
		reader, err = api.objectAPI.GetObjectNInfo(ctx, bucketName, objectKey, nil, r.Header, noLock, opts)
	case err != nil && rangeSpec != nil && hasIfRange && isInvalidRange(err):
		// The range may be unsatisfiable only because the object changed since the client got the
		// validator. If it didn't, the range is rejected. The object may have been replaced since
		// the first download, so the whole object is never sent as the range.
		rangeErr := err
		reader, err = api.objectAPI.GetObjectNInfo(ctx, bucketName, objectKey, nil, r.Header, noLock, opts)
		if err == nil && ifRangeMatches(reader.ObjInfo, r.Header) {
			_ = reader.Close()
			err = rangeErr
		}
		rangeSpec = nil
	}
	if err != nil {
		if !preconditionFailed {
			setDeleteMarkerHeaders(w, err, opts.VersionID)
			api.writeErrorResponse(w, r, versionNotFound(err, bucketName, objectKey, opts.VersionID))
		}
		return
	}
	defer func() { _ = reader.Close() }()

	// Errors are sent without the object's headers.
	errorHeader := w.Header().Clone()
	writeError := func(err error) {
		clear(w.Header())
		maps.Copy(w.Header(), errorHeader)
		api.writeErrorResponse(w, r, err)
	}

	partial, err := setObjectHeaders(w, reader.ObjInfo, rangeSpec, opts.PartNumber)
	if err != nil {
		if errors.Is(err, apierr.CodeInvalidRange) {
			resp, _ := apierr.CodeInvalidRange.ToResponse()
			resp.ActualObjectSize = strconv.FormatInt(reader.ObjInfo.Size, 10)
			resp.RangeRequested = r.Header.Get(xhttp.Range)
			err = resp
		}
		writeError(err)
		return
	}
	// getObjectReadOptions has checked the mode.
	if enabled, _ := checksumMode(r.Header); enabled {
		setObjectChecksumHeaders(w, reader.ObjInfo, rangeSpec)
	}
	setResponseHeaderOverrides(w, r.URL.Query())

	dw := &deferredStatusWriter{ResponseWriter: w, status: http.StatusOK}
	if partial {
		dw.status = http.StatusPartialContent
	}

	buf := copyBufferPool.Get().(*[]byte)
	_, err = io.CopyBuffer(dw, reader, *buf)
	copyBufferPool.Put(buf)
	switch {
	case err != nil && isClientAbort(err):
		// The client went away, so there is nobody to send an error to. It isn't a server fault.
		api.log.Debug(r, "client went away while receiving object data", err)
	case dw.started:
		if err != nil {
			// Content-Length is set, so the client can detect the incomplete transfer.
			api.log.Error(r, "error writing object data", err)
		}
	case err != nil:
		writeError(err)
	default:
		// The object is empty.
		w.WriteHeader(dw.status)
	}
}

// isClientAbort returns whether err is caused by the client going away, such as a canceled
// request or a closed connection.
func isClientAbort(err error) bool {
	return errs2.IsCanceled(err) || errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET)
}

// copyBufferPool holds the buffers for copying object data to responses, because
// deferredStatusWriter hides the ResponseWriter's io.ReaderFrom.
var copyBufferPool = sync.Pool{New: func() any {
	buf := make([]byte, 32*1024)
	return &buf
}}

// deferredStatusWriter writes the status on the first write, so that the response isn't
// committed until there is data to send.
type deferredStatusWriter struct {
	http.ResponseWriter
	status  int
	started bool
}

func (w *deferredStatusWriter) Write(p []byte) (int, error) {
	if !w.started {
		w.started = true
		w.ResponseWriter.WriteHeader(w.status)
	}
	return w.ResponseWriter.Write(p)
}

// HeadObjectHandler is the HTTP handler for the HeadObject operation, which returns an object's
// metadata without its data.
func (api *API) HeadObjectHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponseHeadersOnly(r, w, err)
		return
	}

	if err := api.verifyObjectRead(r); err != nil {
		api.writeErrorResponseHeadersOnly(r, w, err)
		return
	}

	if len(r.Header.Values(xhttp.AmzServerSideEncryption)) > 0 {
		api.writeErrorResponseHeadersOnly(r, w, encryptionError(apierr.CodeServerSideEncryptionNotValidForPart, r.Header))
		return
	}
	if sseRequested(r.Header) {
		api.writeErrorResponseHeadersOnly(r, w, apierr.CodeBadRequest)
		return
	}

	opts, err := getObjectReadOptions(r)
	if err != nil {
		api.writeErrorResponseHeadersOnly(r, w, err)
		return
	}

	rangeSpec, err := parseRangeForGet(r.Header.Get(xhttp.Range))
	if err != nil {
		api.writeErrorResponseHeadersOnly(r, w, err)
		return
	}

	objInfo, err := api.objectAPI.GetObjectInfo(ctx, bucketName, objectKey, opts)
	if err != nil {
		setDeleteMarkerHeaders(w, err, opts.VersionID)
		api.writeErrorResponseHeadersOnly(r, w, versionNotFound(err, bucketName, objectKey, opts.VersionID))
		return
	}

	// Unlike GetObject, HeadObject checks the mode once the object is found, like S3. When the
	// conditions pass, S3 reports a range or part number that the object can't satisfy before an
	// invalid mode. When they fail, it reports the mode.
	checksumEnabled, err := checksumMode(r.Header)
	if err != nil {
		conditionsPass := evaluatePreconditions(objInfo, r.Header,
			xhttp.IfMatch, xhttp.IfUnmodifiedSince, xhttp.IfNoneMatch, xhttp.IfModifiedSince) == 0
		if conditionsPass && rangeSpec != nil && ifRangeMatches(objInfo, r.Header) {
			if _, _, rangeErr := rangeOffsetLength(rangeSpec, objInfo.Size); rangeErr != nil {
				err = rangeErr
			}
		}
		if conditionsPass && opts.PartNumber > 0 && !hasPart(objInfo, opts.PartNumber) {
			err = apierr.CodeInvalidPartNumber
		}
		api.writeErrorResponseHeadersOnly(r, w, err)
		return
	}

	if api.checkPreconditions(w, r, objInfo, opts) {
		return
	}

	if rangeSpec != nil && !ifRangeMatches(objInfo, r.Header) {
		rangeSpec = nil
	}

	// Errors are sent without the object's headers.
	errorHeader := w.Header().Clone()
	partial, err := setObjectHeaders(w, objInfo, rangeSpec, opts.PartNumber)
	if err != nil {
		clear(w.Header())
		maps.Copy(w.Header(), errorHeader)
		api.writeErrorResponseHeadersOnly(r, w, err)
		return
	}
	if checksumEnabled {
		setObjectChecksumHeaders(w, objInfo, rangeSpec)
	}
	setResponseHeaderOverrides(w, r.URL.Query())

	if partial {
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.WriteHeader(http.StatusOK)
	}
}

// getObjectReadOptions returns the object options specified by the query parameters of a
// GetObject or HeadObject request.
func getObjectReadOptions(r *http.Request) (opts objectlayer.ObjectOptions, err error) {
	query := r.URL.Query()

	// Like S3, a part number is refused with any Range header, even one that isn't valid, before
	// the part number is validated.
	if _, hasRange := r.Header[xhttp.Range]; hasRange && query.Has(xhttp.PartNumber) {
		return objectlayer.ObjectOptions{}, apierr.CodeInvalidRangePartNumber
	}

	if query.Has(xhttp.PartNumber) {
		partNumberStr := query.Get(xhttp.PartNumber)
		opts.PartNumber, err = strconv.Atoi(partNumberStr)
		if err != nil || opts.PartNumber < minPartNumber || opts.PartNumber > maxPartNumber {
			errResp, _ := apierr.CodeInvalidPartNumberArgument.ToResponse()
			errResp.ArgumentName = xhttp.PartNumber
			errResp.ArgumentValue = partNumberStr
			return objectlayer.ObjectOptions{}, errResp
		}
	}

	// GetObject checks the checksum mode here, after the part number and before the version ID,
	// like S3.
	if r.Method == http.MethodGet {
		if _, err := checksumMode(r.Header); err != nil {
			return objectlayer.ObjectOptions{}, err
		}
	}

	opts.VersionID, err = extractVersionID(query)
	if err != nil {
		return objectlayer.ObjectOptions{}, err
	}

	return opts, nil
}

// checkPreconditions evaluates the conditional headers of a GetObject or HeadObject request
// against an object. If the request should not proceed, it writes the response and returns true.
func (api *API) checkPreconditions(w http.ResponseWriter, r *http.Request, objInfo objectlayer.ObjectInfo, opts objectlayer.ObjectOptions) bool {
	writeError := func(err error) {
		if r.Method == http.MethodHead {
			api.writeErrorResponseHeadersOnly(r, w, err)
		} else {
			api.writeErrorResponse(w, r, err)
		}
	}

	writeHeaders := func() {
		setCommonHeaders(w)
		if validModTime(objInfo.ModTime) {
			w.Header().Set(xhttp.LastModified, objInfo.ModTime.UTC().Format(http.TimeFormat))
		}
		if objInfo.ETag != "" {
			w.Header()[xhttp.ETag] = []string{`"` + objInfo.ETag + `"`}
		}
	}

	switch evaluatePreconditions(objInfo, r.Header,
		xhttp.IfMatch, xhttp.IfUnmodifiedSince, xhttp.IfNoneMatch, xhttp.IfModifiedSince,
	) {
	case http.StatusPreconditionFailed:
		// Unlike with 304, S3 sends no ETag or Last-Modified with 412.
		// If-Unmodified-Since is ignored when If-Match is present.
		condition := xhttp.IfUnmodifiedSince
		if len(r.Header.Values(xhttp.IfMatch)) > 0 {
			condition = xhttp.IfMatch
		}
		writeError(withCondition(apierr.CodePreconditionFailed, condition))
		return true
	case http.StatusNotModified:
		writeHeaders()
		w.WriteHeader(http.StatusNotModified)
		return true
	}

	// Like S3, the conditions are evaluated before the part number.
	if opts.PartNumber > 0 && !hasPart(objInfo, opts.PartNumber) {
		writeError(apierr.CodeInvalidPartNumber)
		return true
	}

	return false
}

// hasPart returns whether an object read with ObjectOptions.PartNumber has that part. Part 1 of
// an object that wasn't uploaded in parts is the entire object.
func hasPart(objInfo objectlayer.ObjectInfo, partNumber int) bool {
	if objInfo.PartsCount > 0 {
		return len(objInfo.Parts) == 1 && objInfo.Parts[0].PartNumber == partNumber
	}
	return partNumber == 1
}

// validModTime returns whether an object has a modification time that is not obviously garbage.
func validModTime(modTime time.Time) bool {
	return !modTime.IsZero() && !modTime.Equal(time.Unix(0, 0))
}

// evaluatePreconditions evaluates the conditional headers of h with the given names against an
// object in the order defined by RFC 7232, section 6: If-Unmodified-Since is ignored if If-Match is
// present, and If-Modified-Since is ignored if If-None-Match is present, even if it's empty. Like S3, If-Modified-Since
// is also ignored if If-Match is present and satisfied, or if it's in the future, the values of
// repeated header lines are combined, ETags are matched like etagMatchesList, an empty If-Match
// fails, and dates are parsed like S3 parses them (see parseHTTPDate). It
// returns http.StatusPreconditionFailed or http.StatusNotModified if the request should not proceed
// and 0 otherwise. Unparsable dates, and all dates if the object has no valid modification time,
// are ignored.
func evaluatePreconditions(objInfo objectlayer.ObjectInfo, h http.Header, ifMatch, ifUnmodifiedSince, ifNoneMatch, ifModifiedSince string) int {
	hasModTime := validModTime(objInfo.ModTime)

	ifMatchValues := h.Values(ifMatch)
	if len(ifMatchValues) > 0 {
		if !etagMatchesList(objInfo.ETag, strings.Join(ifMatchValues, ",")) {
			return http.StatusPreconditionFailed
		}
	} else if t, ok := parseHTTPDate(h.Get(ifUnmodifiedSince)); ok && hasModTime && modifiedSince(objInfo.ModTime, t) {
		return http.StatusPreconditionFailed
	}

	if ifNoneMatchValues := h.Values(ifNoneMatch); len(ifNoneMatchValues) > 0 {
		if etagMatchesList(objInfo.ETag, strings.Join(ifNoneMatchValues, ",")) {
			return http.StatusNotModified
		}
	} else if t, ok := parseHTTPDate(h.Get(ifModifiedSince)); ok && hasModTime && len(ifMatchValues) == 0 && !t.After(time.Now()) && !modifiedSince(objInfo.ModTime, t) {
		return http.StatusNotModified
	}

	return 0
}

// setDeleteMarkerHeaders sets the headers that S3 sends with the error for a read of a version that
// is a delete marker, which the object layer reports as objectlayer.MethodNotAllowed.
//
// TODO: S3 also sends x-amz-delete-marker with the 404 for a read without a version ID when the
// latest version is a delete marker (ceph's test_delete_marker_versioned and
// test_delete_marker_suspended), but the object layer reports that as a missing object.
func setDeleteMarkerHeaders(w http.ResponseWriter, err error, versionID string) {
	if versionID != "" && errors.As(err, new(objectlayer.MethodNotAllowed)) {
		w.Header().Set(xhttp.AmzDeleteMarker, "true")
		w.Header()[xhttp.AmzVersionID] = []string{versionID}
		w.Header().Set("Allow", http.MethodDelete)
	}
}

// isInvalidRange returns whether err is an unsatisfiable range error, whichever form the object
// layer returns it in.
func isInvalidRange(err error) bool {
	resp, ok := errToResponse(err)
	return ok && resp.Code == "InvalidRange"
}

// ifRangeMatches returns whether the If-Range header of a range request matches an object, so that
// the range is served. A missing header matches. Like S3, the first line decides how the value is
// read: if it starts with a double quote or W/, the lines are combined and matched like If-Match
// (see etagMatchesList), and otherwise the first line is parsed as a date, which matches if the
// object wasn't modified since, rather than only its modification time, unless it's in the future.
// So an empty value doesn't match.
func ifRangeMatches(objInfo objectlayer.ObjectInfo, h http.Header) bool {
	values := h.Values(xhttp.IfRange)
	if len(values) == 0 {
		return true
	}
	if strings.HasPrefix(values[0], `"`) || strings.HasPrefix(values[0], "W/") {
		return etagMatchesList(objInfo.ETag, strings.Join(values, ","))
	}
	t, ok := parseHTTPDate(values[0])
	return ok && validModTime(objInfo.ModTime) && !t.After(time.Now()) && !modifiedSince(objInfo.ModTime, t)
}

// etagMatchesList returns whether etag matches an If-Match, If-None-Match or If-Range header value
// like S3 matches it: the value is split into tokens at commas, spaces and tabs, and each token into
// pieces at double quotes, and any piece that is * or the ETag matches. So weak ETags match, and so
// do W/"*", "*" and junk around quotes, but not W/* or W/etag.
func etagMatchesList(etag, list string) bool {
	tokens := strings.FieldsFunc(list, func(r rune) bool { return r == ',' || r == ' ' || r == '\t' })
	for _, token := range tokens {
		for piece := range strings.SplitSeq(token, `"`) {
			if piece == "*" || isETagEqual(etag, piece) {
				return true
			}
		}
	}
	return false
}

// conditionalRequest is a kind of request that rejectUnsupportedConditions checks the conditions of.
type conditionalRequest int

const (
	// conditionalWrite is a PutObject, CopyObject or CompleteMultipartUpload.
	conditionalWrite conditionalRequest = iota
	// conditionalDelete is a DeleteObject.
	conditionalDelete
)

// rejectUnsupportedConditions writes an error and returns true if r has a condition that S3
// doesn't support for its kind of request: an If-Modified-Since or If-Unmodified-Since header, even
// an empty one, an If-Match of * on writes, and an If-None-Match on deletes or together with an
// If-Match. It also refuses the x-amz-if-match-size and x-amz-if-match-last-modified-time headers,
// which the object layer can't check because objectlayer.ObjectOptions has no fields for them,
// repeated If-Match and If-None-Match headers, and an empty If-Match.
//
// It accepts any other If-Match without checking it, like minio's handlers, which serve production
// until the api package replaces them, so that the clients that send it keep working. Reading the
// object before the write to compare its ETag would report a compare-and-swap that a concurrent
// write can break.
//
// TODO: check If-Match atomically, with an IfMatch option in objectlayer.ObjectOptions that
// miniogw, uplink and the satellite check like IfNoneMatch, then enable ceph's conditional write
// tests that match S3 (test_put_object_ifmatch_* and test_atomic_conditional_write_1mb).
func (api *API) rejectUnsupportedConditions(w http.ResponseWriter, r *http.Request, kind conditionalRequest) bool {
	// Like S3, repeated If-Match and If-None-Match lines are refused first.
	for _, header := range []struct {
		name string
		code apierr.Code
	}{
		{xhttp.IfMatch, apierr.CodeDuplicateIfMatch},
		{xhttp.IfNoneMatch, apierr.CodeDuplicateIfNoneMatch},
	} {
		if len(r.Header.Values(header.name)) > 1 {
			api.writeErrorResponse(w, r, header.code)
			return true
		}
	}

	hasIfMatch := len(r.Header.Values(xhttp.IfMatch)) > 0
	ifMatch := strings.TrimSpace(r.Header.Get(xhttp.IfMatch))
	hasIfNoneMatch := len(r.Header.Values(xhttp.IfNoneMatch)) > 0
	unsupported := ifMatch == "*" && kind == conditionalWrite ||
		r.Header.Get(xhttp.AmzIfMatchSize) != "" ||
		r.Header.Get(xhttp.AmzIfMatchLastModifiedTime) != "" ||
		len(r.Header.Values(xhttp.IfModifiedSince)) > 0 ||
		len(r.Header.Values(xhttp.IfUnmodifiedSince)) > 0 ||
		hasIfNoneMatch && (kind == conditionalDelete || hasIfMatch)
	switch {
	case unsupported:
		api.writeErrorResponse(w, r, apierr.CodeNotImplemented)
	case hasIfMatch && ifMatch == "":
		// An empty If-Match, which S3 refuses unless it refuses another condition first.
		api.writeErrorResponse(w, r, apierr.CodeEmptyIfMatch)
	default:
		return false
	}
	return true
}

// modifiedSince returns whether modTime is after t. HTTP dates have a precision of one second,
// so modTime is truncated to seconds, like the Last-Modified header, before comparing.
func modifiedSince(modTime, t time.Time) bool {
	return modTime.Truncate(time.Second).After(t)
}

// rxHTTPDate matches the dates of conditional headers in the RFC 1123 and RFC 850 forms that S3
// parses: a weekday and a comma, a one or two-digit day, a month, and a four-digit year, or a
// two-digit one after dashes, then the time and a zone. Like S3, the day is followed by a single
// space or dash, but the other fields may be separated by several spaces.
var rxHTTPDate = regexp.MustCompile(`^([A-Za-z]+), +(\d{1,2})([ -])([A-Za-z]+)( +|-)(\d{4}|\d{2}) +(\d{2}):(\d{2}):(\d{2}) +(\S+)$`)

// rxASCTimeDate matches the asctime dates that S3 parses: a weekday followed by a single space, a
// month, a one or two-digit day, the time and a four-digit year, without a zone.
var rxASCTimeDate = regexp.MustCompile(`^([A-Za-z]+) ([A-Za-z]+) +(\d{1,2}) +(\d{2}):(\d{2}):(\d{2}) +(\d{4})$`)

// parseHTTPDate parses the date of a conditional header like S3, which is more lenient than
// http.ParseTime: it parses RFC 1123, RFC 850 and asctime dates in any case, with full or
// abbreviated weekdays and months, a weekday that doesn't match the date, a one-digit day, a
// four-digit year in RFC 850 dates, several spaces between most fields (see rxHTTPDate and
// rxASCTimeDate), and the zones that zoneOffset parses. Dates that S3 doesn't parse either, such as
// ISO 8601 dates, are ignored.
func parseHTTPDate(value string) (time.Time, bool) {
	value = strings.TrimSpace(value)
	var weekday, day, monthName, yearDigits, hour, minute, second, zone string
	if m := rxASCTimeDate.FindStringSubmatch(value); m != nil {
		weekday, monthName, day, hour, minute, second, yearDigits, zone = m[1], m[2], m[3], m[4], m[5], m[6], m[7], "GMT"
	} else if m := rxHTTPDate.FindStringSubmatch(value); m != nil {
		// Dashes or spaces on both sides of the month, and a two-digit year only after dashes.
		if (m[3] == "-") != (m[5] == "-") || (len(m[6]) == 2 && m[3] != "-") {
			return time.Time{}, false
		}
		weekday, day, monthName, yearDigits, hour, minute, second, zone = m[1], m[2], m[4], m[6], m[7], m[8], m[9], m[10]
	} else {
		return time.Time{}, false
	}

	if !isDayName(weekday) {
		return time.Time{}, false
	}
	month, ok := monthNamed(monthName)
	if !ok {
		return time.Time{}, false
	}
	offset, ok := zoneOffset(zone)
	if !ok {
		return time.Time{}, false
	}
	year := atoi(yearDigits)
	if len(yearDigits) == 2 {
		// Like time.Parse.
		if year >= 69 {
			year += 1900
		} else {
			year += 2000
		}
	}
	return time.Date(year, month, atoi(day), atoi(hour), atoi(minute), atoi(second), 0, time.FixedZone("", offset)), true
}

// isDayName returns whether name is the full or abbreviated name of a weekday, in any case.
func isDayName(name string) bool {
	for day := time.Sunday; day <= time.Saturday; day++ {
		if strings.EqualFold(name, day.String()) || strings.EqualFold(name, day.String()[:3]) {
			return true
		}
	}
	return false
}

// monthNamed returns the month with the full or abbreviated name, in any case.
func monthNamed(name string) (time.Month, bool) {
	for month := time.January; month <= time.December; month++ {
		if strings.EqualFold(name, month.String()) || strings.EqualFold(name, month.String()[:3]) {
			return month, true
		}
	}
	return 0, false
}

// zoneOffset returns the offset in seconds of a date's zone, which is GMT, which HTTP dates use
// (RFC 9110, section 5.6.7), UTC, or numeric like +0000, like those of the dates that awsig parses
// for the requests' own Date headers. S3 also parses zone names, such as PST and CET, and zones like
// GMT+01:00, which are ignored here.
func zoneOffset(zone string) (int, bool) {
	switch strings.ToUpper(zone) {
	case "GMT", "UTC":
		return 0, true
	}
	if len(zone) != 5 || (zone[0] != '+' && zone[0] != '-') || !isDigits(zone[1:]) {
		return 0, false
	}
	offset := atoi(zone[1:3])*3600 + atoi(zone[3:])*60
	if zone[0] == '-' {
		offset = -offset
	}
	return offset, true
}

// isDigits returns whether s is only ASCII digits.
func isDigits(s string) bool {
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// atoi returns the number of digits that a pattern matched.
func atoi(digits string) int {
	n, _ := strconv.Atoi(digits)
	return n
}

// isETagEqual returns whether two ETags are equal, ignoring surrounding double quotes. An empty
// ETag equals nothing, so that an object without one, such as one uploaded with uplink, matches
// no empty If-Match, If-None-Match or If-Range value.
func isETagEqual(a, b string) bool {
	a, b = strings.Trim(a, `"`), strings.Trim(b, `"`)
	return a != "" && a == b
}

// isDeletedNotFound reports whether err is the object layer's answer to deleting an object or
// version that doesn't exist, which S3 reports as deleted.
func isDeletedNotFound(err error) bool {
	return errors.Is(err, apierr.CodeNoSuchKey) || errors.Is(err, apierr.CodeNoSuchVersion) ||
		errors.As(err, &objectlayer.ObjectNotFound{}) || errors.As(err, &objectlayer.VersionNotFound{})
}

// DeleteObjectHandler is the HTTP handler for the DeleteObject operation, which deletes an object
// or one of its versions.
func (api *API) DeleteObjectHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if _, err := api.verifier.Verify(r, getVirtualHostedBucket(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	// Like S3, an invalid version ID is reported before the conditions.
	versionID, err := extractVersionID(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if api.rejectUnsupportedConditions(w, r, conditionalDelete) {
		return
	}
	// S3 doesn't support If-Match on deletes of a version.
	if versionID != "" && len(r.Header.Values(xhttp.IfMatch)) > 0 {
		api.writeErrorResponse(w, r, apierr.CodeNotImplemented)
		return
	}

	objInfo, err := api.objectAPI.DeleteObject(ctx, bucketName, objectKey, objectlayer.ObjectOptions{
		VersionID:                 versionID,
		BypassGovernanceRetention: governanceBypassSet(r.Header),
	})
	if err != nil {
		if !isDeletedNotFound(err) {
			api.writeErrorResponse(w, r, err)
			return
		}
	}

	if objInfo.VersionID != "" {
		w.Header()[xhttp.AmzVersionID] = []string{objInfo.VersionID}
		if objInfo.DeleteMarker {
			w.Header()[xhttp.AmzDeleteMarker] = []string{"true"}
		}
	}

	api.writeSuccessNoContent(w, r)
}

// DeleteObjectTaggingHandler is the HTTP handler for the DeleteObjectTagging operation,
// which removes the set of tags that have been placed on an object.
func (api *API) DeleteObjectTaggingHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if _, err := api.verifier.Verify(r, getVirtualHostedBucket(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	versionID, err := extractVersionID(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	objInfo, err := api.objectAPI.DeleteObjectTags(ctx, bucketName, objectKey, objectlayer.ObjectOptions{VersionID: versionID})
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if objInfo.VersionID != "" {
		w.Header()[xhttp.AmzVersionID] = []string{objInfo.VersionID}
	}

	api.writeSuccessNoContent(w, r)
}

// errCopyCompositeChecksum is the error of CopyObject for a checksum algorithm and a source with a
// composite checksum.
var errCopyCompositeChecksum = objectlayer.NotImplemented{Message: "Specifying a checksum algorithm for the destination object of a source object with a composite checksum is not supported."}

// CopyObjectHandler is the HTTP handler for the CopyObject operation, which creates a copy of an
// existing object.
func (api *API) CopyObjectHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	dstBucket := vars["bucket"]
	dstObject, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if _, err := api.verifier.Verify(r, getVirtualHostedBucket(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if err := checkEncryptionHeaders(r.Header); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	if sseCopyCustomerKeyRequested(r.Header) {
		api.writeErrorResponse(w, r, apierr.CodeNotImplemented)
		return
	}

	// Like S3, the checksum algorithm is checked before the other headers and the copy source.
	checksumAlgorithm, err := copyChecksumAlgorithm(r.Header)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	// Like S3, the conditions are checked before the copy source.
	if api.rejectUnsupportedConditions(w, r, conditionalWrite) {
		return
	}

	srcBucket, srcObject, srcVersionID, err := parseCopySource(r.Header.Get(xhttp.AmzCopySource))
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	// A range only applies to UploadPartCopy. S3 refuses it even when empty, rather than copying the
	// whole object.
	if len(r.Header.Values(xhttp.AmzCopySourceRange)) > 0 {
		api.writeErrorResponse(w, r, apierr.CodeIllegalCopyHeader)
		return
	}

	metadataDirective := r.Header.Get(xhttp.AmzMetadataDirective)
	if err := validateDirective(r.Header, xhttp.AmzMetadataDirective, apierr.CodeInvalidMetadataDirective); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	tagDirective := r.Header.Get(xhttp.AmzTagDirective)
	if err := validateDirective(r.Header, xhttp.AmzTagDirective, apierr.CodeInvalidTagDirective); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	storageClass := requestStorageClass(r)
	if err := validateStorageClass(storageClass); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	srcOpts := objectlayer.ObjectOptions{VersionID: srcVersionID}
	srcInfo, err := api.objectAPI.GetObjectInfo(ctx, srcBucket, srcObject, srcOpts)
	if err != nil {
		api.writeErrorResponse(w, r, copySourceError(err, srcBucket, srcObject, srcVersionID))
		return
	}

	if api.checkCopyPreconditions(w, r, srcInfo) {
		return
	}

	// Unlike S3, which limits the source to 5 GiB, sources up to the maximum object size can be
	// copied, because copying large objects in parts with UploadPartCopy isn't efficient yet (see
	// https://storj.dev/dcs/api/s3/s3-compatibility#copy-object).
	if srcInfo.Size > maxObjectSize {
		api.writeErrorResponse(w, r, apierr.CodeEntityTooLarge)
		return
	}

	// Unlike S3, replacing only the tags makes copying an object onto itself valid, which the object
	// layer handles by updating the tags in place, so clients can change tags with CopyObject. Like
	// S3, encryption headers make it valid too, so that encrypting objects in place succeeds, although
	// the object stays as it was because it's already encrypted.
	if srcBucket == dstBucket && srcObject == dstObject && srcVersionID == "" && storageClass == "" &&
		metadataDirective != replaceDirective && tagDirective != replaceDirective &&
		len(r.Header.Values(xhttp.AmzServerSideEncryption)) == 0 &&
		len(r.Header.Values(xhttp.AmzServerSideEncryptionBucketKeyEnabled)) == 0 {
		api.writeErrorResponse(w, r, apierr.CodeInvalidCopyDest)
		return
	}

	var metadata map[string]string
	if metadataDirective == replaceDirective {
		metadata, err = extractMetadata(r)
		if err != nil {
			api.writeErrorResponse(w, r, err)
			return
		}
	} else {
		metadata = maps.Clone(srcInfo.UserDefined)
		if metadata == nil {
			metadata = make(map[string]string)
		}
		removeSSEMetadata(metadata)
	}

	switch storageClass {
	case "":
	case storageClassOneZoneIA:
		delete(metadata, xhttp.AmzStorageClass)
	default:
		metadata[xhttp.AmzStorageClass] = storageClass
	}

	objTags := srcInfo.UserTags
	if tagDirective == replaceDirective {
		objTags, err = validateTaggingHeader(r.Header.Get(xhttp.AmzObjectTagging))
		if err != nil {
			api.writeErrorResponse(w, r, err)
			return
		}
		// The object layer needs to know that the tags must be replaced rather than copied.
		metadata[xhttp.AmzTagDirective] = replaceDirective
	}
	if objTags != "" {
		metadata[xhttp.AmzObjectTagging] = objTags
	}

	removeObjectLockMetadata(metadata)
	removeSensitiveMetadata(metadata)
	srcInfo.UserDefined = metadata

	dstOpts := objectlayer.ObjectOptions{
		IfNoneMatch:       r.Header.Values(xhttp.IfNoneMatch),
		ChecksumAlgorithm: checksumAlgorithm,
	}

	retentionMode, retentionDate, legalHold, err := parseObjectLockHeaders(r.Header)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	if retentionMode.Valid() {
		dstOpts.Retention = &objectlayer.ObjectRetention{
			Mode:            retentionMode,
			RetainUntilDate: retentionDate,
		}
	}
	if legalHold.Status.Valid() {
		dstOpts.LegalHold = &legalHold.Status
	}

	// TODO: S3 gives the copy of an object with a composite CRC32 checksum a full object checksum,
	// with or without a requested algorithm. The parts' CRCs could be combined into it without
	// reading the data, but uplink can't set the checksum of a copy yet. Until then, a copy keeps
	// the composite checksum, which still matches its parts, and one that requests an algorithm is
	// refused, which the design of object checksums asks for.
	if checksumAlgorithm != objectlayer.ChecksumAlgorithmNone && srcInfo.Checksum.Composite {
		api.writeErrorResponse(w, r, errCopyCompositeChecksum)
		return
	}

	objInfo, err := api.objectAPI.CopyObject(ctx, srcBucket, srcObject, dstBucket, dstObject, srcInfo, srcOpts, dstOpts)
	if err != nil {
		api.writeErrorResponse(w, r, withIfNoneMatchCondition(err, r))
		return
	}

	encodedResp, err := encodeResponse(copyObjectResponse{
		ETag:             `"` + objInfo.ETag + `"`,
		LastModified:     objInfo.ModTime.UTC().Format(iso8601Milli),
		checksumElements: newChecksumElements(objInfo.Checksum),
	})
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if objInfo.ETag != "" {
		w.Header()[xhttp.ETag] = []string{`"` + objInfo.ETag + `"`}
	}
	if objInfo.VersionID != "" {
		w.Header()[xhttp.AmzVersionID] = []string{objInfo.VersionID}
	}
	if srcInfo.VersionID != "" {
		w.Header().Set(xhttp.AmzCopySourceVersionID, srcInfo.VersionID)
	}

	api.writeSuccessResponseXML(w, r, encodedResp)
}

// parseCopySource parses the X-Amz-Copy-Source header of a copy request.
func parseCopySource(copySource string) (bucketName, objectKey, versionID string, err error) {
	// Only a versionId query is split off, so that a '?' or '#' in the key is kept.
	if i := strings.LastIndex(copySource, "?"); i >= 0 && strings.HasPrefix(copySource[i+1:], xhttp.VersionID+"=") {
		query, err := url.ParseQuery(copySource[i+1:])
		if err != nil {
			return "", "", "", apierr.CodeInvalidCopySource
		}
		versionID, err = extractVersionID(query)
		if err != nil {
			return "", "", "", err
		}
		copySource = copySource[:i]
	}

	copySource, err = unescapePath(copySource)
	if err != nil {
		return "", "", "", apierr.CodeInvalidCopySource
	}

	bucketName, objectKey = splitCopySourcePath(copySource)
	if bucketName == "" || objectKey == "" {
		return "", "", "", apierr.CodeInvalidCopySource
	}

	return bucketName, objectKey, versionID, nil
}

const (
	copyDirective    = "COPY"
	replaceDirective = "REPLACE"
)

// requestStorageClass returns the storage class of a request, from the X-Amz-Storage-Class
// header or query parameter. It is extracted like extractMetadata does, so the header takes
// precedence.
func requestStorageClass(r *http.Request) string {
	metadata := make(map[string]string)
	ExtractMetadataFromQuery(r.URL, metadata)
	ExtractMetadataFromHeader(r.Header, metadata)
	return metadata[xhttp.AmzStorageClass]
}

// validateStorageClass returns an error for a storage class that objects can't be stored in.
func validateStorageClass(storageClass string) error {
	switch storageClass {
	case "", storageClassStandard, storageClassOneZoneIA:
		return nil
	case storageClassReducedRedundancy:
		return apierr.CodeNotImplemented
	default:
		return apierr.CodeInvalidStorageClass
	}
}

// validateDirective validates a metadata or tag directive header, which may be missing but not empty
// or repeated, like S3. It returns invalid for an unknown value.
func validateDirective(h http.Header, name string, invalid apierr.Code) error {
	values := h.Values(name)
	switch {
	case len(values) > 1:
		return apierr.CodeDirectiveRepeated
	case len(values) == 1 && values[0] != copyDirective && values[0] != replaceDirective:
		return invalid
	}
	return nil
}

// copySourceError returns the error that S3 reports for err from looking up the source of a copy
// with the given version ID.
func copySourceError(err error, bucket, object, versionID string) error {
	if versionID != "" && errors.As(err, new(objectlayer.MethodNotAllowed)) {
		return apierr.CodeCopySourceDeleteMarker
	}
	return versionNotFound(err, bucket, object, versionID)
}

// checkCopyPreconditions evaluates the X-Amz-Copy-Source-If-* headers of a copy request against
// its source object. If the request should not proceed, it writes the response and returns true.
func (api *API) checkCopyPreconditions(w http.ResponseWriter, r *http.Request, srcInfo objectlayer.ObjectInfo) bool {
	// Unlike GetObject, a copy request whose source matches X-Amz-Copy-Source-If-None-Match fails.
	var condition string
	switch evaluatePreconditions(srcInfo, r.Header,
		xhttp.AmzCopySourceIfMatch, xhttp.AmzCopySourceIfUnmodifiedSince, xhttp.AmzCopySourceIfNoneMatch, xhttp.AmzCopySourceIfModifiedSince,
	) {
	case http.StatusPreconditionFailed:
		condition = xhttp.AmzCopySourceIfUnmodifiedSince
		if len(r.Header.Values(xhttp.AmzCopySourceIfMatch)) > 0 {
			condition = xhttp.AmzCopySourceIfMatch
		}
	case http.StatusNotModified:
		condition = xhttp.AmzCopySourceIfModifiedSince
		if r.Header.Get(xhttp.AmzCopySourceIfNoneMatch) != "" {
			condition = xhttp.AmzCopySourceIfNoneMatch
		}
	}

	failed := condition != ""
	if failed {
		// Like S3, without the source's ETag and Last-Modified, and naming the condition in S3's
		// case.
		setCommonHeaders(w)
		api.writeErrorResponse(w, r, withCondition(apierr.CodePreconditionFailed, copySourceConditionNames[condition]))
	}
	return failed
}

// copySourceConditionNames are the names that S3 gives the copy source conditions in the Condition
// element of a PreconditionFailed error.
var copySourceConditionNames = map[string]string{
	xhttp.AmzCopySourceIfMatch:           "x-amz-copy-source-If-Match",
	xhttp.AmzCopySourceIfUnmodifiedSince: "x-amz-copy-source-If-Unmodified-Since",
	xhttp.AmzCopySourceIfNoneMatch:       "x-amz-copy-source-If-None-Match",
	xhttp.AmzCopySourceIfModifiedSince:   "x-amz-copy-source-If-Modified-Since",
}

// CreateMultipartUploadHandler is the HTTP handler for the CreateMultipartUpload operation,
// which initiates a multipart upload.
func (api *API) CreateMultipartUploadHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if _, err := api.verifier.Verify(r, getVirtualHostedBucket(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if err := checkEncryptionHeaders(r.Header); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if err := validateStorageClass(requestStorageClass(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	checksumAlgorithm, requestedType, err := multipartChecksumHeaders(r.Header)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	metadata, err := extractMetadata(r)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	removeSensitiveMetadata(metadata)

	if val, exists := metadata[xhttp.AmzStorageClass]; exists && val == storageClassOneZoneIA {
		delete(metadata, xhttp.AmzStorageClass)
	}

	if objTags := r.Header.Get(xhttp.AmzObjectTagging); objTags != "" {
		objTags, err := validateTaggingHeader(objTags)
		if err != nil {
			api.writeErrorResponse(w, r, err)
			return
		}
		metadata[xhttp.AmzObjectTagging] = objTags
	}

	opts := objectlayer.ObjectOptions{
		UserDefined:       metadata,
		ChecksumAlgorithm: checksumAlgorithm,
		ChecksumType:      requestedType,
	}

	retentionMode, retentionDate, legalHold, err := parseObjectLockHeaders(r.Header)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	if retentionMode.Valid() {
		opts.Retention = &objectlayer.ObjectRetention{
			Mode:            retentionMode,
			RetainUntilDate: retentionDate,
		}
	}
	if legalHold.Status.Valid() {
		opts.LegalHold = &legalHold.Status
	}

	upload, err := api.objectAPI.NewMultipartUpload(ctx, bucketName, objectKey, opts)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	encodedResp, err := encodeResponse(initiateMultipartUploadResponse{
		Bucket:   bucketName,
		Key:      objectKey,
		UploadID: upload.UploadID,
	})
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	// Like S3, the requested algorithm and type are returned, and not a default one. A
	// deployment that doesn't store checksums still confirms the request.
	checksum := upload.Checksum
	if checksum.Algorithm == objectlayer.ChecksumAlgorithmNone {
		checksum = objectlayer.NewUploadChecksum(checksumAlgorithm, requestedType, objectlayer.ChecksumAlgorithmNone)
	}
	if checksum.Algorithm != objectlayer.ChecksumAlgorithmNone && !checksum.Default {
		w.Header().Set(xhttp.AmzChecksumAlgorithm, checksum.Algorithm.String())
		w.Header().Set(xhttp.AmzChecksumType, checksumType(checksum))
	}
	api.writeSuccessResponseXML(w, r, encodedResp)
}

// completeMultipartUploadKeepAliveInterval is how often whitespace is sent to the client while
// a multipart upload is being completed, preventing the connection from timing out.
var completeMultipartUploadKeepAliveInterval = 10 * time.Second

// completePartChecksumSizes are the sizes in bytes of the checksums that S3 allows in a
// CompleteMultipartUpload part, by element name.
var completePartChecksumSizes = map[string]int{
	"ChecksumCRC32": 4, "ChecksumCRC32C": 4, "ChecksumCRC64NVME": 8, "ChecksumMD5": 16,
	"ChecksumSHA1": 20, "ChecksumSHA256": 32, "ChecksumSHA512": 64,
	"ChecksumXXHASH3": 8, "ChecksumXXHASH64": 8, "ChecksumXXHASH128": 16,
}

// decodeCompleteMultipartUpload decodes a CompleteMultipartUpload body. Like S3, any root element is
// accepted, but unknown and repeated elements, text, part numbers that aren't integers and invalid
// checksums are refused. A part checksum with an algorithm that no upload can have is refused like
// S3 refuses one other than the upload's.
func decodeCompleteMultipartUpload(body awsig.Reader) ([]objectlayer.CompletePart, error) {
	var doc struct {
		Text  string `xml:",chardata"`
		Parts []struct {
			Text       string `xml:",chardata"`
			PartNumber []string
			ETag       []string
			Others     []struct {
				XMLName xml.Name
				Value   string `xml:",chardata"`
			} `xml:",any"`
		} `xml:"Part"`
		Unknown unknownElements `xml:",any"`
	}
	if err := decodeVerifiedXML(body, &doc, maxCompleteMultipartUploadBodySize); err != nil {
		return nil, err
	}
	if len(doc.Parts) == 0 || len(doc.Unknown) > 0 || hasText(doc.Text) {
		return nil, apierr.CodeMalformedXML
	}

	// The checksums are validated after the whole document, because S3 refuses a document that
	// isn't well-formed first.
	var invalidChecksums string
	var parts []objectlayer.CompletePart
	var unsupported error
	for _, part := range doc.Parts {
		if len(part.PartNumber) != 1 || len(part.ETag) != 1 || hasText(part.Text) {
			return nil, apierr.CodeMalformedXML
		}
		seen := make(map[string]bool, len(part.Others))
		var checksums int
		var checksumValues strings.Builder
		var invalidChecksum bool
		var checksumName, checksumValue string
		for _, element := range part.Others {
			size, ok := completePartChecksumSizes[element.XMLName.Local]
			if !ok || seen[element.XMLName.Local] {
				return nil, apierr.CodeMalformedXML
			}
			seen[element.XMLName.Local] = true
			if strings.TrimSpace(element.Value) == "" {
				continue
			}
			// Go's decoder skips newlines, which S3 refuses, even in strict mode.
			decoded, err := base64.StdEncoding.Strict().DecodeString(element.Value)
			checksums++
			checksumValues.WriteString(strings.TrimPrefix(element.XMLName.Local, "Checksum"))
			checksumValues.WriteString(":")
			checksumValues.WriteString(element.Value)
			checksumValues.WriteString(";")
			if err != nil || len(decoded) != size || strings.ContainsAny(element.Value, "\r\n") || checksums > 1 {
				invalidChecksum = true
			}
			checksumName, checksumValue = strings.TrimPrefix(element.XMLName.Local, "Checksum"), element.Value
		}
		if invalidChecksum && invalidChecksums == "" {
			invalidChecksums = checksumValues.String()
		}
		// S3 reads an empty part number as 0.
		var number int64
		if value := strings.TrimSpace(part.PartNumber[0]); value != "" {
			var err error
			number, err = strconv.ParseInt(value, 10, 32)
			if err != nil {
				return nil, apierr.CodeMalformedXML
			}
		}
		completePart := objectlayer.CompletePart{PartNumber: int(number), ETag: part.ETag[0]}
		if checksumName != "" {
			algorithm, err := objectlayer.ParseChecksumAlgorithm(checksumName)
			if err != nil && unsupported == nil {
				unsupported = apierr.Response{
					Code:           "BadDigest",
					Description:    "The " + strings.ToLower(checksumName) + " you specified for part " + strconv.Itoa(completePart.PartNumber) + " did not match what we received.",
					HTTPStatusCode: http.StatusBadRequest,
				}
			}
			completePart.Checksum = objectlayer.Checksum{Algorithm: algorithm, Value: checksumValue}
		}
		parts = append(parts, completePart)
	}
	if invalidChecksums != "" {
		errResp, _ := apierr.CodeInvalidPartChecksum.ToResponse()
		errResp.ArgumentName = "Checksum"
		errResp.ArgumentValue = invalidChecksums
		return nil, errResp
	}
	if unsupported != nil {
		return nil, unsupported
	}
	return parts, nil
}

// CompleteMultipartUploadHandler is the HTTP handler for the CompleteMultipartUpload operation,
// which completes a multipart upload by assembling its parts.
func (api *API) CompleteMultipartUploadHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	// X-Amz-Checksum-<algorithm> headers of this request carry the checksum of the whole
	// object rather than of the request body, so only Content-MD5 is verified here.
	vr, err := api.verifier.Verify(r, getVirtualHostedBucket(r))
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if api.rejectUnsupportedConditions(w, r, conditionalWrite) {
		return
	}

	checksumType, checksumAlgorithm, checksumValue, err := completeChecksumHeaders(r.Header)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	var checksumReqs []awsig.ChecksumRequest
	checksumReq, hasContentMD5, err := getContentMD5ChecksumRequest(r.Header)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	if hasContentMD5 {
		checksumReqs = append(checksumReqs, checksumReq)
	}
	body, err := requestBody(r, vr, checksumReqs...)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	uploadID := r.URL.Query().Get(xhttp.UploadID)
	// S3 looks up the upload before the body, and an empty upload ID can't exist.
	if uploadID == "" {
		api.writeErrorResponse(w, r, objectlayer.InvalidUploadID{Bucket: bucketName, Object: objectKey})
		return
	}

	if r.ContentLength < 0 {
		api.writeErrorResponse(w, r, apierr.CodeMissingContentLength)
		return
	}
	if r.ContentLength == 0 {
		api.writeErrorResponse(w, r, apierr.CodeMissingParts)
		return
	}

	parts, err := decodeCompleteMultipartUpload(body)
	if err != nil {
		api.writeErrorResponseWithFallback(w, r, err, apierr.CodeMalformedXML)
		return
	}

	// Like S3, every part number is checked for being too small before any is checked for being too
	// large.
	for _, part := range parts {
		if part.PartNumber < 1 {
			errResp, _ := apierr.CodeInvalidPartNumberTooSmall.ToResponse()
			errResp.ArgumentName = "PartNumber"
			errResp.ArgumentValue = strconv.Itoa(part.PartNumber)
			api.writeErrorResponse(w, r, errResp)
			return
		}
	}
	for _, part := range parts {
		if part.PartNumber > maxPartNumber {
			// S3 reports a part that can't exist rather than an invalid argument.
			api.writeErrorResponse(w, r, objectlayer.InvalidPart{PartNumber: part.PartNumber})
			return
		}
	}

	// Part numbers must be strictly ascending, which also rules out duplicates, like S3.
	for i := 1; i < len(parts); i++ {
		if parts[i-1].PartNumber >= parts[i].PartNumber {
			api.writeErrorResponse(w, r, apierr.CodeInvalidPartOrder)
			return
		}
	}

	for i, part := range parts {
		parts[i].ETag = strings.Trim(part.ETag, `"`)
		if parts[i].ETag == "" {
			api.writeErrorResponse(w, r, objectlayer.InvalidPart{PartNumber: part.PartNumber, GotETag: part.ETag})
			return
		}
	}

	if hasAnyHeader(r.Header, xhttp.AmzObjectLockMode, xhttp.AmzObjectLockRetainUntilDate, xhttp.AmzObjectLockLegalHold) || governanceBypassSet(r.Header) {
		api.writeErrorResponse(w, r, apierr.CodeInvalidRequest)
		return
	}

	// Completing an upload may take a while, so whitespace is sent periodically to keep the
	// connection alive. Once whitespace has been sent, the status code can no longer be changed,
	// so errors are reported in the body of a 200 OK response, like S3 does.
	// The ETag and x-amz-version-id headers are lost once whitespace has been sent, but the ETag
	// is still in the body.
	w.Header().Set(xhttp.ContentType, "application/xml")
	w.Header().Set("X-Accel-Buffering", "no")
	kw := &keepAliveWriter{ResponseWriter: w}
	stopKeepAlive := kw.start(ctx, completeMultipartUploadKeepAliveInterval)
	// Stop the keep-alive even if the object layer panics, so that it can't write to a finished
	// response and crash the process.
	defer stopKeepAlive()

	// TODO: S3 answers a repeated CompleteMultipartUpload of an upload it just completed with
	// success, but the object layer no longer knows the upload and returns NoSuchUpload (ceph's
	// test_multipart_upload and test_multipart_upload_small).
	objInfo, err := api.objectAPI.CompleteMultipartUpload(ctx, bucketName, objectKey, uploadID, parts, objectlayer.ObjectOptions{
		IfNoneMatch:       r.Header.Values(xhttp.IfNoneMatch),
		ChecksumType:      checksumType,
		ChecksumAlgorithm: checksumAlgorithm,
		ChecksumValue:     checksumValue,
	})
	keepAliveSent := stopKeepAlive()
	if err != nil {
		err = withIfNoneMatchCondition(err, r)
		if keepAliveSent {
			api.writeErrorResponseAfterKeepAlive(kw, r, err)
		} else {
			api.writeErrorResponse(kw, r, err)
		}
		return
	}

	response := completeMultipartUploadResponse{
		Location:         GetObjectURL(r, objectKey),
		Bucket:           bucketName,
		Key:              objectKey,
		ETag:             `"` + objInfo.ETag + `"`,
		checksumElements: newChecksumElements(objInfo.Checksum),
	}

	var encodedResp []byte
	if keepAliveSent {
		// The XML header has already been sent.
		encodedResp, err = xml.Marshal(response)
	} else {
		encodedResp, err = encodeResponse(response)
	}
	if err != nil {
		if keepAliveSent {
			api.writeErrorResponseAfterKeepAlive(kw, r, err)
		} else {
			api.writeErrorResponse(kw, r, err)
		}
		return
	}

	if objInfo.ETag != "" {
		w.Header()[xhttp.ETag] = []string{`"` + objInfo.ETag + `"`}
	}
	if objInfo.VersionID != "" {
		w.Header()[xhttp.AmzVersionID] = []string{objInfo.VersionID}
	}

	api.writeSuccessResponseXML(kw, r, encodedResp)
}

// keepAliveWriter is an http.ResponseWriter that can periodically send whitespace to the client
// while a response is being prepared. Once anything has been written, it ignores status codes.
type keepAliveWriter struct {
	http.ResponseWriter
	written bool
}

// Write implements http.ResponseWriter.
func (w *keepAliveWriter) Write(b []byte) (int, error) {
	w.written = true
	return w.ResponseWriter.Write(b)
}

// WriteHeader implements http.ResponseWriter.
func (w *keepAliveWriter) WriteHeader(statusCode int) {
	if !w.written {
		w.ResponseWriter.WriteHeader(statusCode)
	}
}

// Flush implements http.Flusher.
func (w *keepAliveWriter) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

// start begins sending an XML header followed by whitespace at the given interval. The returned
// function stops sending and reports whether anything was sent. It may be called more than once.
// The writer must not be used until the returned function has been called. Sending also stops
// when ctx is done.
func (w *keepAliveWriter) start(ctx context.Context, interval time.Duration) (stop func() bool) {
	done := make(chan bool)
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		ctxDone := ctx.Done()
		sent := false
		for {
			select {
			case <-ctxDone:
				// The client is gone, so stop writing to it.
				ticker.Stop()
				ctxDone = nil
			case <-ticker.C:
				if !sent {
					_, _ = w.Write([]byte(xml.Header))
					sent = true
				}
				_, _ = w.Write([]byte(" "))
				w.Flush()
			case done <- sent:
				return
			}
		}
	}()
	return sync.OnceValue(func() bool { return <-done })
}

// writeErrorResponseAfterKeepAlive writes an error response to a client that has already been
// sent a status code and an XML header by a keepAliveWriter.
func (api *API) writeErrorResponseAfterKeepAlive(w http.ResponseWriter, r *http.Request, err error) {
	resp := api.errorResponse(r, err, nil)

	encodedResp, err := xml.Marshal(newErrorResponse(w, r, resp))
	if err != nil {
		api.log.Error(r, "error encoding XML error response", err)
		return
	}
	if _, err := w.Write(encodedResp); err != nil {
		api.log.Error(r, "error writing response", err)
	}
}

// AbortMultipartUploadHandler is the HTTP handler for the AbortMultipartUpload operation,
// which aborts a multipart upload.
func (api *API) AbortMultipartUploadHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	vars := mux.Vars(r)
	bucketName := vars["bucket"]
	objectKey, err := unescapePath(vars["object"])
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if _, err := api.verifier.Verify(r, getVirtualHostedBucket(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	uploadID := r.URL.Query().Get(xhttp.UploadID)
	if err := api.objectAPI.AbortMultipartUpload(ctx, bucketName, objectKey, uploadID, objectlayer.ObjectOptions{}); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	api.writeSuccessNoContent(w, r)
}
