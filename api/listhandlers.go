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
	"encoding/base64"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/amwolff/awsig"
	"github.com/gorilla/mux"

	"storj.io/gateway/api/apierr"
	"storj.io/gateway/api/internal/xhttp"
	"storj.io/gateway/api/objectlayer"
)

const (
	maxObjectList = 1000
	maxPartsList  = 1000
	maxBucketList = 10000
)

// ListObjectsHandler is the HTTP handler for the ListObjects operation, which lists the objects in a bucket.
func (api *API) ListObjectsHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	bucketName := mux.Vars(r)["bucket"]

	if err := api.verifyRead(r); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	params, err := getListObjectsParams(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if err := validateListObjectsParams(params.maxKeys, params.encodingType, apierr.CodeMaxKeysNegative); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	listObjectsInfo, err := api.objectAPI.ListObjects(ctx, bucketName, params.prefix, params.marker, params.delimiter, min(params.maxKeys, maxObjectList))
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	response, err := encodeResponse(generateListObjectsResponse(bucketName, params, listObjectsInfo))
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	api.writeSuccessResponseXML(w, r, response)
}

type listObjectsParams struct {
	prefix       string
	marker       string
	delimiter    string
	maxKeys      int
	encodingType string
}

func getListObjectsParams(values url.Values) (params listObjectsParams, err error) {
	// S3 parses max-keys first, then refuses the ListObjectsV2 parameters, even empty ones, the
	// continuation-token before start-after.
	maxKeys, err := getMaxKeys(values)
	if err != nil {
		return listObjectsParams{}, err
	}
	if values.Has("continuation-token") {
		return listObjectsParams{}, apierr.CodeListObjectsContinuationToken
	}
	if values.Has("start-after") {
		return listObjectsParams{}, apierr.CodeListObjectsStartAfter
	}
	encodingType, err := getEncodingType(values)
	if err != nil {
		return listObjectsParams{}, err
	}
	return listObjectsParams{
		prefix:       values.Get("prefix"),
		marker:       values.Get("marker"),
		delimiter:    values.Get("delimiter"),
		maxKeys:      maxKeys,
		encodingType: encodingType,
	}, nil
}

// getMaxKeys returns the max-keys parameter, defaulting to maxObjectList. Like S3, a larger value is
// echoed in the response, but at most maxObjectList entries are listed.
func getMaxKeys(values url.Values) (int, error) {
	maxKeysStr := values.Get("max-keys")
	if maxKeysStr == "" {
		return maxObjectList, nil
	}
	maxKeys, ok := parseListInt(maxKeysStr)
	if !ok {
		return 0, apierr.CodeInvalidMaxKeys
	}
	return maxKeys, nil
}

// parseListInt parses a list limit or marker, accepting any integer that fits in an int32 like S3.
// A negative one is refused later, after the encoding-type, with an error of its own.
func parseListInt(s string) (int, bool) {
	n, err := strconv.ParseInt(s, 10, 32)
	return int(n), err == nil
}

// validateListObjectsParams validates the encoding-type and then max-keys, which S3 reports in this
// order, with the error for a negative max-keys.
func validateListObjectsParams(maxKeys int, encodingType string, negative apierr.Code) error {
	if err := validateEncodingType(encodingType); err != nil {
		return err
	}
	if maxKeys < 0 {
		return negative
	}
	return nil
}

// getEncodingType returns the encoding-type parameter. Like S3, an empty one is invalid.
func getEncodingType(values url.Values) (string, error) {
	if values.Has("encoding-type") && values.Get("encoding-type") == "" {
		return "", apierr.CodeInvalidEncodingMethod
	}
	return values.Get("encoding-type"), nil
}

// validateEncodingTypeParam returns the error for an empty or unknown encoding-type parameter.
func validateEncodingTypeParam(values url.Values) error {
	encodingType, err := getEncodingType(values)
	if err != nil {
		return err
	}
	return validateEncodingType(encodingType)
}

func validateEncodingType(encodingType string) error {
	if encodingType != "" && strings.ToLower(encodingType) != urlEncodingType {
		return apierr.CodeInvalidEncodingMethod
	}
	return nil
}

// ListObjectsV2Handler is the HTTP handler for the ListObjectsV2 operation, which lists the objects in a bucket.
func (api *API) ListObjectsV2Handler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	bucketName := mux.Vars(r)["bucket"]

	if err := api.verifyRead(r); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	params, err := getListObjectsV2Params(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	// S3 checks the encoding-type, then the continuation-token, then a negative max-keys.
	if err := validateEncodingType(params.encodingType); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	if params.invalidToken {
		api.writeErrorResponse(w, r, apierr.CodeIncorrectContinuationToken)
		return
	}
	if params.maxKeys < 0 {
		api.writeErrorResponse(w, r, apierr.CodeMaxKeysNegative)
		return
	}

	listObjectsV2Info, err := api.objectAPI.ListObjectsV2(ctx, bucketName, params.prefix, params.token, params.delimiter,
		min(params.maxKeys, maxObjectList), params.fetchOwner, params.startAfter)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	response := generateListObjectsV2Response(bucketName, params, listObjectsV2Info)

	resp, err := encodeResponse(response)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	api.writeSuccessResponseXML(w, r, resp)
}

type listObjectsV2Params struct {
	prefix       string
	token        string
	invalidToken bool
	delimiter    string
	maxKeys      int
	fetchOwner   bool
	startAfter   string
	encodingType string
}

func getListObjectsV2Params(values url.Values) (params listObjectsV2Params, err error) {
	// S3 parses max-keys before it refuses the ListObjects marker, even an empty one.
	maxKeys, err := getMaxKeys(values)
	if err != nil {
		return listObjectsV2Params{}, err
	}
	if values.Has("marker") {
		return listObjectsV2Params{}, apierr.CodeListObjectsV2Marker
	}

	// S3 rejects an empty continuation-token like any other that it didn't issue, but only after
	// the encoding-type is checked, which the handler does.
	var decodedToken []byte
	var invalidToken bool
	if values.Has("continuation-token") {
		decodedToken, err = base64.StdEncoding.DecodeString(values.Get("continuation-token"))
		invalidToken = err != nil || len(decodedToken) == 0
	}

	encodingType, err := getEncodingType(values)
	if err != nil {
		return listObjectsV2Params{}, err
	}

	return listObjectsV2Params{
		prefix:       values.Get("prefix"),
		token:        string(decodedToken),
		invalidToken: invalidToken,
		delimiter:    values.Get("delimiter"),
		maxKeys:      maxKeys,
		fetchOwner:   values.Get("fetch-owner") == "true",
		startAfter:   values.Get("start-after"),
		encodingType: encodingType,
	}, nil
}

// ListObjectVersionsHandler is the HTTP handler for the ListObjectVersions operation,
// which lists the object versions in a bucket.
func (api *API) ListObjectVersionsHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	bucketName := mux.Vars(r)["bucket"]

	if _, err := api.verifier.Verify(r, getVirtualHostedBucket(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	params, err := getListObjectVersionsParams(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if err := validateListObjectsParams(params.maxKeys, params.encodingType, apierr.CodeMaxKeysNegativeInVersions); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	listObjectVersionsInfo, err := api.objectAPI.ListObjectVersions(ctx, bucketName, params.prefix, params.marker,
		params.versionIDMarker, params.delimiter, min(params.maxKeys, maxObjectList))
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	resp, err := encodeResponse(generateListVersionsResponse(bucketName, params, listObjectVersionsInfo))
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	api.writeSuccessResponseXML(w, r, resp)
}

type listObjectVersionsParams struct {
	prefix          string
	marker          string
	versionIDMarker string
	delimiter       string
	maxKeys         int
	encodingType    string
}

func getListObjectVersionsParams(values url.Values) (params listObjectVersionsParams, err error) {
	maxKeys, err := getMaxKeys(values)
	if err != nil {
		return listObjectVersionsParams{}, err
	}

	// Like S3, the version-id-marker is checked before the encoding-type, and a key-marker counts
	// even if it's empty.
	if values.Has("version-id-marker") {
		marker := values.Get("version-id-marker")
		switch {
		case !values.Has("key-marker"):
			return listObjectVersionsParams{}, apierr.CodeVersionIDMarkerWithoutKeyMarker
		case marker == "":
			return listObjectVersionsParams{}, apierr.CodeEmptyVersionIDMarker
		case validateVersionID(marker) != nil:
			return listObjectVersionsParams{}, apierr.CodeInvalidVersionID
		}
	}
	encodingType, err := getEncodingType(values)
	if err != nil {
		return listObjectVersionsParams{}, err
	}

	return listObjectVersionsParams{
		prefix:          values.Get("prefix"),
		marker:          values.Get("key-marker"),
		versionIDMarker: values.Get("version-id-marker"),
		delimiter:       values.Get("delimiter"),
		maxKeys:         maxKeys,
		encodingType:    encodingType,
	}, nil
}

// ListMultipartUploadsHandler is the HTTP handler for the ListMultipartUploads operation,
// which lists the incomplete multipart uploads in a bucket.
func (api *API) ListMultipartUploadsHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	bucketName := mux.Vars(r)["bucket"]

	if _, err := api.verifier.Verify(r, getVirtualHostedBucket(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	params, err := getListMultipartUploadsParams(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if err := validateEncodingType(params.encodingType); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if params.maxUploads < 0 {
		api.writeErrorResponse(w, r, apierr.CodeInvalidMaxUploads)
		return
	}

	// The layer expects key-marker to start with prefix. A marker sorting before
	// prefix is ignored, and one sorting after it is past every matching key. The
	// layer is called either way, so that bucket and permission errors are reported.
	keyMarker := params.keyMarker
	pastPrefix := !strings.HasPrefix(keyMarker, params.prefix) && keyMarker > params.prefix
	if !strings.HasPrefix(keyMarker, params.prefix) {
		keyMarker = ""
	}
	listMultipartsInfo, err := api.objectAPI.ListMultipartUploads(ctx, bucketName, params.prefix, keyMarker,
		params.uploadIDMarker, params.delimiter, params.maxUploads)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	listMultipartsInfo.KeyMarker = params.keyMarker
	if pastPrefix {
		listMultipartsInfo.Uploads = nil
		listMultipartsInfo.CommonPrefixes = nil
		listMultipartsInfo.IsTruncated = false
		listMultipartsInfo.NextKeyMarker = ""
		listMultipartsInfo.NextUploadIDMarker = ""
	}

	response := generateListMultipartUploadsResponse(bucketName, listMultipartsInfo, params.encodingType)
	encodedSuccessResponse, err := encodeResponse(response)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	api.writeSuccessResponseXML(w, r, encodedSuccessResponse)
}

type listMultipartUploadsParams struct {
	prefix         string
	keyMarker      string
	uploadIDMarker string
	delimiter      string
	maxUploads     int
	encodingType   string
}

func getListMultipartUploadsParams(values url.Values) (params listMultipartUploadsParams, err error) {
	var maxUploads int
	if maxUploadsStr := values.Get("max-uploads"); maxUploadsStr != "" {
		var ok bool
		if maxUploads, ok = parseListInt(maxUploadsStr); !ok {
			return listMultipartUploadsParams{}, apierr.CodeInvalidMaxUploadsValue
		}
		maxUploads = min(maxUploads, maxObjectList)
	} else {
		maxUploads = maxObjectList
	}
	encodingType, err := getEncodingType(values)
	if err != nil {
		return listMultipartUploadsParams{}, err
	}

	return listMultipartUploadsParams{
		prefix:         values.Get("prefix"),
		keyMarker:      values.Get("key-marker"),
		uploadIDMarker: values.Get("upload-id-marker"),
		delimiter:      values.Get("delimiter"),
		maxUploads:     maxUploads,
		encodingType:   encodingType,
	}, nil
}

// ListBucketsHandler is the HTTP handler for the ListBuckets operation,
// which lists the buckets owned by the requester.
func (api *API) ListBucketsHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	if _, err := api.verifier.Verify(r, getVirtualHostedBucket(r)); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	values := r.URL.Query()
	prefix := values.Get("prefix")

	maxBuckets := 0 // unlimited
	if maxBucketsStr := values.Get("max-buckets"); maxBucketsStr != "" {
		n, err := strconv.Atoi(maxBucketsStr)
		if err != nil || n < 1 || n > maxBucketList {
			api.writeErrorResponse(w, r, apierr.CodeInvalidMaxBuckets)
			return
		}
		maxBuckets = n
	}

	var startAfter string
	if token := values.Get("continuation-token"); token != "" {
		decoded, err := base64.StdEncoding.DecodeString(token)
		if err != nil {
			api.writeErrorResponse(w, r, apierr.CodeIncorrectContinuationToken)
			return
		}
		startAfter = string(decoded)
	}

	bucketInfos, err := api.objectAPI.ListBuckets(ctx)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	bucketInfos = slices.DeleteFunc(bucketInfos, func(b objectlayer.BucketInfo) bool {
		return !strings.HasPrefix(b.Name, prefix) || b.Name <= startAfter
	})

	// A bucket's location is the placement it was created in, which can differ between buckets,
	// so it is looked up for each bucket a region filter applies to. A bucket without a location
	// is in bucketRegion.
	if region := values.Get("bucket-region"); region != "" {
		filtered := make([]objectlayer.BucketInfo, 0, len(bucketInfos))
		for _, info := range bucketInfos {
			location, err := api.objectAPI.GetBucketLocation(ctx, info.Name)
			if err != nil {
				api.writeErrorResponse(w, r, err)
				return
			}
			if location == "" {
				location = bucketRegion
			}
			if location == region {
				filtered = append(filtered, info)
			}
		}
		bucketInfos = filtered
	}

	slices.SortFunc(bucketInfos, func(a, b objectlayer.BucketInfo) int {
		return strings.Compare(a.Name, b.Name)
	})

	var continuationToken string
	if maxBuckets > 0 && len(bucketInfos) > maxBuckets {
		bucketInfos = bucketInfos[:maxBuckets]
		continuationToken = base64.StdEncoding.EncodeToString([]byte(bucketInfos[maxBuckets-1].Name))
	}

	resp, err := encodeResponse(generateListBucketsResponse(bucketInfos, prefix, continuationToken))
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	api.writeSuccessResponseXML(w, r, resp)
}

// errExtensionSigV2 refuses SigV2 for Storj's extensions. SigV2 only signs the query parameters
// that are S3 subresources, so it signs none of theirs, and adding ?attribution to a SigV2
// presigned ListBuckets URL would otherwise turn it into ListBucketsWithAttribution.
var errExtensionSigV2 = apierr.Response{
	Code:           "InvalidRequest",
	Description:    "The authorization mechanism you have provided is not supported. Please use AWS4-HMAC-SHA256.",
	HTTPStatusCode: http.StatusBadRequest,
}

// verifyExtension verifies the signature of a request for one of Storj's extensions, which must
// be SigV4.
func (api *API) verifyExtension(r *http.Request) error {
	verified, err := api.verifier.Verify(r, getVirtualHostedBucket(r))
	if err != nil {
		return err
	}
	if _, ok := verified.(*awsig.V2VerifiedRequest[AuthData]); ok {
		return errExtensionSigV2
	}
	return nil
}

// ListBucketsWithAttributionHandler is the HTTP handler for Storj's ListBucketsWithAttribution
// extension, which lists the buckets owned by the requester with each bucket's attribution.
func (api *API) ListBucketsWithAttributionHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	if err := api.verifyExtension(r); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	buckets, err := api.objectAPI.ListBucketsWithAttribution(ctx)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	resp, err := encodeResponse(generateListBucketsWithAttributionResponse(buckets))
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	api.writeSuccessResponseXML(w, r, resp)
}

// ListLicensesHandler is the HTTP handler for Storj's ListLicenses extension, which lists the
// licenses of the licenseType parameter that the requester's account has for the bucket
// parameter.
func (api *API) ListLicensesHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	if err := api.verifyExtension(r); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	values := r.URL.Query()
	licenses, err := api.objectAPI.ListLicenses(ctx, values.Get("bucket"), values.Get("licenseType"))
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	resp, err := encodeResponse(generateListLicensesResponse(licenses))
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	api.writeSuccessResponseXML(w, r, resp)
}

// ListPartsHandler is the HTTP handler for the ListParts operation, which lists the parts that
// have been uploaded for a multipart upload.
func (api *API) ListPartsHandler(w http.ResponseWriter, r *http.Request) {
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

	params, err := getListPartsParams(r.URL.Query())
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	// S3 looks up the upload before it checks the encoding-type and the sign of the limits, so
	// those are checked after the object layer is called, which isn't given a negative limit.
	listPartsInfo, err := api.objectAPI.ListObjectParts(ctx, bucketName, objectKey, params.uploadID,
		max(params.partNumberMarker, 0), max(params.maxParts, 0), objectlayer.ObjectOptions{})
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	if err := validateEncodingTypeParam(r.URL.Query()); err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}
	if params.maxParts < 0 {
		api.writeErrorResponse(w, r, apierr.CodeInvalidMaxParts)
		return
	}
	if params.partNumberMarker < 0 {
		api.writeErrorResponse(w, r, apierr.CodeInvalidPartNumberMarker)
		return
	}

	response := generateListPartsResponse(listPartsInfo)
	encodedSuccessResponse, err := encodeResponse(response)
	if err != nil {
		api.writeErrorResponse(w, r, err)
		return
	}

	api.writeSuccessResponseXML(w, r, encodedSuccessResponse)
}

type listPartsParams struct {
	uploadID         string
	partNumberMarker int
	maxParts         int
}

// getListPartsParams parses the query. Like S3, max-parts is parsed before part-number-marker.
func getListPartsParams(values url.Values) (params listPartsParams, err error) {
	var ok bool
	params.maxParts = maxPartsList
	if maxPartsStr := values.Get("max-parts"); maxPartsStr != "" {
		if params.maxParts, ok = parseListInt(maxPartsStr); !ok {
			return listPartsParams{}, apierr.CodeInvalidMaxPartsValue
		}
		params.maxParts = min(params.maxParts, maxPartsList)
	}

	if markerStr := values.Get("part-number-marker"); markerStr != "" {
		if params.partNumberMarker, ok = parseListInt(markerStr); !ok {
			return listPartsParams{}, apierr.CodeInvalidPartNumberMarkerValue
		}
	}

	params.uploadID = values.Get(xhttp.UploadID)

	return params, nil
}
