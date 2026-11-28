// Copyright (C) 2025 Storj Labs, Inc.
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
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"hash/crc32"
	"hash/crc64"
	"io"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/amwolff/awsig"

	"storj.io/gateway/api/apierr"
	"storj.io/gateway/api/internal/xhttp"
	"storj.io/gateway/api/objectlayer"
)

const urlEncodingType = "url"

// nopCharsetConverter is an XML charset reader that performs no conversion.
// It is used to ignore the encoding that may be specified in the body of an S3 request.
func nopCharsetConverter(_ string, input io.Reader) (io.Reader, error) {
	return input, nil
}

// unknownElements collects the child elements that no other field of a struct decodes, so that
// they can be refused like S3 does. It must be tagged `xml:",any"`.
type unknownElements []struct{ XMLName xml.Name }

// hasText returns whether the character data of an element that only has child elements holds
// anything other than the whitespace that S3 allows between them. Like S3, it doesn't count a
// non-breaking space as whitespace.
func hasText(chardata string) bool {
	return strings.Trim(chardata, " \t\r\n") != ""
}

func xmlDecoder(body io.Reader, v any) error {
	d := xml.NewDecoder(body)
	d.CharsetReader = nopCharsetConverter
	return d.Decode(v)
}

func extractVersionID(v url.Values) (string, error) {
	if !v.Has(xhttp.VersionID) {
		return "", nil
	}
	versionID := v.Get(xhttp.VersionID)
	if versionID == "" {
		return "", apierr.CodeEmptyVersionID
	}
	if err := validateVersionID(versionID); err != nil {
		return "", err
	}
	return versionID, nil
}

// validateVersionID checks that versionID is a version ID the object layer can address: hex that
// decodes to a 16-byte stream version ID.
//
// TODO: "null" addresses the object without a version ID, which the object layer can't address.
// Its latest version is only the same in buckets that were never versioned, so "null" is
// rejected until the object layer can address it.
func validateVersionID(versionID string) error {
	if versionID == nullVersionID {
		return apierr.CodeNotImplemented
	}
	if b, err := hex.DecodeString(versionID); err != nil || len(b) != 16 {
		return apierr.CodeInvalidVersionID
	}
	return nil
}

func extractContentMD5(h http.Header) ([]byte, error) {
	values := h[xhttp.ContentMD5]
	if len(values) == 0 {
		return nil, nil
	}
	md5Str := values[0]
	if md5Str == "" {
		return nil, apierr.CodeInvalidContentMD5
	}
	// S3 uses strict decoding. It rejects Base64 strings where the unused padding bits aren't zero.
	md5, err := base64.StdEncoding.Strict().DecodeString(md5Str)
	if err != nil {
		return nil, apierr.CodeInvalidContentMD5
	}
	if len(md5) != 16 {
		return nil, apierr.CodeInvalidContentMD5
	}
	return md5, nil
}

// tagError is a tag validation error, which is reported with its code and message.
type tagError struct {
	code    string
	message string
}

func (err tagError) Code() string  { return err.code }
func (err tagError) Error() string { return err.message }

var (
	errTooManyObjectTags = tagError{"BadRequest", "Object tags cannot be greater than 10"}
	errInvalidTagKey     = tagError{"InvalidTag", "The TagKey you have provided is invalid"}
	errInvalidTagValue   = tagError{"InvalidTag", "The TagValue you have provided is invalid"}
	errAWSObjectTagKey   = tagError{"InvalidTag", "Your TagKey cannot be prefixed with aws:"}
	errAWSBucketTagKey   = tagError{"InvalidTag", "System tags cannot be added/updated by requester"}

	errCreateBucketAWSTagKey        = tagError{"InvalidTag", `User-defined tag keys can't start with "aws:". This prefix is reserved for system tags. Remove "aws:" from your tag keys and try again.`}
	errCreateBucketAWSTagKeyAnyCase = tagError{"InvalidTag", `Invalid Tag. Tags cannot start with "aws:"(case insensitive) unless they are System Tags that start with "aws:"(case sensitive)`}
	errTooManyBucketTags            = tagError{"BadRequest", "Bucket tag count cannot be greater than 50"}
	errTooManyTags                  = tagError{"BadRequest", "Tags cannot be more than 50"}
	errDuplicateTagKey              = tagError{"InvalidTag", "Cannot provide multiple Tags with the same key"}

	// tagCharsRegexp matches the characters that S3 allows in tag keys and values.
	tagCharsRegexp = regexp.MustCompile(`^[\p{L}\p{Z}\p{N}_.:/=+\-@]*$`)
)

// createBucketTags is the Tags element of a CreateBucket configuration.
type createBucketTags struct {
	Text string `xml:",chardata"`
	Tags []struct {
		Text    string `xml:",chardata"`
		Key     []string
		Value   []string
		Unknown unknownElements `xml:",any"`
	} `xml:"Tag"`
	Unknown unknownElements `xml:",any"`
}

// validate refuses the tags like S3 does for CreateBucket, which differs from PutBucketTagging in
// its messages for tags with an aws: prefix. The tags themselves aren't used. Like S3, it reports a
// malformed document, then an invalid key or value or a prefix that isn't exactly "aws:" in any tag
// in order, then a prefix of "aws:", and the number of tags last.
func (t createBucketTags) validate() error {
	if len(t.Unknown) > 0 || hasText(t.Text) {
		return apierr.CodeMalformedXML
	}
	for _, tag := range t.Tags {
		if len(tag.Key) != 1 || len(tag.Value) != 1 || len(tag.Unknown) > 0 || hasText(tag.Text) {
			return apierr.CodeMalformedXML
		}
	}
	hasAWSPrefix := func(key string) bool { return strings.HasPrefix(key, "aws:") }
	for _, tag := range t.Tags {
		key, value := tag.Key[0], tag.Value[0]
		switch {
		case key == "" || utf8.RuneCountInString(key) > 128 || !tagCharsRegexp.MatchString(key):
			return errInvalidTagKey
		case utf8.RuneCountInString(value) > 256 || !tagCharsRegexp.MatchString(value):
			return errInvalidTagValue
		case strings.HasPrefix(strings.ToLower(key), "aws:") && !hasAWSPrefix(key):
			return errCreateBucketAWSTagKeyAnyCase
		}
	}
	for _, tag := range t.Tags {
		if hasAWSPrefix(tag.Key[0]) {
			return errCreateBucketAWSTagKey
		}
	}
	if len(t.Tags) > 50 {
		return errTooManyBucketTags
	}
	return nil
}

// validateTaggingHeader validates the value of the x-amz-tagging header and returns it without the
// empty pairs and trailing equals signs that S3 ignores, so that it can be stored and parsed as a
// query string.
func validateTaggingHeader(header string) (string, error) {
	// url.ParseQuery merges duplicate keys, so the pairs are split manually.
	tagMap := make(map[string]string)
	var pairs []string
	for pair := range strings.SplitSeq(header, "&") {
		if pair == "" {
			continue
		}
		// Like S3, trailing equals signs are dropped, then an empty key or a second unescaped "="
		// makes the header invalid. A ";" isn't a separator, so it's validated as part of a tag.
		pair = strings.TrimRight(pair, "=")
		rawKey, rawValue, _ := strings.Cut(pair, "=")
		key, keyErr := url.QueryUnescape(rawKey)
		value, valueErr := url.QueryUnescape(rawValue)
		if _, dup := tagMap[key]; dup || keyErr != nil || valueErr != nil || key == "" || strings.Contains(rawValue, "=") {
			return "", apierr.CodeInvalidTaggingHeader
		}
		tagMap[key] = value
		pairs = append(pairs, pair)
	}
	if len(tagMap) > 10 {
		return "", errTooManyObjectTags
	}
	for key, value := range tagMap {
		if err := checkTag(key, value); err != nil {
			return "", err
		}
	}
	if err := validateTags(tagMap, true); err != nil {
		return "", err
	}
	return strings.Join(pairs, "&"), nil
}

// parseTaggingXML parses a Tagging XML document and validates its tags. Like S3, any root element is
// accepted, but unknown and repeated elements are refused as MalformedXML.
func parseTaggingXML(r io.Reader, isObject bool) (objectlayer.Tags, error) {
	var doc struct {
		Text   string `xml:",chardata"`
		TagSet []struct {
			Text string `xml:",chardata"`
			Tags []struct {
				Text    string `xml:",chardata"`
				Key     []string
				Value   []string
				Unknown unknownElements `xml:",any"`
			} `xml:"Tag"`
			Unknown unknownElements `xml:",any"`
		}
		Unknown unknownElements `xml:",any"`
	}
	if err := xmlDecoder(r, &doc); err != nil {
		return nil, err
	}
	if len(doc.TagSet) > 1 || len(doc.Unknown) > 0 || hasText(doc.Text) {
		return nil, apierr.CodeMalformedXML
	}

	type tag struct{ key, value string }
	var list []tag
	for _, set := range doc.TagSet {
		if len(set.Unknown) > 0 || hasText(set.Text) {
			return nil, apierr.CodeMalformedXML
		}
		for _, t := range set.Tags {
			if len(t.Key) != 1 || len(t.Value) != 1 || len(t.Unknown) > 0 || hasText(t.Text) {
				return nil, apierr.CodeMalformedXML
			}
			list = append(list, tag{t.Key[0], t.Value[0]})
		}
	}

	// Each tag is checked in order, then their number, and then that their keys are unique.
	for _, t := range list {
		if err := checkTag(t.key, t.value); err != nil {
			return nil, err
		}
	}
	switch {
	case isObject && len(list) > maxObjectTags:
		return nil, errTooManyObjectTags
	case !isObject && len(list) > maxBucketTags:
		return nil, errTooManyTags
	}
	tags := make(objectlayer.Tags, len(list))
	for _, t := range list {
		if _, ok := tags[t.key]; ok {
			return nil, errDuplicateTagKey
		}
		tags[t.key] = t.value
	}
	return tags, validateTags(tags, isObject)
}

// The most tags that an object and a bucket can have.
const (
	maxObjectTags = 10
	maxBucketTags = 50
)

// checkTag refuses an empty key, a key longer than 128 characters, a value longer than 256, and
// a key or value with an "&".
func checkTag(key, value string) error {
	if key == "" || utf8.RuneCountInString(key) > 128 || strings.Contains(key, "&") {
		return errInvalidTagKey
	}
	if utf8.RuneCountInString(value) > 256 || strings.Contains(value, "&") {
		return errInvalidTagValue
	}
	return nil
}

// parseObjectTags parses an object's tags as the object layer stores them, which is a query string
// like "key1=value1&key2=value2". Like when they're written, the tags are checked with checkTag.
func parseObjectTags(query string) (objectlayer.Tags, error) {
	values, err := url.ParseQuery(query)
	if err != nil {
		return nil, err
	}
	tags := make(objectlayer.Tags, len(values))
	for key := range values {
		value := values.Get(key)
		if err := checkTag(key, value); err != nil {
			return nil, err
		}
		tags[key] = value
	}
	if len(tags) > maxObjectTags {
		return nil, errTooManyObjectTags
	}
	return tags, nil
}

// encodeObjectTags encodes an object's tags as the object layer stores them, as a query string
// sorted by key.
func encodeObjectTags(tags objectlayer.Tags) string {
	values := make(url.Values, len(tags))
	for key, value := range tags {
		values.Set(key, value)
	}
	return values.Encode()
}

// parseObjectLockConfigXML parses an ObjectLockConfiguration XML document. Like S3, any root element
// is accepted, but unknown and repeated elements are refused as MalformedXML.
func parseObjectLockConfigXML(data []byte) (*objectlayer.ObjectLockConfig, error) {
	type retention struct {
		Text    string `xml:",chardata"`
		Mode    []string
		Days    []string
		Years   []string
		Unknown unknownElements `xml:",any"`
	}
	var doc struct {
		Text              string `xml:",chardata"`
		ObjectLockEnabled []string
		Rule              []struct {
			Text             string `xml:",chardata"`
			DefaultRetention []retention
			Unknown          unknownElements `xml:",any"`
		}
		Unknown unknownElements `xml:",any"`
	}
	if err := xmlDecoder(bytes.NewReader(data), &doc); err != nil {
		return nil, err
	}
	if len(doc.ObjectLockEnabled) > 1 || len(doc.Rule) > 1 || len(doc.Unknown) > 0 || hasText(doc.Text) {
		return nil, apierr.CodeMalformedXML
	}

	var config objectlayer.ObjectLockConfig
	for _, rule := range doc.Rule {
		if len(rule.DefaultRetention) != 1 || len(rule.Unknown) > 0 || hasText(rule.Text) {
			return nil, apierr.CodeMalformedXML
		}
		r := rule.DefaultRetention[0]
		if len(r.Mode) > 1 || len(r.Days) > 1 || len(r.Years) > 1 || len(r.Unknown) > 0 || hasText(r.Text) {
			return nil, apierr.CodeMalformedXML
		}
		var mode objectlayer.RetentionMode
		if len(r.Mode) == 1 {
			mode = objectlayer.RetentionMode(r.Mode[0])
		}
		// S3 refuses a valid mode without a period as an invalid request rather than MalformedXML.
		if mode.Valid() && len(r.Days) == 0 && len(r.Years) == 0 {
			return nil, apierr.CodeMissingDefaultRetentionPeriod
		}
		retention, err := parseDefaultRetention(mode, r.Days, r.Years)
		if err != nil {
			return nil, err
		}
		config.Rule = &objectlayer.ObjectLockRule{DefaultRetention: retention}
	}
	if len(doc.ObjectLockEnabled) != 1 || doc.ObjectLockEnabled[0] != "Enabled" {
		return nil, apierr.CodeMalformedXML
	}
	config.ObjectLockEnabled = doc.ObjectLockEnabled[0]
	return &config, nil
}

// The longest default retention periods, like S3.
const (
	maxDefaultRetentionDays  = 36500
	maxDefaultRetentionYears = 100
)

// parseDefaultRetention parses a DefaultRetention element with a mode and either Days or Years.
func parseDefaultRetention(mode objectlayer.RetentionMode, days, years []string) (objectlayer.DefaultRetention, error) {
	// A period is parsed like encoding/xml parses an integer: surrounding whitespace is ignored and
	// an empty element is 0.
	parsePeriod := func(values []string) (*int32, error) {
		if len(values) == 0 {
			return nil, nil
		}
		var period int32
		if values[0] != "" {
			n, err := strconv.ParseInt(strings.TrimSpace(values[0]), 10, 32)
			if err != nil {
				return nil, apierr.CodeMalformedXML
			}
			period = int32(n)
		}
		return &period, nil
	}
	retention := objectlayer.DefaultRetention{Mode: mode}
	var err error
	if retention.Days, err = parsePeriod(days); err != nil {
		return objectlayer.DefaultRetention{}, err
	}
	if retention.Years, err = parsePeriod(years); err != nil {
		return objectlayer.DefaultRetention{}, err
	}

	switch {
	case !mode.Valid(), retention.Days == nil && retention.Years == nil, retention.Days != nil && retention.Years != nil:
		return objectlayer.DefaultRetention{}, apierr.CodeMalformedXML
	case retention.Days != nil && *retention.Days <= 0, retention.Years != nil && *retention.Years <= 0:
		return objectlayer.DefaultRetention{}, apierr.CodeDefaultRetentionPeriodNotPositive
	case retention.Days != nil && *retention.Days > maxDefaultRetentionDays, retention.Years != nil && *retention.Years > maxDefaultRetentionYears:
		return objectlayer.DefaultRetention{}, apierr.CodeDefaultRetentionPeriodTooLarge
	}
	return retention, nil
}

// parseRetentionXML parses a Retention XML document. Like S3, any root element is accepted, but
// unknown and repeated elements are refused as MalformedXML.
func parseRetentionXML(data []byte) (*objectlayer.ObjectRetention, error) {
	var doc struct {
		Text            string `xml:",chardata"`
		Mode            []string
		RetainUntilDate []string
		Unknown         unknownElements `xml:",any"`
	}
	if err := xmlDecoder(bytes.NewReader(data), &doc); err != nil {
		return nil, err
	}
	if len(doc.Mode) > 1 || len(doc.RetainUntilDate) > 1 || len(doc.Unknown) > 0 || hasText(doc.Text) {
		return nil, apierr.CodeMalformedXML
	}

	var retention objectlayer.ObjectRetention
	if len(doc.Mode) == 1 {
		retention.Mode = objectlayer.RetentionMode(doc.Mode[0])
	}
	if len(doc.RetainUntilDate) == 1 {
		date, err := parseRetainUntilDate(doc.RetainUntilDate[0])
		if err != nil {
			return nil, err
		}
		retention.RetainUntilDate = date
	}

	// A mode needs a date and a date needs a mode. Without either, the retention is removed.
	hasDate := !retention.RetainUntilDate.IsZero()
	switch {
	case retention.Mode != "" && !retention.Mode.Valid(), retention.Mode.Valid() != hasDate:
		return nil, apierr.CodeMalformedXML
	case hasDate && retention.RetainUntilDate.Before(time.Now()):
		return nil, apierr.CodeRetainUntilDateInPast
	}
	return &retention, nil
}

// parseRetainUntilDate parses a RetainUntilDate element like S3: in RFC 3339, or without a time zone
// for UTC, with surrounding whitespace ignored.
func parseRetainUntilDate(value string) (time.Time, error) {
	value = strings.TrimSpace(value)
	if date, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return date, nil
	}
	if date, err := time.Parse("2006-01-02T15:04:05.999999999", value); err == nil {
		return date, nil
	}
	return time.Time{}, apierr.CodeMalformedXML
}

// parseLegalHoldXML parses a LegalHold XML document. Like S3, any root element is accepted, but
// unknown and repeated elements are refused as MalformedXML.
func parseLegalHoldXML(data []byte) (*objectlayer.ObjectLegalHold, error) {
	var doc struct {
		Text    string `xml:",chardata"`
		Status  []string
		Unknown unknownElements `xml:",any"`
	}
	if err := xmlDecoder(bytes.NewReader(data), &doc); err != nil {
		return nil, err
	}
	if len(doc.Status) > 1 || len(doc.Unknown) > 0 || hasText(doc.Text) {
		return nil, apierr.CodeMalformedXML
	}

	var legalHold objectlayer.ObjectLegalHold
	if len(doc.Status) == 1 {
		legalHold.Status = objectlayer.LegalHoldStatus(doc.Status[0])
	}
	if !legalHold.Status.Valid() {
		return nil, apierr.CodeMalformedXML
	}
	return &legalHold, nil
}

// versionNotFound returns err as objectlayer.VersionNotFound if it reports a missing object although
// a version was requested, because S3 then reports the version as missing.
func versionNotFound(err error, bucket, object, versionID string) error {
	if versionID != "" && errors.As(err, new(objectlayer.ObjectNotFound)) {
		return objectlayer.VersionNotFound{Bucket: bucket, Object: object, VersionID: versionID}
	}
	return err
}

// checkEncryptionHeaders refuses the server-side encryption requests of an object write that the
// gateway can't honour, with S3's errors. SSE-S3 (AES256) is accepted without reporting it back,
// because every object is encrypted anyway.
func checkEncryptionHeaders(h http.Header) error {
	values := h.Values(xhttp.AmzServerSideEncryption)
	if len(values) > 1 {
		return encryptionError(apierr.CodeInvalidEncryptionAlgorithm, h)
	}
	if len(values) == 1 {
		switch strings.TrimSpace(values[0]) {
		case xhttp.AmzEncryptionAES:
		case xhttp.AmzEncryptionKMS, "aws:kms:dsse":
			return apierr.CodeNotImplemented
		default:
			return encryptionError(apierr.CodeInvalidEncryptionMethod, h)
		}
		if sseCustomerKeyRequested(h) {
			return encryptionError(apierr.CodeCustomerKeyWithEncryptionMethod, h)
		}
	}
	if len(h.Values(xhttp.AmzServerSideEncryptionKmsID)) > 0 {
		return encryptionError(apierr.CodeKMSKeyWithoutKMSEncryption, h)
	}
	if len(h.Values(xhttp.AmzServerSideEncryptionKmsContext)) > 0 || sseCustomerKeyRequested(h) {
		return apierr.CodeNotImplemented
	}
	return nil
}

// encryptionError returns code's error naming the server-side encryption header and its value, if
// any, like S3.
func encryptionError(code apierr.Code, h http.Header) apierr.Response {
	resp, _ := code.ToResponse()
	resp.ArgumentName = strings.ToLower(xhttp.AmzServerSideEncryption)
	resp.ArgumentValue = h.Get(xhttp.AmzServerSideEncryption)
	return resp
}

// checkUploadPartHeaders refuses the headers that S3 doesn't accept on UploadPart and UploadPartCopy.
// When several are present, S3 reports the server-side encryption header first, then the website
// redirect location, then the headers that aren't valid in this context, and the metadata last.
func checkUploadPartHeaders(h http.Header, isCopy bool) error {
	if len(h.Values(xhttp.AmzServerSideEncryption)) > 0 {
		return encryptionError(apierr.CodeServerSideEncryptionNotValidForPart, h)
	}
	if len(h.Values(xhttp.AmzWebsiteRedirectLocation)) > 0 {
		return apierr.CodeWebsiteRedirectNotValidForPart
	}
	notValid := []string{xhttp.AmzStorageClass, xhttp.AmzObjectTagging, xhttp.AmzACL}
	if isCopy {
		notValid = append(notValid, xhttp.AmzMetadataDirective, xhttp.AmzTagDirective)
	}
	for _, name := range notValid {
		if len(h.Values(name)) > 0 {
			return apierr.CodeHeaderNotValidForPart
		}
	}
	for name := range h {
		if strings.HasPrefix(http.CanonicalHeaderKey(name), xhttp.AmzMetaPrefix) {
			return apierr.CodeMetadataNotValidForPart
		}
	}
	return nil
}

// validateTags checks the tag rules that checkTag doesn't: the reserved aws: prefix and allowed characters.
func validateTags(tagMap map[string]string, isObject bool) error {
	for key, value := range tagMap {
		if strings.HasPrefix(key, "aws:") {
			if isObject {
				return errAWSObjectTagKey
			}
			return errAWSBucketTagKey
		}
		if !tagCharsRegexp.MatchString(key) {
			return errInvalidTagKey
		}
		if !tagCharsRegexp.MatchString(value) {
			return errInvalidTagValue
		}
	}
	return nil
}

func getContentMD5ChecksumRequest(h http.Header) (checksumReq awsig.ChecksumRequest, present bool, err error) {
	md5, err := extractContentMD5(h)
	if err != nil {
		return awsig.ChecksumRequest{}, false, err
	}
	if md5 == nil {
		return awsig.ChecksumRequest{}, false, nil
	}
	req, err := awsig.NewChecksumRequest(awsig.AlgorithmMD5, base64.StdEncoding.EncodeToString(md5))
	if err != nil {
		return awsig.ChecksumRequest{}, true, apierr.CodeInvalidContentMD5
	}
	return req, true, nil
}

// checksumHeaders maps the X-Amz-Checksum-<algorithm> headers to the algorithms they carry.
var checksumHeaders = map[string]awsig.ChecksumAlgorithm{
	xhttp.AmzChecksumCRC32:     awsig.AlgorithmCRC32,
	xhttp.AmzChecksumCRC32C:    awsig.AlgorithmCRC32C,
	xhttp.AmzChecksumCRC64NVME: awsig.AlgorithmCRC64NVME,
	xhttp.AmzChecksumSHA1:      awsig.AlgorithmSHA1,
	xhttp.AmzChecksumSHA256:    awsig.AlgorithmSHA256,
}

// unimplementedChecksumHeaders are X-Amz-Checksum-<algorithm> headers of algorithms that awsig
// can't verify. They're rejected with NotImplemented rather than InvalidChecksumAlgorithm, which
// S3 may answer instead, so that a client sending one sees why its request fails.
var unimplementedChecksumHeaders = []string{
	xhttp.AmzChecksumSHA512,
	xhttp.AmzChecksumMD5,
	xhttp.AmzChecksumXXHash64,
	xhttp.AmzChecksumXXHash3,
	xhttp.AmzChecksumXXHash128,
}

// checksumHeaderAlgorithm returns the algorithm of an X-Amz-Checksum-<algorithm> header.
func checksumHeaderAlgorithm(header string) (awsig.ChecksumAlgorithm, error) {
	header = http.CanonicalHeaderKey(header)
	if algorithm, ok := checksumHeaders[header]; ok {
		return algorithm, nil
	}
	if slices.Contains(unimplementedChecksumHeaders, header) {
		return 0, apierr.CodeChecksumsUnsupported
	}
	return 0, apierr.CodeInvalidChecksumAlgorithm
}

// checksumSize returns the decoded size of a checksum.
func checksumSize(algorithm awsig.ChecksumAlgorithm) int {
	switch algorithm {
	case awsig.AlgorithmCRC32, awsig.AlgorithmCRC32C:
		return crc32.Size
	case awsig.AlgorithmCRC64NVME:
		return crc64.Size
	case awsig.AlgorithmSHA1:
		return sha1.Size
	case awsig.AlgorithmSHA256:
		return sha256.Size
	default:
		return 0
	}
}

// checksumValueHeaders returns the X-Amz-Checksum-<algorithm> headers of h, sorted, and
// the algorithms they carry. It rejects unknown and unsupported algorithms.
func checksumValueHeaders(h http.Header) (headers []string, algorithms []awsig.ChecksumAlgorithm, err error) {
	for _, header := range slices.Sorted(maps.Keys(h)) {
		switch canonical := http.CanonicalHeaderKey(header); {
		case !strings.HasPrefix(canonical, xhttp.AmzChecksumPrefix),
			canonical == xhttp.AmzChecksumType,
			canonical == xhttp.AmzChecksumAlgorithm,
			canonical == xhttp.AmzChecksumMode:
			continue
		}
		algorithm, err := checksumHeaderAlgorithm(header)
		if err != nil {
			return nil, nil, err
		}
		headers = append(headers, header)
		algorithms = append(algorithms, algorithm)
	}
	return headers, algorithms, nil
}

// multipartChecksumHeaders returns the algorithm and type that the X-Amz-Checksum-Algorithm and
// X-Amz-Checksum-Type headers of a request that creates a multipart upload ask its checksums to
// have. Only CRC checksums can be of the whole object, and CRC64NVME checksums can only be.
func multipartChecksumHeaders(h http.Header) (objectlayer.ChecksumAlgorithm, objectlayer.ChecksumType, error) {
	invalid := func(description string) (objectlayer.ChecksumAlgorithm, objectlayer.ChecksumType, error) {
		return objectlayer.ChecksumAlgorithmNone, objectlayer.ChecksumTypeNone,
			apierr.Response{Code: "InvalidRequest", Description: description, HTTPStatusCode: http.StatusBadRequest}
	}

	name, typeName := h.Get(xhttp.AmzChecksumAlgorithm), h.Get(xhttp.AmzChecksumType)
	if name == "" {
		if typeName != "" {
			return invalid("The x-amz-checksum-type header can only be used with the x-amz-checksum-algorithm header.")
		}
		return objectlayer.ChecksumAlgorithmNone, objectlayer.ChecksumTypeNone, nil
	}
	algorithm, err := checksumHeaderAlgorithm(xhttp.AmzChecksumPrefix + name)
	switch {
	case errors.Is(err, apierr.CodeChecksumsUnsupported):
		return objectlayer.ChecksumAlgorithmNone, objectlayer.ChecksumTypeNone, err
	case err != nil:
		return invalid("Checksum algorithm provided is unsupported.")
	}

	isCRC := algorithm == awsig.AlgorithmCRC32 || algorithm == awsig.AlgorithmCRC32C || algorithm == awsig.AlgorithmCRC64NVME
	var checksumType objectlayer.ChecksumType
	switch typeName {
	case "":
	case "COMPOSITE":
		if algorithm == awsig.AlgorithmCRC64NVME {
			return invalid("The COMPOSITE checksum type cannot be used with the CRC64NVME checksum algorithm.")
		}
		checksumType = objectlayer.ChecksumTypeComposite
	case "FULL_OBJECT":
		if !isCRC {
			return invalid("The FULL_OBJECT checksum type cannot be used with the " + strings.ToUpper(algorithm.String()) + " checksum algorithm.")
		}
		checksumType = objectlayer.ChecksumTypeFullObject
	default:
		return invalid("Value for x-amz-checksum-type header is invalid.")
	}
	objAlgorithm, err := objectChecksumAlgorithm(algorithm)
	return objAlgorithm, checksumType, err
}

// completeChecksumHeaders returns the checksum type and the whole object's checksum that the
// X-Amz-Checksum-Type and X-Amz-Checksum-<algorithm> headers of a CompleteMultipartUpload request
// name. Like S3, the type is in any case.
func completeChecksumHeaders(h http.Header) (checksumType objectlayer.ChecksumType, algorithm objectlayer.ChecksumAlgorithm, value string, err error) {
	if typeName, ok := h[xhttp.AmzChecksumType]; ok {
		switch {
		case len(typeName) == 1 && strings.EqualFold(typeName[0], "COMPOSITE"):
			checksumType = objectlayer.ChecksumTypeComposite
		case len(typeName) == 1 && strings.EqualFold(typeName[0], "FULL_OBJECT"):
			checksumType = objectlayer.ChecksumTypeFullObject
		default:
			return 0, 0, "", apierr.Response{Code: "InvalidRequest", Description: "Value for x-amz-checksum-type header is invalid.", HTTPStatusCode: http.StatusBadRequest}
		}
	}

	headers, algorithms, err := checksumValueHeaders(h)
	switch {
	case err != nil:
		return 0, 0, "", err
	case len(headers) > 1:
		return 0, 0, "", apierr.CodeMultipleChecksums
	case len(headers) == 0:
		return checksumType, objectlayer.ChecksumAlgorithmNone, "", nil
	}
	values := h[headers[0]]
	// A composite checksum may end with -<number of parts>.
	sum, parts, hasParts := strings.Cut(values[0], "-")
	decoded, decodeErr := base64.StdEncoding.Strict().DecodeString(sum)
	partsCount, partsErr := strconv.Atoi(parts)
	if len(values) != 1 || decodeErr != nil || len(decoded) != checksumSize(algorithms[0]) || hasParts && (partsErr != nil || partsCount < 1) {
		return 0, 0, "", apierr.Response{
			Code:           "InvalidRequest",
			Description:    "Value for x-amz-checksum-" + algorithms[0].String() + " header is invalid.",
			HTTPStatusCode: http.StatusBadRequest,
		}
	}
	objAlgorithm, err := objectChecksumAlgorithm(algorithms[0])
	if err != nil {
		return 0, 0, "", err
	}
	return checksumType, objAlgorithm, values[0], nil
}

// getChecksumRequests returns the checksum requests for verifying a request body: its
// Content-MD5 header, and at most one X-Amz-Checksum-<algorithm> header or X-Amz-Trailer,
// which X-Amz-Sdk-Checksum-Algorithm must match if present.
func getChecksumRequests(h http.Header) ([]awsig.ChecksumRequest, error) {
	var reqs []awsig.ChecksumRequest
	req, present, err := getContentMD5ChecksumRequest(h)
	if err != nil {
		return nil, err
	}
	if present {
		reqs = append(reqs, req)
	}

	headers, algorithms, err := checksumValueHeaders(h)
	if err != nil {
		return nil, err
	}
	for i, header := range headers {
		invalid := apierr.Response{
			Code:           "InvalidRequest",
			Description:    "Value for x-amz-checksum-" + algorithms[i].String() + " header is invalid.",
			HTTPStatusCode: http.StatusBadRequest,
		}
		values := h[header]
		if len(values) != 1 {
			return nil, invalid
		}
		// awsig checks only the encoded length, which lets through values with extra padding.
		// TODO: decode strictly in awsig, so this check is not needed here.
		decoded, err := base64.StdEncoding.Strict().DecodeString(values[0])
		if err != nil || len(decoded) != checksumSize(algorithms[i]) {
			return nil, invalid
		}
		req, err := awsig.NewChecksumRequest(algorithms[i], values[0])
		if err != nil {
			return nil, invalid
		}
		reqs = append(reqs, req)
	}

	// A trailing checksum needs a streaming payload with trailers, and such a payload must
	// declare its trailer.
	trailer := strings.TrimSpace(h.Get(xhttp.AmzTrailer))
	switch hasTrailer := strings.HasSuffix(h.Get(xhttp.AmzContentSha256), "-TRAILER"); {
	case hasTrailer && trailer == "":
		return nil, apierr.CodeMalformedTrailer
	case !hasTrailer && trailer != "":
		return nil, apierr.CodeInvalidRequest
	}
	if trailer != "" {
		if !strings.HasPrefix(http.CanonicalHeaderKey(trailer), xhttp.AmzChecksumPrefix) {
			return nil, apierr.CodeInvalidRequest
		}
		algorithm, err := checksumHeaderAlgorithm(trailer)
		if err != nil {
			return nil, err
		}
		req, err := awsig.NewTrailingChecksumRequest(algorithm)
		if err != nil {
			return nil, apierr.CodeInvalidRequest
		}
		reqs = append(reqs, req)
		algorithms = append(algorithms, algorithm)
	}

	// S3 rejects requests that specify more than one checksum algorithm.
	if len(algorithms) > 1 {
		return nil, apierr.CodeMultipleChecksums
	}

	if sdkAlgorithm := h.Get(xhttp.AmzSdkChecksumAlgorithm); sdkAlgorithm != "" {
		algorithm, err := checksumHeaderAlgorithm(xhttp.AmzChecksumPrefix + sdkAlgorithm)
		switch {
		case errors.Is(err, apierr.CodeChecksumsUnsupported):
			return nil, err
		case err != nil:
			return nil, apierr.CodeInvalidSdkChecksumAlgorithm
		case len(algorithms) == 0:
			return nil, apierr.CodeMissingChecksumForSdkAlgorithm
		case algorithm != algorithms[0]:
			return nil, apierr.CodeInvalidSdkChecksumAlgorithm
		}
	}

	return reqs, nil
}

// requestedChecksum returns the X-Amz-Checksum-<algorithm> header or trailer of a request whose
// body is verified with getChecksumRequests, which allows at most one, and its algorithm.
func requestedChecksum(h http.Header) (header string, algorithm awsig.ChecksumAlgorithm, ok bool) {
	trailer := http.CanonicalHeaderKey(strings.TrimSpace(h.Get(xhttp.AmzTrailer)))
	for header, algorithm := range checksumHeaders {
		if _, requested := h[header]; requested || header == trailer {
			return header, algorithm, true
		}
	}
	return "", 0, false
}

// setChecksumHeaders sets the X-Amz-Checksum-<algorithm> response header for the checksum that
// the request header h asked to verify while reading a request body and reports whether it set
// it. The SHA-256 of a signed payload isn't echoed unless it was asked for.
func setChecksumHeaders(w http.ResponseWriter, h http.Header, body awsig.Reader) (set bool) {
	header, algorithm, ok := requestedChecksum(h)
	if !ok {
		return false
	}
	sums, err := body.Checksums()
	if err != nil {
		return false
	}
	sum, ok := sums[algorithm]
	if !ok {
		return false
	}
	w.Header().Set(header, base64.StdEncoding.EncodeToString(sum))
	return true
}

// setPutChecksumHeaders sets the checksum headers of a response to a request that put an object:
// the checksum that h asked to verify, or else the one stored with the object, such as a default
// one, like S3.
func setPutChecksumHeaders(w http.ResponseWriter, h http.Header, body awsig.Reader, objInfo objectlayer.ObjectInfo) {
	if setChecksumHeaders(w, h, body) {
		w.Header().Set(xhttp.AmzChecksumType, "FULL_OBJECT")
		return
	}
	setObjectChecksumHeaders(w, objInfo, nil)
}

// objectChecksumAlgorithms maps the algorithms of the checksums that objects can be stored with.
var objectChecksumAlgorithms = map[awsig.ChecksumAlgorithm]objectlayer.ChecksumAlgorithm{
	awsig.AlgorithmCRC32:     objectlayer.ChecksumAlgorithmCRC32,
	awsig.AlgorithmCRC32C:    objectlayer.ChecksumAlgorithmCRC32C,
	awsig.AlgorithmCRC64NVME: objectlayer.ChecksumAlgorithmCRC64NVME,
	awsig.AlgorithmSHA1:      objectlayer.ChecksumAlgorithmSHA1,
	awsig.AlgorithmSHA256:    objectlayer.ChecksumAlgorithmSHA256,
}

// objectChecksumAlgorithm returns the algorithm that objects store checksums of algorithm with.
func objectChecksumAlgorithm(algorithm awsig.ChecksumAlgorithm) (objectlayer.ChecksumAlgorithm, error) {
	if objAlgorithm, ok := objectChecksumAlgorithms[algorithm]; ok {
		return objAlgorithm, nil
	}
	return objectlayer.ChecksumAlgorithmNone, apierr.CodeChecksumsUnsupported
}

// requestedObjectChecksumAlgorithm returns the algorithm of the checksum that requestedChecksum
// finds in h for storing with an object, or ChecksumAlgorithmNone if there is none.
func requestedObjectChecksumAlgorithm(h http.Header) (objectlayer.ChecksumAlgorithm, error) {
	_, algorithm, ok := requestedChecksum(h)
	if !ok {
		return objectlayer.ChecksumAlgorithmNone, nil
	}
	return objectChecksumAlgorithm(algorithm)
}

// copyChecksumAlgorithm returns the algorithm that a CopyObject request asks the copy's checksum to
// have with X-Amz-Checksum-Algorithm, or ChecksumAlgorithmNone for the source's. Like S3, the name
// is trimmed and in any case.
func copyChecksumAlgorithm(h http.Header) (objectlayer.ChecksumAlgorithm, error) {
	name := strings.TrimSpace(h.Get(xhttp.AmzChecksumAlgorithm))
	if name == "" {
		return objectlayer.ChecksumAlgorithmNone, nil
	}
	algorithm, err := checksumHeaderAlgorithm(xhttp.AmzChecksumPrefix + name)
	switch {
	case errors.Is(err, apierr.CodeChecksumsUnsupported):
		return objectlayer.ChecksumAlgorithmNone, err
	case err != nil:
		// S3's message lists every algorithm it supports, so this one lists the gateway's.
		names := make([]string, 0, len(objectChecksumAlgorithms))
		for _, algorithm := range objectChecksumAlgorithms {
			names = append(names, algorithm.String())
		}
		slices.Sort(names)
		return objectlayer.ChecksumAlgorithmNone, apierr.Response{
			Code:           "InvalidRequest",
			Description:    "Checksum algorithm provided is unsupported. Please try again with any of the valid types: [" + strings.Join(names, ", ") + "]",
			HTTPStatusCode: http.StatusBadRequest,
		}
	}
	return objectChecksumAlgorithm(algorithm)
}

// checksumMode returns whether a GetObject or HeadObject request asks for the object's checksum.
// Like S3, ENABLED is the only value, in any case and with surrounding spaces.
func checksumMode(h http.Header) (enabled bool, err error) {
	values, ok := h[xhttp.AmzChecksumMode]
	if !ok {
		return false, nil
	}
	if len(values) != 1 || !strings.EqualFold(strings.TrimSpace(values[0]), "ENABLED") {
		return false, apierr.Response{Code: "InvalidRequest", Description: "Value for x-amz-checksum-mode header is invalid.", HTTPStatusCode: http.StatusBadRequest}
	}
	return true, nil
}

// setObjectChecksumHeaders sets the headers of an object's checksum, which S3 only returns with
// the whole object, even for a range that covers it. For a part of an object that was uploaded in
// parts, it sets the part's checksum if the object's is composite, like S3.
func setObjectChecksumHeaders(w http.ResponseWriter, objInfo objectlayer.ObjectInfo, rangeSpec *objectlayer.HTTPRangeSpec) {
	if objInfo.Checksum.Algorithm == objectlayer.ChecksumAlgorithmNone {
		return
	}
	if objInfo.PartsCount > 0 && len(objInfo.Parts) == 1 {
		var value string
		switch {
		case objInfo.Checksum.Composite:
			value = objInfo.Parts[0].Checksum.Value
		case objInfo.PartsCount == 1:
			// Like S3, the only part of an object with a full object checksum is sent with it, but
			// no other part is, even when the other parts are empty.
			value = objInfo.Checksum.Value
		}
		if value != "" {
			w.Header().Set(xhttp.AmzChecksumPrefix+objInfo.Checksum.Algorithm.String(), value)
			w.Header().Set(xhttp.AmzChecksumType, checksumType(objInfo.Checksum))
		}
		return
	}
	if rangeSpec != nil {
		start, length, err := rangeOffsetLength(rangeSpec, objInfo.Size)
		if err != nil || start != 0 || length != objInfo.Size {
			return
		}
	}
	w.Header().Set(xhttp.AmzChecksumPrefix+objInfo.Checksum.Algorithm.String(), objInfo.Checksum.Value)
	w.Header().Set(xhttp.AmzChecksumType, checksumType(objInfo.Checksum))
}

// checksumType returns the S3 type of a checksum.
func checksumType(checksum objectlayer.Checksum) string {
	if checksum.Composite {
		return "COMPOSITE"
	}
	return "FULL_OBJECT"
}

// s3EncodeName encodes name if encodingType asks for url encoding. Like S3, a space is encoded as
// '+'.
func s3EncodeName(name string, encodingType string) (result string) {
	if strings.ToLower(encodingType) == urlEncodingType {
		return s3URLEncode(name)
	}
	return name
}

// governanceBypassSet returns whether h asks to bypass governance mode retention.
func governanceBypassSet(h http.Header) bool {
	return strings.EqualFold(h.Get(xhttp.AmzObjectLockBypassRetGovernance), "true")
}

// removeObjectLockMetadata removes the object lock entries of metadata, which are set from a
// request's headers rather than copied.
func removeObjectLockMetadata(metadata map[string]string) {
	for _, key := range []string{xhttp.AmzObjectLockMode, xhttp.AmzObjectLockRetainUntilDate, xhttp.AmzObjectLockLegalHold} {
		delete(metadata, key)
		delete(metadata, strings.ToLower(key))
	}
}

// parseObjectLockHeaders parses the object lock headers of a request that writes an object. The
// mode is empty if the request doesn't ask for a retention, and the legal hold status is empty if it
// doesn't ask for a legal hold.
func parseObjectLockHeaders(h http.Header) (retMode objectlayer.RetentionMode, retDate time.Time, legalHold objectlayer.ObjectLegalHold, err error) {
	retentionRequested := hasAnyHeader(h, xhttp.AmzObjectLockMode, xhttp.AmzObjectLockRetainUntilDate)
	legalHoldRequested := hasAnyHeader(h, xhttp.AmzObjectLockLegalHold)

	// The headers are checked like S3, in its order, which doesn't accept lower case values and
	// answers InvalidArgument.
	fail := func(err error) (objectlayer.RetentionMode, time.Time, objectlayer.ObjectLegalHold, error) {
		return "", time.Time{}, objectlayer.ObjectLegalHold{}, err
	}
	switch {
	case len(h.Values(xhttp.AmzObjectLockMode)) > 1:
		return fail(apierr.CodeMultipleWORMModes)
	case len(h.Values(xhttp.AmzObjectLockLegalHold)) > 1:
		return fail(apierr.CodeMultipleWORMLegalHolds)
	case len(h.Values(xhttp.AmzObjectLockRetainUntilDate)) > 1:
		return fail(apierr.CodeMultipleWORMRetentionDates)
	}

	if retentionRequested && (len(h.Values(xhttp.AmzObjectLockMode)) == 0 || len(h.Values(xhttp.AmzObjectLockRetainUntilDate)) == 0) {
		return fail(apierr.CodeObjectLockHeadersRequiredTogether)
	}

	status := objectlayer.LegalHoldStatus(h.Get(xhttp.AmzObjectLockLegalHold))
	if legalHoldRequested && !status.Valid() {
		return fail(apierr.CodeInvalidLegalHoldHeader)
	}

	if retentionRequested {
		date, err := time.Parse(time.RFC3339, h.Get(xhttp.AmzObjectLockRetainUntilDate))
		if err != nil {
			return fail(apierr.CodeInvalidRetainUntilDateHeader)
		}
		if date.Before(time.Now()) {
			return fail(apierr.CodeRetainUntilDateInPast)
		}
		retMode = objectlayer.RetentionMode(h.Get(xhttp.AmzObjectLockMode))
		if !retMode.Valid() {
			return fail(apierr.CodeUnknownWORMModeDirective)
		}
		// S3 keeps the date in milliseconds.
		retDate = date.Truncate(time.Millisecond)
	}

	if legalHoldRequested {
		legalHold = objectlayer.ObjectLegalHold{XMLNS: s3XMLNS, Status: status}
	}

	return retMode, retDate, legalHold, nil
}
