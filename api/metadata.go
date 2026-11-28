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
	"net/http"
	"net/url"
	"strings"

	"github.com/amwolff/awsig"

	"storj.io/gateway/api/apierr"
	"storj.io/gateway/api/internal/xhttp"
)

const streamingContentEncoding = "aws-chunked"

var metadataHeaders = []string{
	xhttp.CacheControl,
	xhttp.ContentEncoding,
	xhttp.ContentDisposition,
	xhttp.ContentLanguage,
	xhttp.ContentType,
	xhttp.Expires,
	xhttp.AmzStorageClass,
}

// userMetadataKeyPrefixes contains the prefixes of user-defined metadata keys.
// All values stored with a key starting with one of the following prefixes
// must be extracted from the header.
var userMetadataKeyPrefixes = []string{
	xhttp.AmzMetaPrefix,
	xhttp.MinIOMetaPrefix,
}

func extractMetadata(r *http.Request) (metadata map[string]string, err error) {
	metadata = make(map[string]string)

	ExtractMetadataFromQuery(r.URL, metadata)
	ExtractMetadataFromHeader(r.Header, metadata)
	setMetadataDefaults(metadata)

	return metadata, checkUserMetadataSize(metadata)
}

// maxUserMetadataSize is S3's limit on the size of an object's user-defined metadata.
const maxUserMetadataSize = 2 << 10

// checkUserMetadataSize returns apierr.CodeMetadataTooLarge if the user-defined metadata is larger
// than S3 allows. Its size is the sum of the lengths of each key, without its prefix, and value.
func checkUserMetadataSize(metadata map[string]string) error {
	var size int
	for key, value := range metadata {
		for _, prefix := range userMetadataKeyPrefixes {
			if strings.HasPrefix(key, prefix) {
				size += len(key) - len(prefix) + len(value)
				break
			}
		}
	}
	if size > maxUserMetadataSize {
		return apierr.CodeMetadataTooLarge
	}
	return nil
}

// setMetadataDefaults sets the default Content-Type, removes sensitive entries and strips the
// aws-chunked Content-Encoding.
func setMetadataDefaults(metadata map[string]string) {
	if _, ok := metadata[xhttp.ContentType]; !ok {
		metadata[xhttp.ContentType] = "binary/octet-stream"
	}

	// https://github.com/google/security-research/security/advisories/GHSA-76wf-9vgp-pj7w
	for k := range metadata {
		if strings.EqualFold(k, xhttp.AmzMetaUnencryptedContentLength) || strings.EqualFold(k, xhttp.AmzMetaUnencryptedContentMD5) {
			delete(metadata, k)
		}
	}

	if contentEncoding, ok := metadata[xhttp.ContentEncoding]; ok {
		contentEncoding = removeChunkedContentEncoding(contentEncoding)
		if contentEncoding != "" {
			metadata[xhttp.ContentEncoding] = contentEncoding
		} else {
			delete(metadata, xhttp.ContentEncoding)
		}
	}
}

// ExtractMetadataFromQuery extracts object metadata from a URL's query string. Like S3, presigned
// or not, it extracts only user-defined metadata and a lowercase x-amz-storage-class, never
// headers such as Content-Type or Expires. In a SigV2 presigned URL, Expires is the URL's expiry.
func ExtractMetadataFromQuery(reqURL *url.URL, metadata map[string]string) {
	// S3 only extracts the values of query parameters whose key matches the casing of the last
	// instance of that key. Those values are then joined with a comma. For example:
	//
	// - "x-amz-meta-foo=bar&x-amz-meta-foo=baz" produces the value "bar,baz".
	// - "x-amz-meta-FOO=bar&x-amz-meta-foo=baz" produces the value "baz".
	// - "x-amz-meta-FOO=bar&x-amz-meta-foo=baz&x-amz-meta-FOO=quux" produces the value
	//   "bar,quux". "baz" is ignored because its key, "x-amz-meta-foo", does not match
	//   the casing of "x-amz-meta-FOO".

	queryKeys := QueryKeys(reqURL.RawQuery)
	queryValues, _ := url.ParseQuery(reqURL.RawQuery)

	// canonicalKeyToExact maps the canonical form of a query parameter key to
	// its last seen exact casing.
	canonicalKeyToExact := make(map[string]string)
	// exactKeyValues maps a query parameter key's last seen exact casing to a slice
	// containing the values associated with that casing.
	exactKeyValues := make(map[string][]string)

	trackKey := func(key, canonKey string) {
		canonicalKeyToExact[canonKey] = key
		if _, seen := exactKeyValues[key]; !seen {
			exactKeyValues[key] = queryValues[key]
		}
	}

	for _, key := range queryKeys {
		canonKey := http.CanonicalHeaderKey(key)
		// S3 ignores the storage class in any other casing.
		if key == strings.ToLower(xhttp.AmzStorageClass) {
			trackKey(key, canonKey)
			continue
		}
		for _, prefix := range userMetadataKeyPrefixes {
			if strings.HasPrefix(canonKey, prefix) {
				trackKey(key, canonKey)
				break
			}
		}
	}

	for canonKey, exactKey := range canonicalKeyToExact {
		values := exactKeyValues[exactKey]
		if len(values) > 0 {
			metadata[canonKey] = strings.Join(values, ",")
		}
	}
}

// QueryKeys returns a slice of query parameter keys in the order that they appear in the query string.
// Invalid query parameters (those that would be skipped by (*url.URL).Query()) are silently ignored.
func QueryKeys(rawQuery string) []string {
	parts := strings.Split(rawQuery, "&")
	keys := make([]string, 0, len(parts))

	for _, part := range parts {
		if part == "" {
			continue
		}
		rawKey, rawValue, _ := strings.Cut(part, "=")
		if strings.Contains(rawKey, ";") {
			continue
		}
		key, err := url.QueryUnescape(rawKey)
		if err != nil {
			continue
		}
		if _, err = url.QueryUnescape(rawValue); err != nil {
			continue
		}
		keys = append(keys, key)
	}

	return keys
}

// ExtractMetadataFromHeader extracts object metadata from an HTTP header. The keys of the header
// are expected to be canonicalized.
func ExtractMetadataFromHeader(h http.Header, metadata map[string]string) {
	for _, key := range metadataHeaders {
		if values, ok := h[key]; ok {
			metadata[key] = strings.Join(values, ",")
		}
	}
	for key, values := range h {
		for _, prefix := range userMetadataKeyPrefixes {
			if !strings.HasPrefix(key, prefix) {
				continue
			}
			metadata[key] = strings.Join(values, ",")
		}
	}
}

func removeChunkedContentEncoding(contentEncoding string) string {
	var builder strings.Builder
	builder.Grow(len(contentEncoding))

	var written bool
	for enc := range strings.SplitSeq(contentEncoding, ",") {
		if !strings.EqualFold(streamingContentEncoding, strings.TrimSpace(enc)) {
			if written {
				builder.WriteByte(',')
			} else {
				written = true
			}
			builder.WriteString(enc)
		}
	}

	return builder.String()
}

// ExtractMetadataFromPostForm extracts object metadata from a POST form. awsig canonicalizes
// the form keys, so no two keys differ only in case.
func ExtractMetadataFromPostForm(postForm awsig.PostForm) map[string]string {
	metadata := make(map[string]string, len(postForm))
	for _, key := range metadataHeaders {
		if postForm.Has(key) {
			metadata[key] = getPostFormValue(postForm, key)
		}
	}

	for key, elems := range postForm {
		for _, prefix := range userMetadataKeyPrefixes {
			if !strings.HasPrefix(key, prefix) {
				continue
			}
			values := make([]string, 0, len(elems))
			for _, elem := range elems {
				values = append(values, elem.Value)
			}
			metadata[key] = strings.Join(values, ",")
		}
	}

	setMetadataDefaults(metadata)
	return metadata
}
