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

	"storj.io/gateway/api/internal/xhttp"
)

// sseRequested returns whether h asks for any server-side encryption: SSE-S3, SSE-KMS or SSE-C.
func sseRequested(h http.Header) bool {
	return hasAnyHeader(h,
		xhttp.AmzServerSideEncryption,
		xhttp.AmzServerSideEncryptionKmsID,
		xhttp.AmzServerSideEncryptionKmsContext,
	) || sseCustomerKeyRequested(h)
}

// sseCustomerKeyRequested returns whether h has an SSE-C header. SSE-C copy headers are ignored.
func sseCustomerKeyRequested(h http.Header) bool {
	return hasAnyHeader(h,
		xhttp.AmzServerSideEncryptionCustomerAlgorithm,
		xhttp.AmzServerSideEncryptionCustomerKey,
		xhttp.AmzServerSideEncryptionCustomerKeyMD5,
	)
}

// sseCopyCustomerKeyRequested returns whether h has an SSE-C copy header.
func sseCopyCustomerKeyRequested(h http.Header) bool {
	return hasAnyHeader(h,
		xhttp.AmzServerSideEncryptionCopyCustomerAlgorithm,
		xhttp.AmzServerSideEncryptionCopyCustomerKey,
		xhttp.AmzServerSideEncryptionCopyCustomerKeyMD5,
	)
}

// hasAnyHeader returns whether h has any of keys, which must be in canonical form.
func hasAnyHeader(h http.Header, keys ...string) bool {
	for _, key := range keys {
		if _, ok := h[key]; ok {
			return true
		}
	}
	return false
}

// removeSensitiveHeaders removes the headers that must never be sent back to the client, such as
// SSE-C keys.
func removeSensitiveHeaders(h http.Header) {
	h.Del(xhttp.AmzServerSideEncryptionCustomerKey)
	h.Del(xhttp.AmzServerSideEncryptionCopyCustomerKey)
	h.Del(xhttp.AmzMetaUnencryptedContentLength)
	h.Del(xhttp.AmzMetaUnencryptedContentMD5)
}

// removeSensitiveMetadata removes the entries of metadata that must never be stored, such as SSE-C
// keys.
func removeSensitiveMetadata(metadata map[string]string) {
	delete(metadata, xhttp.AmzServerSideEncryptionCustomerKey)
	delete(metadata, xhttp.AmzServerSideEncryptionCopyCustomerKey)
	delete(metadata, xhttp.AmzMetaUnencryptedContentLength)
	delete(metadata, xhttp.AmzMetaUnencryptedContentMD5)
}

// removeSSEMetadata removes the server-side encryption entries of metadata.
func removeSSEMetadata(metadata map[string]string) {
	delete(metadata, xhttp.AmzServerSideEncryption)
	delete(metadata, xhttp.AmzServerSideEncryptionKmsID)
	delete(metadata, xhttp.AmzServerSideEncryptionKmsContext)
	delete(metadata, xhttp.AmzServerSideEncryptionCustomerAlgorithm)
	delete(metadata, xhttp.AmzServerSideEncryptionCustomerKey)
	delete(metadata, xhttp.AmzServerSideEncryptionCustomerKeyMD5)
	delete(metadata, xhttp.AmzServerSideEncryptionCopyCustomerAlgorithm)
	delete(metadata, xhttp.AmzServerSideEncryptionCopyCustomerKey)
	delete(metadata, xhttp.AmzServerSideEncryptionCopyCustomerKeyMD5)
}
