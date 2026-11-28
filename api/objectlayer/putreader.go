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

package objectlayer

import (
	"encoding/hex"
	"errors"
	"io"

	"github.com/amwolff/awsig"
)

var (
	errNoEarlyChecksums = errors.New("objectlayer: checksums must not be requested until all data has been read")
	errBodyTooLarge     = errors.New("objectlayer: request body is larger than its declared size")
	errMissingMD5       = errors.New("objectlayer: the data didn't compute an MD5 checksum")
)

// PutObjReader is the data that PutObject and PutObjectPart store. Its source computes the
// checksums of what's read, and verifies the ones that the request names.
type PutObjReader struct {
	source awsig.Reader
	size   int64

	bytesRead int64
	eof       bool
}

// NewPutObjReader returns a PutObjReader of size bytes, or -1 if the size isn't known, that reads
// from source.
func NewPutObjReader(source awsig.Reader, size int64) *PutObjReader {
	return &PutObjReader{source: source, size: size}
}

// Read implements io.Reader.
func (r *PutObjReader) Read(p []byte) (int, error) {
	n, err := r.source.Read(p)
	r.bytesRead += int64(n)
	if errors.Is(err, io.EOF) {
		r.eof = true
	}
	return n, err
}

// Checksums returns the checksums of the data, which always include MD5. It must not be called
// until all of the data has been read.
func (r *PutObjReader) Checksums() (map[awsig.ChecksumAlgorithm][]byte, error) {
	// Consumers that stop after exactly size bytes (e.g. a wrapping reader limited to 0 bytes) never
	// observe io.EOF, so the read is finished here. This also runs the verification that the
	// source performs on EOF.
	if !r.eof && r.size >= 0 && r.bytesRead == r.size {
		n, err := io.Copy(io.Discard, r)
		if err != nil {
			return nil, err
		}
		if n > 0 {
			return nil, errBodyTooLarge
		}
	}
	if !r.eof {
		return nil, errNoEarlyChecksums
	}
	return r.source.Checksums()
}

// MD5HexString returns the hex-encoded MD5 checksum of the data. It must not be called until all
// of the data has been read.
func (r *PutObjReader) MD5HexString() (string, error) {
	checksums, err := r.Checksums()
	if err != nil {
		return "", err
	}
	md5, ok := checksums[awsig.AlgorithmMD5]
	if !ok {
		return "", errMissingMD5
	}
	return hex.EncodeToString(md5), nil
}
