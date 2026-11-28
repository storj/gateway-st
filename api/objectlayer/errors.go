// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.
// This file incorporates code from MinIO Cloud Storage and includes changes made by Storj Labs, Inc.

/*
 * MinIO Cloud Storage, (C) 2015, 2016, 2017, 2018 MinIO, Inc.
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

import "fmt"

// genericError is what most of the object layer's errors are: the bucket, object and version that
// the error is about, and optionally its cause.
type genericError struct {
	Bucket    string
	Object    string
	VersionID string
	Err       error
}

// BucketNameInvalid is returned for an invalid bucket name.
type BucketNameInvalid genericError

// Error implements error.
func (e BucketNameInvalid) Error() string { return "Bucket name invalid: " + e.Bucket }

// BucketNotFound is returned for a bucket that doesn't exist.
type BucketNotFound genericError

// Error implements error.
func (e BucketNotFound) Error() string { return "Bucket not found: " + e.Bucket }

// BucketAlreadyExists is returned for a bucket name that's taken.
type BucketAlreadyExists genericError

// Error implements error.
func (e BucketAlreadyExists) Error() string {
	return "The requested bucket name is not available. The bucket namespace is shared by all users of the system. Please select a different name and try again."
}

// BucketNotEmpty is returned when a bucket that isn't empty is deleted.
type BucketNotEmpty genericError

// Error implements error.
func (e BucketNotEmpty) Error() string { return "Bucket not empty: " + e.Bucket }

// BucketTaggingNotFound is returned for a bucket without tags.
type BucketTaggingNotFound genericError

// Error implements error.
func (e BucketTaggingNotFound) Error() string { return "No bucket tags found for bucket: " + e.Bucket }

// BucketObjectLockConfigNotFound is returned for a bucket without object lock.
type BucketObjectLockConfigNotFound genericError

// Error implements error.
func (e BucketObjectLockConfigNotFound) Error() string {
	return "No bucket object lock configuration found for bucket: " + e.Bucket
}

// ObjectNameInvalid is returned for an invalid object key.
type ObjectNameInvalid genericError

// Error implements error.
func (e ObjectNameInvalid) Error() string { return "Object name invalid: " + e.Bucket + "/" + e.Object }

// ObjectNameTooLong is returned for an object key longer than MaxObjectKeyLength.
type ObjectNameTooLong genericError

// Error implements error.
func (e ObjectNameTooLong) Error() string {
	return "Object name too long: " + e.Bucket + "/" + e.Object
}

// ObjectNotFound is returned for an object that doesn't exist.
type ObjectNotFound genericError

// Error implements error.
func (e ObjectNotFound) Error() string { return "Object not found: " + e.Bucket + "/" + e.Object }

// VersionNotFound is returned for an object version that doesn't exist.
type VersionNotFound genericError

// Error implements error.
func (e VersionNotFound) Error() string {
	return "Version not found: " + e.Bucket + "/" + e.Object + "(" + e.VersionID + ")"
}

// ObjectTooSmall is returned for an object smaller than allowed.
type ObjectTooSmall genericError

// Error implements error.
func (e ObjectTooSmall) Error() string { return "size of the object less than what is expected" }

// ObjectTooLarge is returned for an object larger than allowed.
type ObjectTooLarge genericError

// Error implements error.
func (e ObjectTooLarge) Error() string { return "size of the object greater than what is allowed(5G)" }

// InvalidArgument is returned for an invalid argument, which Err explains.
type InvalidArgument genericError

// Error implements error.
func (e InvalidArgument) Error() string {
	if e.Err != nil {
		return "Invalid arguments provided for " + e.Bucket + "/" + e.Object + ": (" + e.Err.Error() + ")"
	}
	return "Invalid arguments provided for " + e.Bucket + "/" + e.Object
}

// IncompleteBody is returned for data that ends before its declared size, which Err may explain.
type IncompleteBody genericError

// Error implements error.
func (e IncompleteBody) Error() string { return e.Bucket + "/" + e.Object + " has incomplete body" }

// MethodNotAllowed is returned for an operation that the object doesn't allow, such as reading a
// delete marker.
type MethodNotAllowed genericError

// Error implements error.
func (e MethodNotAllowed) Error() string { return "Method not allowed: " + e.Bucket + "/" + e.Object }

// PrefixAccessDenied is returned for a key that the credentials don't give access to.
type PrefixAccessDenied genericError

// Error implements error.
func (e PrefixAccessDenied) Error() string {
	return "Prefix access is denied: " + e.Bucket + "/" + e.Object
}

// InvalidUploadID is returned for a multipart upload that doesn't exist.
type InvalidUploadID struct {
	Bucket   string
	Object   string
	UploadID string
}

// Error implements error.
func (e InvalidUploadID) Error() string { return "Invalid upload id " + e.UploadID }

// InvalidPart is returned for a part of a multipart upload that doesn't exist or has another
// ETag.
type InvalidPart struct {
	PartNumber int
	ExpETag    string
	GotETag    string
}

// Error implements error.
func (e InvalidPart) Error() string {
	return fmt.Sprintf("Specified part could not be found. PartNumber %d, Expected %s, got %s", e.PartNumber, e.ExpETag, e.GotETag)
}

// PartTooSmall is returned for a part, other than the last one, that's smaller than allowed.
type PartTooSmall struct {
	PartSize   int64
	PartNumber int
	PartETag   string
}

// Error implements error.
func (e PartTooSmall) Error() string {
	return fmt.Sprintf("Part size for %d should be at least 5MB", e.PartNumber)
}

// InvalidRange is returned for a range that the object doesn't have.
type InvalidRange struct {
	OffsetBegin  int64
	OffsetEnd    int64
	ResourceSize int64
}

// Error implements error.
func (e InvalidRange) Error() string {
	return fmt.Sprintf("The requested range \"bytes %d-%d/%d\" is not satisfiable.", e.OffsetBegin, e.OffsetEnd, e.ResourceSize)
}

// NotImplemented is returned for an operation that the object layer doesn't implement, which
// Message explains.
type NotImplemented struct {
	Message string
}

// Error implements error.
func (e NotImplemented) Error() string { return e.Message }

// OperationTimedOut is returned when an operation takes too long.
type OperationTimedOut struct{}

// Error implements error.
func (e OperationTimedOut) Error() string { return "Operation timed out" }

// PreConditionFailed is returned by GetObjectNInfo when ObjectOptions.CheckPrecondFn reports that
// a precondition failed.
type PreConditionFailed struct{}

// Error implements error.
func (e PreConditionFailed) Error() string {
	return "At least one of the pre-conditions you specified did not hold"
}
