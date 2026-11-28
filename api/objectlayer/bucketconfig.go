// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.
// This file incorporates code from MinIO Cloud Storage and includes changes made by Storj Labs, Inc.

/*
 * MinIO Cloud Storage, (C) 2018-2020 MinIO, Inc.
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
	"encoding/xml"
	"time"
)

// Versioning is a bucket's versioning configuration.
type Versioning struct {
	XMLNS   string          `xml:"xmlns,attr,omitempty"`
	XMLName xml.Name        `xml:"VersioningConfiguration"`
	Status  VersioningState `xml:"Status,omitempty"`
}

// VersioningState is the versioning state of a bucket.
type VersioningState string

// The versioning states of a bucket that has had versioning enabled.
const (
	VersioningEnabled   VersioningState = "Enabled"
	VersioningSuspended VersioningState = "Suspended"
)

// Tags are the tags of a bucket or object, by key.
type Tags map[string]string

// RetentionMode is the retention mode of an object.
type RetentionMode string

// The retention modes of an object.
const (
	RetentionGovernance RetentionMode = "GOVERNANCE"
	RetentionCompliance RetentionMode = "COMPLIANCE"
)

// Valid returns whether the mode is a retention mode.
func (mode RetentionMode) Valid() bool {
	return mode == RetentionGovernance || mode == RetentionCompliance
}

// LegalHoldStatus is the legal hold status of an object.
type LegalHoldStatus string

// The legal hold statuses of an object.
const (
	LegalHoldOn  LegalHoldStatus = "ON"
	LegalHoldOff LegalHoldStatus = "OFF"
)

// Valid returns whether the status is a legal hold status.
func (status LegalHoldStatus) Valid() bool {
	return status == LegalHoldOn || status == LegalHoldOff
}

// ObjectLockConfig is a bucket's object lock configuration.
type ObjectLockConfig struct {
	XMLNS   string   `xml:"xmlns,attr,omitempty"`
	XMLName xml.Name `xml:"ObjectLockConfiguration"`
	// ObjectLockEnabled is "Enabled" for a bucket with object lock.
	ObjectLockEnabled string          `xml:"ObjectLockEnabled"`
	Rule              *ObjectLockRule `xml:"Rule,omitempty"`
}

// ObjectLockRule is the rule of an object lock configuration.
type ObjectLockRule struct {
	DefaultRetention DefaultRetention `xml:"DefaultRetention"`
}

// DefaultRetention is the retention that a bucket's new objects get. It has either Days or Years.
type DefaultRetention struct {
	XMLName xml.Name      `xml:"DefaultRetention"`
	Mode    RetentionMode `xml:"Mode"`
	Days    *int32        `xml:"Days"`
	Years   *int32        `xml:"Years"`
}

// ObjectRetention is the retention of an object.
type ObjectRetention struct {
	Mode            RetentionMode
	RetainUntilDate time.Time
}

// ObjectLegalHold is the legal hold of an object.
type ObjectLegalHold struct {
	XMLNS   string          `xml:"xmlns,attr,omitempty"`
	XMLName xml.Name        `xml:"LegalHold"`
	Status  LegalHoldStatus `xml:"Status,omitempty"`
}

// IsEmpty returns whether the object has no legal hold status.
func (l *ObjectLegalHold) IsEmpty() bool {
	return !l.Status.Valid()
}

// EventConfig is a bucket's notification configuration. It can have any of S3's destinations, and
// object layers refuse the ones they don't support.
type EventConfig struct {
	XMLNS      string        `xml:"xmlns,attr,omitempty"`
	XMLName    xml.Name      `xml:"NotificationConfiguration"`
	QueueList  []EventQueue  `xml:"QueueConfiguration,omitempty"`
	LambdaList []EventLambda `xml:"CloudFunctionConfiguration,omitempty"`
	TopicList  []EventTopic  `xml:"TopicConfiguration,omitempty"`
}

// EventQueue is a queue destination of a bucket's notifications.
type EventQueue struct {
	ID     string      `xml:"Id"`
	Filter EventFilter `xml:"Filter"`
	Events []EventName `xml:"Event"`
	ARN    EventARN    `xml:"Queue"`
}

// EventLambda is a Lambda function destination of a bucket's notifications.
type EventLambda struct {
	ID     string      `xml:"Id"`
	Filter EventFilter `xml:"Filter"`
	Events []EventName `xml:"Event"`
	// ARN is the function's ARN as it was given, such as
	// arn:aws:lambda:us-east-1:123456789012:function:name.
	ARN string `xml:"CloudFunction"`
}

// EventTopic is a topic destination of a bucket's notifications.
type EventTopic struct {
	ID     string      `xml:"Id"`
	Filter EventFilter `xml:"Filter"`
	Events []EventName `xml:"Event"`
	ARN    EventARN    `xml:"Topic"`
}

// EventName is the name of an event type, such as s3:ObjectCreated:Put.
type EventName string

// eventNames are the event types that notifications can be configured for, which are the ones
// that the satellite accepts.
var eventNames = map[EventName]bool{
	"s3:ObjectCreated:*":                   true,
	"s3:ObjectCreated:Put":                 true,
	"s3:ObjectCreated:Copy":                true,
	"s3:ObjectRemoved:*":                   true,
	"s3:ObjectRemoved:Delete":              true,
	"s3:ObjectRemoved:DeleteMarkerCreated": true,
}

// Valid returns whether name is an event type that notifications can be configured for.
func (name EventName) Valid() bool {
	return eventNames[name]
}

// EventFilter filters the objects that a destination is notified about by their keys.
type EventFilter struct {
	Rules []EventFilterRule
}

// MarshalXML implements xml.Marshaler. A filter without rules isn't encoded.
func (filter EventFilter) MarshalXML(e *xml.Encoder, start xml.StartElement) error {
	if len(filter.Rules) == 0 {
		return nil
	}
	type s3Key struct {
		Rules []EventFilterRule `xml:"FilterRule"`
	}
	return e.EncodeElement(struct {
		S3Key s3Key `xml:"S3Key"`
	}{s3Key(filter)}, start)
}

// EventFilterRule is a rule of a filter: a prefix or suffix that keys must have.
type EventFilterRule struct {
	// Name is "prefix" or "suffix".
	Name  string `xml:"Name"`
	Value string `xml:"Value"`
}

// EventARN names the destination of notifications: a Google Pub/Sub topic.
type EventARN struct {
	// AccountID is the GCP project ID.
	AccountID string
	// ResourceID is the topic ID.
	ResourceID string
}

// String returns the ARN as arn:gcp:pubsub::<account ID>:<resource ID>, or "" for an empty ARN.
func (arn EventARN) String() string {
	if arn.AccountID == "" && arn.ResourceID == "" {
		return ""
	}
	return "arn:gcp:pubsub::" + arn.AccountID + ":" + arn.ResourceID
}

// MarshalXML implements xml.Marshaler.
func (arn EventARN) MarshalXML(e *xml.Encoder, start xml.StartElement) error {
	return e.EncodeElement(arn.String(), start)
}
