// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.
// This file incorporates code from MinIO Cloud Storage and includes changes made by Storj Labs, Inc.

/*
 * MinIO Cloud Storage, (C) 2018 MinIO, Inc.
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
	"encoding/xml"
	"errors"
	"strings"

	"storj.io/gateway/api/apierr"
	"storj.io/gateway/api/objectlayer"
)

// parseNotificationConfigXML parses a NotificationConfiguration XML document. Errors that aren't
// apierr codes, such as for a document that isn't XML, are MalformedXML.
func parseNotificationConfigXML(data []byte) (*objectlayer.EventConfig, error) {
	var doc notificationConfigXML
	if err := xml.NewDecoder(bytes.NewReader(data)).Decode(&doc); err != nil {
		return nil, err
	}

	var config objectlayer.EventConfig
	for _, queue := range doc.QueueList {
		config.QueueList = append(config.QueueList, objectlayer.EventQueue{
			ID:     queue.ID,
			Filter: queue.Filter.toEventFilter(),
			Events: queue.Events,
			ARN:    queue.ARN,
		})
	}
	for _, lambda := range doc.LambdaList {
		config.LambdaList = append(config.LambdaList, objectlayer.EventLambda{
			ID:     lambda.ID,
			Filter: lambda.Filter.toEventFilter(),
			Events: lambda.Events,
			ARN:    lambda.ARN,
		})
	}
	for _, topic := range doc.TopicList {
		config.TopicList = append(config.TopicList, objectlayer.EventTopic{
			ID:     topic.ID,
			Filter: topic.Filter.toEventFilter(),
			Events: topic.Events,
			ARN:    topic.ARN,
		})
	}
	return &config, nil
}

// notificationConfigXML is a NotificationConfiguration document. Its elements are validated as
// they're decoded, in document order, and then it's refused if it has duplicate destinations.
type notificationConfigXML struct {
	XMLName    xml.Name                `xml:"NotificationConfiguration"`
	QueueList  []notificationQueueXML  `xml:"QueueConfiguration"`
	LambdaList []notificationLambdaXML `xml:"CloudFunctionConfiguration"`
	TopicList  []notificationTopicXML  `xml:"TopicConfiguration"`
}

// UnmarshalXML implements xml.Unmarshaler.
func (doc *notificationConfigXML) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	type config notificationConfigXML // without this method
	var parsed config
	if err := d.DecodeElement(&parsed, &start); err != nil {
		return err
	}
	for i, q1 := range parsed.QueueList {
		for _, q2 := range parsed.QueueList[i+1:] {
			if q1.equal(q2.notificationTargetXML) {
				return apierr.CodeOverlappingFilterNotification
			}
		}
	}
	for i, l1 := range parsed.LambdaList {
		for _, l2 := range parsed.LambdaList[i+1:] {
			if l1.equal(l2.notificationTargetXML) {
				return apierr.CodeOverlappingFilterNotification
			}
		}
	}
	for i, t1 := range parsed.TopicList {
		for _, t2 := range parsed.TopicList[i+1:] {
			if t1.equal(t2.notificationTargetXML) {
				return apierr.CodeOverlappingFilterNotification
			}
		}
	}
	*doc = notificationConfigXML(parsed)
	return nil
}

// notificationTargetXML holds the elements that destinations share. The ARN of a queue or topic is
// an objectlayer.EventARN, and a Lambda function's is kept as it was given.
type notificationTargetXML[ARN comparable] struct {
	ID     string
	Filter notificationFilterXML
	Events []objectlayer.EventName
	ARN    ARN
}

// validate refuses a destination without events or with an event twice.
func (t notificationTargetXML[ARN]) validate() error {
	if len(t.Events) == 0 {
		return errors.New("missing event name(s)")
	}
	seen := make(map[objectlayer.EventName]bool, len(t.Events))
	for _, name := range t.Events {
		if seen[name] {
			return apierr.CodeOverlappingConfigs
		}
		seen[name] = true
	}
	return nil
}

// equal returns whether t and other have the same ID, destination, filter rules and events, in any
// order.
func (t notificationTargetXML[ARN]) equal(other notificationTargetXML[ARN]) bool {
	return t.ID == other.ID && t.ARN == other.ARN &&
		sameSet(t.Filter.S3Key.Rules, other.Filter.S3Key.Rules) && sameSet(t.Events, other.Events)
}

type notificationQueueXML struct {
	notificationTargetXML[objectlayer.EventARN]
}

// UnmarshalXML implements xml.Unmarshaler.
func (q *notificationQueueXML) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	var parsed struct {
		ID     string                `xml:"Id"`
		Filter notificationFilterXML `xml:"Filter"`
		Events []eventNameXML        `xml:"Event"`
		ARN    eventARNXML           `xml:"Queue"`
	}
	if err := d.DecodeElement(&parsed, &start); err != nil {
		return err
	}
	target := notificationTargetXML[objectlayer.EventARN]{ID: parsed.ID, Filter: parsed.Filter, Events: eventNames(parsed.Events), ARN: parsed.ARN.EventARN}
	if err := target.validate(); err != nil {
		return err
	}
	q.notificationTargetXML = target
	return nil
}

type notificationLambdaXML struct {
	notificationTargetXML[string]
}

// UnmarshalXML implements xml.Unmarshaler.
func (l *notificationLambdaXML) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	var parsed struct {
		ID     string                `xml:"Id"`
		Filter notificationFilterXML `xml:"Filter"`
		Events []eventNameXML        `xml:"Event"`
		ARN    string                `xml:"CloudFunction"`
	}
	if err := d.DecodeElement(&parsed, &start); err != nil {
		return err
	}
	// The ARN is kept as it was given, because no object layer supports Lambda functions, but one is
	// required like for queues and topics.
	if parsed.ARN == "" {
		return apierr.CodeARNNotification
	}
	target := notificationTargetXML[string]{ID: parsed.ID, Filter: parsed.Filter, Events: eventNames(parsed.Events), ARN: parsed.ARN}
	if err := target.validate(); err != nil {
		return err
	}
	l.notificationTargetXML = target
	return nil
}

type notificationTopicXML struct {
	notificationTargetXML[objectlayer.EventARN]
}

// UnmarshalXML implements xml.Unmarshaler.
func (t *notificationTopicXML) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	var parsed struct {
		ID     string                `xml:"Id"`
		Filter notificationFilterXML `xml:"Filter"`
		Events []eventNameXML        `xml:"Event"`
		ARN    eventARNXML           `xml:"Topic"`
	}
	if err := d.DecodeElement(&parsed, &start); err != nil {
		return err
	}
	target := notificationTargetXML[objectlayer.EventARN]{ID: parsed.ID, Filter: parsed.Filter, Events: eventNames(parsed.Events), ARN: parsed.ARN.EventARN}
	if err := target.validate(); err != nil {
		return err
	}
	t.notificationTargetXML = target
	return nil
}

// eventNameXML is an Event element, which is refused as it's decoded if it isn't an event type.
type eventNameXML objectlayer.EventName

// UnmarshalXML implements xml.Unmarshaler.
func (name *eventNameXML) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	var s string
	if err := d.DecodeElement(&s, &start); err != nil {
		return err
	}
	if !objectlayer.EventName(s).Valid() {
		return apierr.CodeEventNotification
	}
	*name = eventNameXML(s)
	return nil
}

func eventNames(names []eventNameXML) []objectlayer.EventName {
	result := make([]objectlayer.EventName, len(names))
	for i, name := range names {
		result[i] = objectlayer.EventName(name)
	}
	return result
}

// eventARNXML is a Queue or Topic element: arn:gcp:pubsub::<project ID>:<topic ID>.
type eventARNXML struct {
	objectlayer.EventARN
}

// UnmarshalXML implements xml.Unmarshaler.
func (arn *eventARNXML) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	var s string
	if err := d.DecodeElement(&s, &start); err != nil {
		return err
	}
	tokens := strings.Split(s, ":")
	if len(tokens) != 6 || tokens[0] != "arn" || tokens[1] != "gcp" || tokens[2] != "pubsub" || tokens[3] != "" || tokens[4] == "" || tokens[5] == "" {
		return apierr.CodeARNNotification
	}
	arn.EventARN = objectlayer.EventARN{AccountID: tokens[4], ResourceID: tokens[5]}
	return nil
}

// notificationFilterXML is a Filter element.
type notificationFilterXML struct {
	S3Key filterRulesXML `xml:"S3Key"`
}

func (filter notificationFilterXML) toEventFilter() objectlayer.EventFilter {
	return objectlayer.EventFilter{Rules: filter.S3Key.Rules}
}

// filterRulesXML is an S3Key element, which may have one prefix and one suffix rule.
type filterRulesXML struct {
	Rules []objectlayer.EventFilterRule
}

// UnmarshalXML implements xml.Unmarshaler.
func (rules *filterRulesXML) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	var parsed struct {
		Rules []filterRuleXML `xml:"FilterRule"`
	}
	if err := d.DecodeElement(&parsed, &start); err != nil {
		return err
	}
	var result []objectlayer.EventFilterRule
	seen := make(map[string]bool)
	for _, rule := range parsed.Rules {
		if seen[rule.Name] {
			if rule.Name == "prefix" {
				return apierr.CodeFilterNamePrefix
			}
			return apierr.CodeFilterNameSuffix
		}
		seen[rule.Name] = true
		result = append(result, objectlayer.EventFilterRule(rule))
	}
	rules.Rules = result
	return nil
}

// filterRuleXML is a FilterRule element, which is refused as it's decoded if its name isn't prefix
// or suffix.
type filterRuleXML objectlayer.EventFilterRule

// UnmarshalXML implements xml.Unmarshaler.
func (rule *filterRuleXML) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	type filterRule filterRuleXML // without this method
	var parsed filterRule
	if err := d.DecodeElement(&parsed, &start); err != nil {
		return err
	}
	if parsed.Name != "prefix" && parsed.Name != "suffix" {
		return apierr.CodeFilterNameInvalid
	}
	*rule = filterRuleXML(parsed)
	return nil
}

// sameSet returns whether a and b have the same elements, ignoring order and duplicates.
func sameSet[T comparable](a, b []T) bool {
	setA := make(map[T]bool, len(a))
	for _, e := range a {
		setA[e] = true
	}
	setB := make(map[T]bool, len(b))
	for _, e := range b {
		setB[e] = true
	}
	if len(setA) != len(setB) {
		return false
	}
	for e := range setA {
		if !setB[e] {
			return false
		}
	}
	return true
}
