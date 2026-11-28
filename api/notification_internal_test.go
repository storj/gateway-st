// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package api

import (
	"testing"

	"github.com/stretchr/testify/require"

	"storj.io/gateway/api/apierr"
	"storj.io/gateway/api/objectlayer"
)

func TestParseNotificationConfigXML(t *testing.T) {
	const (
		topic    = `<Topic>arn:gcp:pubsub::project:topic</Topic>`
		lambda   = `<CloudFunction>arn:aws:lambda:us-east-1:123456789012:function:name</CloudFunction>`
		putEvent = `<Event>s3:ObjectCreated:Put</Event>`
	)
	config := func(body string) string {
		return `<NotificationConfiguration>` + body + `</NotificationConfiguration>`
	}

	got, err := parseNotificationConfigXML([]byte(config(`<TopicConfiguration><Id>id</Id>` +
		`<Filter><S3Key><FilterRule><Name>prefix</Name><Value>p/</Value></FilterRule></S3Key></Filter>` +
		putEvent + `<Event>s3:ObjectRemoved:*</Event>` + topic + `</TopicConfiguration>`)))
	require.NoError(t, err)
	require.Equal(t, &objectlayer.EventConfig{TopicList: []objectlayer.EventTopic{{
		ID:     "id",
		Filter: objectlayer.EventFilter{Rules: []objectlayer.EventFilterRule{{Name: "prefix", Value: "p/"}}},
		Events: []objectlayer.EventName{"s3:ObjectCreated:Put", "s3:ObjectRemoved:*"},
		ARN:    objectlayer.EventARN{AccountID: "project", ResourceID: "topic"},
	}}}, got)

	got, err = parseNotificationConfigXML([]byte(config(`<QueueConfiguration>` + putEvent + `<Queue>arn:gcp:pubsub::project:queue</Queue></QueueConfiguration>`)))
	require.NoError(t, err)
	require.Equal(t, []objectlayer.EventQueue{{
		Events: []objectlayer.EventName{"s3:ObjectCreated:Put"},
		ARN:    objectlayer.EventARN{AccountID: "project", ResourceID: "queue"},
	}}, got.QueueList)

	// Lambda functions are passed to the object layer, which decides whether it supports them.
	got, err = parseNotificationConfigXML([]byte(config(`<CloudFunctionConfiguration><Id>id</Id>` + putEvent + lambda + `</CloudFunctionConfiguration>`)))
	require.NoError(t, err)
	require.Equal(t, []objectlayer.EventLambda{{
		ID:     "id",
		Events: []objectlayer.EventName{"s3:ObjectCreated:Put"},
		ARN:    "arn:aws:lambda:us-east-1:123456789012:function:name",
	}}, got.LambdaList)

	got, err = parseNotificationConfigXML([]byte(config(``)))
	require.NoError(t, err)
	require.Equal(t, &objectlayer.EventConfig{}, got)

	for _, tt := range []struct {
		name string
		body string
		want error
	}{
		{"event the satellite doesn't support", `<TopicConfiguration><Event>s3:ObjectAccessed:Get</Event>` + topic + `</TopicConfiguration>`, apierr.CodeEventNotification},
		{"unknown event", `<TopicConfiguration><Event>s3:Bogus</Event>` + topic + `</TopicConfiguration>`, apierr.CodeEventNotification},
		{"repeated event", `<TopicConfiguration>` + putEvent + putEvent + topic + `</TopicConfiguration>`, apierr.CodeOverlappingConfigs},
		{"ARN of another service", `<TopicConfiguration>` + putEvent + `<Topic>arn:aws:sns:us-east-1:1:topic</Topic></TopicConfiguration>`, apierr.CodeARNNotification},
		{"ARN with a region", `<TopicConfiguration>` + putEvent + `<Topic>arn:gcp:pubsub:region:project:topic</Topic></TopicConfiguration>`, apierr.CodeARNNotification},
		{"filter rule name", `<TopicConfiguration><Filter><S3Key><FilterRule><Name>infix</Name></FilterRule></S3Key></Filter>` + putEvent + topic + `</TopicConfiguration>`, apierr.CodeFilterNameInvalid},
		{"two prefixes", `<TopicConfiguration><Filter><S3Key><FilterRule><Name>prefix</Name></FilterRule><FilterRule><Name>prefix</Name></FilterRule></S3Key></Filter>` + putEvent + topic + `</TopicConfiguration>`, apierr.CodeFilterNamePrefix},
		{"two suffixes", `<TopicConfiguration><Filter><S3Key><FilterRule><Name>suffix</Name></FilterRule><FilterRule><Name>suffix</Name></FilterRule></S3Key></Filter>` + putEvent + topic + `</TopicConfiguration>`, apierr.CodeFilterNameSuffix},
		{"same topic twice", `<TopicConfiguration>` + putEvent + topic + `</TopicConfiguration><TopicConfiguration>` + putEvent + topic + `</TopicConfiguration>`, apierr.CodeOverlappingFilterNotification},
		{"same Lambda function twice", `<CloudFunctionConfiguration>` + putEvent + lambda + `</CloudFunctionConfiguration><CloudFunctionConfiguration>` + putEvent + lambda + `</CloudFunctionConfiguration>`, apierr.CodeOverlappingFilterNotification},
		{"Lambda function without an ARN", `<CloudFunctionConfiguration>` + putEvent + `</CloudFunctionConfiguration>`, apierr.CodeARNNotification},
		{"Lambda function event the satellite doesn't support", `<CloudFunctionConfiguration><Event>s3:ObjectAccessed:Get</Event>` + lambda + `</CloudFunctionConfiguration>`, apierr.CodeEventNotification},
	} {
		_, err := parseNotificationConfigXML([]byte(config(tt.body)))
		require.ErrorIs(t, err, tt.want, tt.name)
	}

	// A destination without events is refused with a plain error, which the handler answers with
	// its MalformedXML fallback, and another root element is MalformedXML.
	_, err = parseNotificationConfigXML([]byte(config(`<TopicConfiguration>` + topic + `</TopicConfiguration>`)))
	require.Error(t, err)
	_, ok := errToResponse(err)
	require.False(t, ok)

	_, err = parseNotificationConfigXML([]byte(`<Other></Other>`))
	resp, ok := errToResponse(err)
	require.True(t, ok)
	require.Equal(t, "MalformedXML", resp.Code)
}
