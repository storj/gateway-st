// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package miniogw_test

import (
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"

	"storj.io/common/testcontext"
	"storj.io/common/testrand"
	"storj.io/storj/private/testplanet"
)

// TestBucketNotificationConfiguration checks bucket notifications through the S3 API, whose
// configuration each handler set parses and answers itself.
func TestBucketNotificationConfiguration(t *testing.T) {
	runIntegrationTest(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 0, UplinkCount: 1,
		Reconfigure: eventingReconfigure,
	}, func(ctx *testcontext.Context, t *testing.T, planet *testplanet.Planet, gw *testGateway) {
		client := gw.clientFor(t, eventingAccess(ctx, t, planet))
		bucket := testrand.BucketName()
		require.NoError(t, createBucket(ctx, client, bucket, false, false))

		get := func(t *testing.T) []types.TopicConfiguration {
			out, err := client.GetBucketNotificationConfiguration(ctx, &s3.GetBucketNotificationConfigurationInput{Bucket: new(bucket)})
			require.NoError(t, err)
			require.Empty(t, out.QueueConfigurations)
			require.Empty(t, out.LambdaFunctionConfigurations)
			return out.TopicConfigurations
		}
		put := func(config types.NotificationConfiguration) error {
			_, err := client.PutBucketNotificationConfiguration(ctx, &s3.PutBucketNotificationConfigurationInput{
				Bucket:                    new(bucket),
				NotificationConfiguration: &config,
			}, func(o *s3.Options) { o.RetryMaxAttempts = 1 })
			return err
		}

		require.Empty(t, get(t))

		config := topicNotification("uploads")
		require.NoError(t, put(config))
		require.Equal(t, config.TopicConfigurations, get(t))

		t.Run("refused", func(t *testing.T) {
			// topic returns the topic of topicNotification("uploads"), changed by change.
			topic := func(change func(*types.TopicConfiguration)) types.NotificationConfiguration {
				changed := topicNotification("uploads")
				change(&changed.TopicConfigurations[0])
				return changed
			}
			rules := func(rules ...types.FilterRule) func(*types.TopicConfiguration) {
				return func(c *types.TopicConfiguration) { c.Filter.Key.FilterRules = rules }
			}
			rule := func(name, value string) types.FilterRule {
				return types.FilterRule{Name: types.FilterRuleName(name), Value: new(value)}
			}

			invalid := []struct {
				name   string
				config types.NotificationConfiguration
			}{
				{name: "two topics", config: types.NotificationConfiguration{TopicConfigurations: append(
					topic(rules(rule("prefix", "a/"))).TopicConfigurations,
					topic(func(c *types.TopicConfiguration) {
						c.Id = new("second")
						c.Filter.Key.FilterRules = []types.FilterRule{rule("prefix", "b/")}
					}).TopicConfigurations...,
				)}},
				{name: "SNS topic", config: topic(func(c *types.TopicConfiguration) { c.TopicArn = new("arn:aws:sns:us-east-1:123456789012:topic") })},
				{name: "malformed ARN", config: topic(func(c *types.TopicConfiguration) { c.TopicArn = new("topic") })},
				{name: "ARN without a project", config: topic(func(c *types.TopicConfiguration) { c.TopicArn = new("arn:gcp:pubsub:::topic") })},
				{name: "unknown event", config: topic(func(c *types.TopicConfiguration) { c.Events = []types.Event{"s3:ObjectCreated:Unknown"} })},
				{name: "unknown filter rule", config: topic(rules(rule("other", "a/")))},
				{name: "capitalized filter rule", config: topic(rules(rule("Prefix", "a/")))},
				{name: "two prefix rules", config: topic(rules(rule("prefix", "a/"), rule("prefix", "b/")))},
				{name: "two suffix rules", config: topic(rules(rule("suffix", ".jpg"), rule("suffix", ".png")))},
			}
			for _, tc := range invalid {
				requireS3Error(t, put(tc.config), http.StatusBadRequest, "InvalidArgument")
			}

			// TODO: answer 400 InvalidArgument rather than InternalError when the satellite refuses
			// an event that it doesn't support.
			err := put(topic(func(c *types.TopicConfiguration) { c.Events = []types.Event{"s3:ObjectRestore:*"} }))
			requireS3Error(t, err, http.StatusInternalServerError, "InternalError")

			err = put(types.NotificationConfiguration{QueueConfigurations: []types.QueueConfiguration{{
				QueueArn: new("arn:gcp:pubsub::project:queue"),
				Events:   []types.Event{"s3:ObjectCreated:*"},
			}}})
			requireS3Error(t, err, http.StatusNotImplemented, "NotImplemented")

			err = put(types.NotificationConfiguration{LambdaFunctionConfigurations: []types.LambdaFunctionConfiguration{{
				LambdaFunctionArn: new("arn:aws:lambda:us-east-1:123456789012:function:name"),
				Events:            []types.Event{"s3:ObjectCreated:*"},
			}}})
			// minio's parser refuses Lambda functions.
			requireS3Error(t, err, http.StatusBadRequest, "UnsupportedNotification")

			// The refused configurations left the last one.
			require.Equal(t, config.TopicConfigurations, get(t))
		})

		// Bucket notifications need a project without path encryption.
		t.Run("path encryption", func(t *testing.T) {
			client := gw.client(t)
			bucket := testrand.BucketName()
			require.NoError(t, createBucket(ctx, client, bucket, false, false))

			config := topicNotification("uploads")
			_, err := client.PutBucketNotificationConfiguration(ctx, &s3.PutBucketNotificationConfigurationInput{
				Bucket:                    new(bucket),
				NotificationConfiguration: &config,
			}, func(o *s3.Options) { o.RetryMaxAttempts = 1 })
			// TODO: answer with a client error that says the project needs path encryption disabled,
			// rather than InternalError, which clients retry.
			requireS3Error(t, err, http.StatusInternalServerError, "InternalError")
		})

		// An empty configuration removes it.
		require.NoError(t, put(types.NotificationConfiguration{}))
		require.Empty(t, get(t))
	})
}

// topicNotification returns a configuration with id that publishes uploads of JPEGs under
// uploads/ to a Pub/Sub topic.
func topicNotification(id string) types.NotificationConfiguration {
	return types.NotificationConfiguration{TopicConfigurations: []types.TopicConfiguration{{
		Id:       new(id),
		TopicArn: new("arn:gcp:pubsub::project:topic"),
		Events:   []types.Event{"s3:ObjectCreated:*"},
		Filter: &types.NotificationConfigurationFilter{Key: &types.S3KeyFilter{FilterRules: []types.FilterRule{
			{Name: types.FilterRuleNamePrefix, Value: new("uploads/")},
			{Name: types.FilterRuleNameSuffix, Value: new(".jpg")},
		}}},
	}}}
}
