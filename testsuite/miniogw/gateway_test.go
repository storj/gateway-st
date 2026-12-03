// Copyright (C) 2019 Storj Labs, Inc.
// See LICENSE for copying information.

package miniogw_test

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"storj.io/common/macaroon"
	"storj.io/common/memory"
	"storj.io/common/pb"
	"storj.io/common/storj"
	"storj.io/common/sync2"
	"storj.io/common/testcontext"
	"storj.io/common/testrand"
	"storj.io/common/uuid"
	"storj.io/gateway/api/apierr"
	"storj.io/gateway/api/objectlayer"
	"storj.io/gateway/miniogw"
	"storj.io/gateway/miniogw/minioobjectlayer"
	minio "storj.io/minio/cmd"
	"storj.io/minio/cmd/config/storageclass"
	xhttp "storj.io/minio/cmd/http"
	"storj.io/minio/pkg/auth"
	"storj.io/minio/pkg/bucket/object/lock"
	"storj.io/minio/pkg/bucket/versioning"
	"storj.io/minio/pkg/hash"
	"storj.io/storj/private/testplanet"
	"storj.io/storj/satellite"
	"storj.io/storj/satellite/buckets"
	"storj.io/storj/satellite/console"
	"storj.io/storj/satellite/entitlements"
	"storj.io/storj/satellite/metabase"
	"storj.io/storj/satellite/metabase/metabasetest"
	"storj.io/storj/satellite/nodeselection"
	"storj.io/uplink"
	"storj.io/uplink/private/bucket"
	"storj.io/uplink/private/metaclient"
	versioned "storj.io/uplink/private/object"
)

const (
	testBucket      = "test-bucket"
	testBucketB     = "test-bucket-b"
	testBucketC     = "test-bucket-c"
	testFile        = "test-file"
	testFile2       = "test-file-2"
	testFile3       = "test-file-3"
	destBucket      = "dest-bucket"
	destFile        = "dest-file"
	segmentSize     = 640 * memory.KiB
	maxKeysLimit    = 1000
	maxUploadsLimit = 1000
)

var defaultS3CompatibilityConfig = miniogw.S3CompatibilityConfig{
	MaxKeysLimit:           maxKeysLimit,
	MaxKeysExhaustiveLimit: 100000,
	MaxUploadsLimit:        maxUploadsLimit,
	UploadPartCopy: miniogw.UploadPartCopyConfig{
		Enable:              true,
		EnabledCombinations: []string{"*:*"},
	},
	DeleteObjectsConcurrency: 100,
}

// minioErr returns err as minio's handlers get it from minioobjectlayer, which converts miniogw's
// errors to minio's.
func minioErr(err error) error { return minioobjectlayer.ToMinioError(err) }

func TestCreateBucketWithCustomPlacement(t *testing.T) {
	testplanet.Run(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 4, UplinkCount: 1,
		Reconfigure: testplanet.Reconfigure{
			Satellite: func(log *zap.Logger, index int, config *satellite.Config) {
				config.Placement = nodeselection.ConfigurablePlacementRule{
					PlacementRules: `40:annotation("location","Poland")`,
				}
				config.Console.Placement.SelfServeEnabled = true
				config.Console.Placement.SelfServeDetails.SetMap(map[storj.PlacementConstraint]console.PlacementDetail{
					40: {
						ID:     40,
						IdName: "Poland",
					},
				})

			},
		},
	}, func(t *testing.T, tCtx *testcontext.Context, planet *testplanet.Planet) {
		projectID := planet.Uplinks[0].Projects[0].ID
		project, err := planet.Uplinks[0].OpenProject(tCtx, planet.Satellites[0])
		require.NoError(t, err)
		defer tCtx.Check(project.Close)

		// Establish new context with *uplink.Project for the gateway to pick up.
		ctx := miniogw.WithCredentials(tCtx, project, miniogw.CredentialsInfo{})

		layer, err := miniogw.NewStorjGateway(defaultS3CompatibilityConfig).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)

		defer func() { require.NoError(t, layer.Shutdown(ctx)) }()

		bucketsDB := planet.Satellites[0].API.DB.Buckets()

		// change the default_placement of the project
		err = planet.Satellites[0].API.DB.Console().Projects().UpdateDefaultPlacement(ctx, projectID, storj.PlacementConstraint(1))
		require.NoError(t, err)

		err = layer.MakeBucketWithLocation(ctx, testBucket, minio.BucketOptions{
			Location: "Poland",
		})
		// cannot create bucket with custom placement if there is project default.
		require.ErrorIs(t, err, minioErr(miniogw.ErrBucketConflictingPlacement))

		err = layer.MakeBucketWithLocation(ctx, testBucket, minio.BucketOptions{})
		require.NoError(t, err)

		// check if placement is set to project default
		placement, err := bucketsDB.GetBucketPlacement(ctx, []byte(testBucket), projectID)
		require.NoError(t, err)
		require.Equal(t, storj.PlacementConstraint(1), placement)

		// delete the bucket
		err = layer.DeleteBucket(ctx, testBucket, true)
		require.NoError(t, err)

		// change the default_placement of the project
		err = planet.Satellites[0].API.DB.Console().Projects().UpdateDefaultPlacement(ctx, projectID, storj.DefaultPlacement)
		require.NoError(t, err)

		err = layer.MakeBucketWithLocation(ctx, testBucketB, minio.BucketOptions{
			Location: "Poland",
		})
		require.NoError(t, err)

		placement, err = bucketsDB.GetBucketPlacement(ctx, []byte(testBucketB), projectID)
		require.NoError(t, err)
		require.Equal(t, storj.PlacementConstraint(40), placement)

		err = layer.DeleteBucket(ctx, testBucketB, true)
		require.NoError(t, err)

		err = layer.MakeBucketWithLocation(ctx, testBucketB, minio.BucketOptions{
			Location: "EU",
		})
		require.ErrorIs(t, err, minioErr(miniogw.ErrBucketInvalidPlacement))

		// disable self-serve placement
		planet.Satellites[0].API.Metainfo.Endpoint.TestSelfServePlacementEnabled(false)

		// passing invalid placement should not fail if self-serve placement is disabled.
		// This is for backward compatibility with integration tests that'll pass placements
		// regardless of self-serve placement being enabled or not.
		err = layer.MakeBucketWithLocation(ctx, testBucketC, minio.BucketOptions{
			Location: "EU", // invalid placement
		})
		require.NoError(t, err)

		// placement should be set to default event though a placement was passed
		// because self-serve placement is disabled.
		placement, err = planet.Satellites[0].API.DB.Buckets().GetBucketPlacement(ctx, []byte(testBucketC), projectID)
		require.NoError(t, err)
		require.Equal(t, storj.DefaultPlacement, placement)
	})
}

func TestMakeBucketTooManyBuckets(t *testing.T) {
	testplanet.Run(t, testplanet.Config{
		SatelliteCount: 1, UplinkCount: 1,
		Reconfigure: testplanet.Reconfigure{
			Satellite: func(log *zap.Logger, index int, config *satellite.Config) {
				config.Metainfo.ProjectLimits.MaxBuckets = 1
			},
		},
	}, func(t *testing.T, tCtx *testcontext.Context, planet *testplanet.Planet) {
		project, err := planet.Uplinks[0].OpenProject(tCtx, planet.Satellites[0])
		require.NoError(t, err)
		defer tCtx.Check(project.Close)

		ctx := miniogw.WithCredentials(tCtx, project, miniogw.CredentialsInfo{})

		layer, err := miniogw.NewStorjGateway(defaultS3CompatibilityConfig).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)
		defer func() { require.NoError(t, layer.Shutdown(ctx)) }()

		require.NoError(t, layer.MakeBucketWithLocation(ctx, testBucket, minio.BucketOptions{}))
		err = layer.MakeBucketWithLocation(ctx, testBucketB, minio.BucketOptions{})
		require.ErrorIs(t, err, minioErr(miniogw.ErrTooManyBuckets))
	})
}

func TestMakeBucketWithLocation(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Check the error when creating bucket with empty name
		err := layer.MakeBucketWithLocation(ctx, "", minio.BucketOptions{})
		assert.Equal(t, minio.BucketNameInvalid{}, err)

		// Create a bucket with the Minio API
		err = layer.MakeBucketWithLocation(ctx, testBucket, minio.BucketOptions{})
		require.NoError(t, err)

		// Check that the bucket is created using the Uplink API
		bucket, err := project.StatBucket(ctx, testBucket)
		require.NoError(t, err)
		assert.Equal(t, testBucket, bucket.Name)
		assert.True(t, time.Since(bucket.Created) < 1*time.Minute)

		// Check the error when trying to create an existing bucket
		err = layer.MakeBucketWithLocation(ctx, testBucket, minio.BucketOptions{})
		assert.Equal(t, minio.BucketAlreadyExists{Bucket: testBucket}, err)
	})
}

func TestMakeBucketWithObjectLock(t *testing.T) {
	t.Parallel()

	runTestWithObjectLock(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		err := layer.MakeBucketWithLocation(ctx, testBucket, minio.BucketOptions{})
		require.NoError(t, err)

		_, err = layer.GetObjectLockConfig(ctx, testBucket)
		require.ErrorIs(t, err, minio.BucketObjectLockConfigNotFound{Bucket: testBucket})

		// Create a bucket with object lock enabled
		err = layer.MakeBucketWithLocation(ctx, testBucket+"2", minio.BucketOptions{
			LockEnabled: true,
		})
		require.NoError(t, err)

		lockConfig, err := layer.GetObjectLockConfig(ctx, testBucket+"2")
		require.NoError(t, err)
		require.Equal(t, "Enabled", lockConfig.ObjectLockEnabled)
		require.Nil(t, lockConfig.Rule)
	})
}

func TestGetBucketInfo(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Check the error when getting info about bucket with empty name
		_, err := layer.GetBucketInfo(ctx, "")
		assert.Equal(t, minio.BucketNameInvalid{}, err)

		// Check the error when getting info about non-existing bucket
		_, err = layer.GetBucketInfo(ctx, testBucket)
		assert.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)

		// Create the bucket using the Uplink API
		info, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		// Check the bucket info using the Minio API
		bucket, err := layer.GetBucketInfo(ctx, testBucket)
		require.NoError(t, err)
		assert.Equal(t, testBucket, bucket.Name)
		assert.Equal(t, info.Created, bucket.Created)
	})
}

func TestGetBucketLocation(t *testing.T) {
	testplanet.Run(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 4, UplinkCount: 1,
		Reconfigure: testplanet.Reconfigure{
			Satellite: func(log *zap.Logger, index int, config *satellite.Config) {
				config.Placement = nodeselection.ConfigurablePlacementRule{
					PlacementRules: `40:annotation("location","Poland")`,
				}
			},
		},
	}, func(t *testing.T, tCtx *testcontext.Context, planet *testplanet.Planet) {
		sat, upl := planet.Satellites[0], planet.Uplinks[0]

		project, err := upl.OpenProject(tCtx, sat)
		require.NoError(t, err)
		defer tCtx.Check(project.Close)

		ctx := miniogw.WithCredentials(tCtx, project, miniogw.CredentialsInfo{})

		locator, err := miniogw.NewStorjGateway(defaultS3CompatibilityConfig).NewObjectLayer()
		require.NoError(t, err)
		defer func() { require.NoError(t, locator.Shutdown(ctx)) }()

		_, err = locator.GetBucketLocation(ctx, "")
		assert.Equal(t, objectlayer.BucketNameInvalid{}, err)

		_, err = locator.GetBucketLocation(ctx, testBucket)
		assert.Equal(t, objectlayer.BucketNotFound{Bucket: testBucket}, err)

		_, err = project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		location, err := locator.GetBucketLocation(ctx, testBucket)
		require.NoError(t, err)
		assert.Empty(t, location)

		_, err = project.CreateBucket(ctx, testBucketB)
		require.NoError(t, err)
		_, err = sat.API.DB.Buckets().UpdateBucket(ctx, buckets.Bucket{
			ProjectID: upl.Projects[0].ID,
			Name:      testBucketB,
			Placement: storj.PlacementConstraint(40),
		})
		require.NoError(t, err)

		location, err = locator.GetBucketLocation(ctx, testBucketB)
		require.NoError(t, err)
		assert.Equal(t, "Poland", location)
	})
}

func TestListBucketsWithAttribution(t *testing.T) {
	testplanet.Run(t, testplanet.Config{
		SatelliteCount: 1, UplinkCount: 1,
	}, func(t *testing.T, tCtx *testcontext.Context, planet *testplanet.Planet) {
		sat, upl := planet.Satellites[0], planet.Uplinks[0]

		project, err := upl.OpenProject(tCtx, sat)
		require.NoError(t, err)
		defer tCtx.Check(project.Close)

		// The satellite attributes a bucket to the user agent of the project that creates it.
		attributedProject, err := uplink.Config{UserAgent: "app/1.0"}.OpenProject(tCtx, upl.Access[sat.ID()])
		require.NoError(t, err)
		defer tCtx.Check(attributedProject.Close)

		ctx := miniogw.WithCredentials(tCtx, project, miniogw.CredentialsInfo{})

		lister, err := miniogw.NewStorjGateway(defaultS3CompatibilityConfig).NewObjectLayer()
		require.NoError(t, err)
		defer func() { require.NoError(t, lister.Shutdown(ctx)) }()

		buckets, err := lister.ListBucketsWithAttribution(ctx)
		require.NoError(t, err)
		assert.Empty(t, buckets)

		_, err = attributedProject.CreateBucket(ctx, testBucket)
		require.NoError(t, err)
		_, err = project.CreateBucket(ctx, testBucketB)
		require.NoError(t, err)

		buckets, err = lister.ListBucketsWithAttribution(ctx)
		require.NoError(t, err)
		require.Len(t, buckets, 2)
		attributions := make(map[string]string)
		for _, b := range buckets {
			assert.False(t, b.Created.IsZero(), b.Name)
			attributions[b.Name] = b.Attribution
		}
		assert.Equal(t, map[string]string{testBucket: "app/1.0", testBucketB: ""}, attributions)
	})
}

func TestListLicenses(t *testing.T) {
	testplanet.Run(t, testplanet.Config{
		SatelliteCount: 1, UplinkCount: 1,
	}, func(t *testing.T, tCtx *testcontext.Context, planet *testplanet.Planet) {
		sat, upl := planet.Satellites[0], planet.Uplinks[0]

		project, err := upl.OpenProject(tCtx, sat)
		require.NoError(t, err)
		defer tCtx.Check(project.Close)

		ctx := miniogw.WithCredentials(tCtx, project, miniogw.CredentialsInfo{})

		lister, err := miniogw.NewStorjGateway(defaultS3CompatibilityConfig).NewObjectLayer()
		require.NoError(t, err)
		defer func() { require.NoError(t, lister.Shutdown(ctx)) }()

		_, err = lister.ListLicenses(ctx, "", "object-mount")
		assert.Equal(t, objectlayer.BucketNameInvalid{}, err)

		licenses, err := lister.ListLicenses(ctx, testBucket, "object-mount")
		require.NoError(t, err)
		assert.Empty(t, licenses)

		apiKeyInfo, err := sat.DB.Console().APIKeys().GetByHead(ctx, upl.APIKey[sat.ID()].Head())
		require.NoError(t, err)

		expiresAt := time.Now().Add(24 * time.Hour).UTC().Truncate(time.Second)
		require.NoError(t, sat.API.Entitlements.Service.Licenses().Set(ctx, apiKeyInfo.CreatedBy, entitlements.AccountLicenses{
			Licenses: []entitlements.AccountLicense{
				{
					Type:       "object-mount",
					PublicID:   apiKeyInfo.ProjectPublicID.String(),
					BucketName: testBucket,
					ExpiresAt:  expiresAt,
					Key:        []byte("some key"),
				},
				{
					Type:       "object-mount",
					PublicID:   apiKeyInfo.ProjectPublicID.String(),
					BucketName: testBucketB,
					ExpiresAt:  expiresAt,
				},
			},
		}))

		licenses, err = lister.ListLicenses(ctx, testBucket, "object-mount")
		require.NoError(t, err)
		require.Len(t, licenses, 1)
		assert.Equal(t, "object-mount", licenses[0].Type)
		assert.True(t, expiresAt.Equal(licenses[0].ExpiresAt), licenses[0].ExpiresAt)
		assert.Equal(t, []byte("some key"), licenses[0].Key)
	})
}

func maybeAbortPartUpload(t *testing.T, err error, part *uplink.PartUpload) {
	if err != nil {
		assert.NoError(t, part.Abort())
	}
}

func maybeAbortMultipartUpload(ctx context.Context, t *testing.T, err error, project *uplink.Project, bucket, key, uploadID string) {
	if err != nil {
		assert.NoError(t, err, project.AbortUpload(ctx, bucket, key, uploadID))
	}
}

func addPendingMultipartUpload(ctx context.Context, t *testing.T, project *uplink.Project, bucket *uplink.Bucket) {
	for i := range 2 {
		upload, err := project.BeginUpload(ctx, bucket.Name, testFile2, nil)
		require.NoError(t, err)

		t.Logf("%d: started upload of %s with ID=%s", i, upload.Key, upload.UploadID)

		for j := range uint32(3) {
			part, err := project.UploadPart(ctx, bucket.Name, testFile2, upload.UploadID, j)
			maybeAbortPartUpload(t, err, part)
			maybeAbortMultipartUpload(ctx, t, err, project, bucket.Name, testFile2, upload.UploadID)
			require.NoError(t, err)

			t.Logf("%d/%d: started part upload", i, part.Info().PartNumber)

			_, err = part.Write(make([]byte, 4*memory.KiB))
			maybeAbortPartUpload(t, err, part)
			maybeAbortMultipartUpload(ctx, t, err, project, bucket.Name, testFile2, upload.UploadID)
			require.NoError(t, err)

			err = part.Commit()
			maybeAbortPartUpload(t, err, part)
			maybeAbortMultipartUpload(ctx, t, err, project, bucket.Name, testFile2, upload.UploadID)
			require.NoError(t, err)

			t.Logf("%d/%d: finished part upload (uploaded %d bytes)", i, part.Info().PartNumber, part.Info().Size)
		}

		t.Logf("%d: finished uploading parts of %s (ID=%s)", i, upload.Key, upload.UploadID)
	}
}

func TestDeleteBucket(t *testing.T) {
	t.Parallel()

	runTestWithObjectLock(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		{
			// Check the error when deleting bucket with empty name
			err := layer.DeleteBucket(ctx, "", false)
			assert.Equal(t, minio.BucketNameInvalid{}, err)

			// Check the error when deleting non-existing bucket
			err = layer.DeleteBucket(ctx, testBucket, false)
			assert.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)

			// Create a bucket with a file using the Uplink API
			bucket, err := project.CreateBucket(ctx, testBucket)
			require.NoError(t, err)

			_, err = createFile(ctx, project, bucket.Name, testFile, nil, nil)
			require.NoError(t, err)

			// Check the error when deleting non-empty bucket
			err = layer.DeleteBucket(ctx, testBucket, false)
			assert.Equal(t, minio.BucketNotEmpty{Bucket: testBucket}, err)

			// Delete the file using the Uplink API, so the bucket becomes empty
			_, err = project.DeleteObject(ctx, bucket.Name, testFile)
			require.NoError(t, err)

			// Delete the bucket info using the Minio API
			err = layer.DeleteBucket(ctx, testBucket, false)
			require.NoError(t, err)

			// Check that the bucket is deleted using the Uplink API
			_, err = project.StatBucket(ctx, testBucket)
			assert.True(t, errors.Is(err, uplink.ErrBucketNotFound))
		}
		{
			// Create a bucket with a file using the Uplink API
			bucket, err := project.CreateBucket(ctx, testBucket)
			require.NoError(t, err)

			_, err = createFile(ctx, project, bucket.Name, testFile, nil, nil)
			require.NoError(t, err)

			// Check deleting bucket with force flag
			err = layer.DeleteBucket(ctx, testBucket, true)
			require.NoError(t, err)

			// Check that the bucket is deleted using the Uplink API
			_, err = project.StatBucket(ctx, testBucket)
			assert.True(t, errors.Is(err, uplink.ErrBucketNotFound))

			// Check the error when deleting non-existing bucket
			err = layer.DeleteBucket(ctx, testBucket, true)
			assert.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)
		}
		{
			// Test deletion of the empty bucket with pending multipart uploads.
			bucket, err := project.CreateBucket(ctx, testBucket)
			require.NoError(t, err)

			addPendingMultipartUpload(ctx, t, project, bucket)

			// Initiate bucket deletion with forceDelete=false because this flag
			// isn't passed from non-minio clients to the bucket deletion
			// handler anyway.
			require.NoError(t, layer.DeleteBucket(ctx, bucket.Name, false))
		}
		{
			// Test deletion of the empty bucket with pending multipart uploads,
			// but there's an additional non-pending object.
			bucket, err := project.CreateBucket(ctx, testBucket)
			require.NoError(t, err)

			_, err = createFile(ctx, project, bucket.Name, testFile, nil, nil)
			require.NoError(t, err)

			addPendingMultipartUpload(ctx, t, project, bucket)

			assert.ErrorIs(t, layer.DeleteBucket(ctx, bucket.Name, false), minio.BucketNotEmpty{Bucket: bucket.Name})
		}
		{
			// Delete previously created bucket with same name
			require.NoError(t, layer.DeleteBucket(ctx, testBucket, true))

			// Create a bucket with object lock enabled
			err := layer.MakeBucketWithLocation(ctx, testBucket, minio.BucketOptions{
				LockEnabled: true,
			})
			require.NoError(t, err)

			// Check the error when force deleting bucket with object lock enabled
			err = layer.DeleteBucket(ctx, testBucket, true)
			assert.Equal(t, minio.PrefixAccessDenied{Bucket: testBucket}, err)
		}
	})
}

func TestListBuckets(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Check that empty list is return if no buckets exist yet
		bucketInfos, err := layer.ListBuckets(ctx)
		require.NoError(t, err)
		assert.Empty(t, bucketInfos)

		// Create all expected buckets using the Uplink API
		bucketNames := []string{"bucket-1", "bucket-2", "bucket-3"}
		buckets := make([]*uplink.Bucket, len(bucketNames))
		for i, bucketName := range bucketNames {
			bucket, err := project.CreateBucket(ctx, bucketName)
			buckets[i] = bucket
			require.NoError(t, err)
		}

		// Check that the expected buckets can be listed using the Minio API
		bucketInfos, err = layer.ListBuckets(ctx)
		require.NoError(t, err)
		assert.Equal(t, len(bucketNames), len(bucketInfos))
		for i, bucketInfo := range bucketInfos {
			assert.Equal(t, bucketNames[i], bucketInfo.Name)
			assert.Equal(t, buckets[i].Created, bucketInfo.Created)
		}
	})
}

func TestSetObjectLockConfig(t *testing.T) {
	t.Parallel()

	runTestWithObjectLock(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		type Rule = struct {
			DefaultRetention lock.DefaultRetention `xml:"DefaultRetention"`
		}

		t.Run("Success", func(t *testing.T) {
			bucketName := testrand.BucketName()
			require.NoError(t, layer.MakeBucketWithLocation(ctx, bucketName, minio.BucketOptions{}))
			require.NoError(t, bucket.SetBucketVersioning(ctx, project, bucketName, true))

			// Ensure that Object Lock can be enabled.
			config := lock.NewObjectLockConfig()
			require.NoError(t, layer.SetObjectLockConfig(ctx, bucketName, config))

			getConfig, err := layer.GetObjectLockConfig(ctx, bucketName)
			require.NoError(t, err)
			require.Equal(t, config, getConfig)

			// Ensure that there are no issues expressing the default retention duration in days
			// or specifying the default retention mode as Compliance.
			days := int32(5)
			config.Rule = &Rule{
				DefaultRetention: lock.DefaultRetention{
					Mode: lock.RetCompliance,
					Days: &days,
				},
			}
			require.NoError(t, layer.SetObjectLockConfig(ctx, bucketName, config))

			getConfig, err = layer.GetObjectLockConfig(ctx, bucketName)
			require.NoError(t, err)
			require.Equal(t, config, getConfig)

			// Ensure that there are no issues expressing the default retention duration in years
			// or specifying the default retention mode as Governance.
			years := int32(3)
			config.Rule.DefaultRetention = lock.DefaultRetention{
				Mode:  lock.RetGovernance,
				Years: &years,
			}
			require.NoError(t, layer.SetObjectLockConfig(ctx, bucketName, config))

			getConfig, err = layer.GetObjectLockConfig(ctx, bucketName)
			require.NoError(t, err)
			require.Equal(t, config, getConfig)

			// Ensure that the default retention rule can be removed.
			config.Rule = nil
			require.NoError(t, layer.SetObjectLockConfig(ctx, bucketName, config))

			getConfig, err = layer.GetObjectLockConfig(ctx, bucketName)
			require.NoError(t, err)
			require.Equal(t, config, getConfig)
		})

		t.Run("Invalid configuration", func(t *testing.T) {
			bucketName := testrand.BucketName()
			require.NoError(t, layer.MakeBucketWithLocation(ctx, bucketName, minio.BucketOptions{}))
			require.NoError(t, bucket.SetBucketVersioning(ctx, project, bucketName, true))

			i32Ptr := func(n int32) *int32 { return &n }

			t.Run("Object Lock not enabled", func(t *testing.T) {
				err := layer.SetObjectLockConfig(ctx, bucketName, &lock.Config{})
				require.ErrorAs(t, err, new(minio.InvalidArgument))
			})

			t.Run("Invalid mode", func(t *testing.T) {
				err := layer.SetObjectLockConfig(ctx, bucketName, &lock.Config{
					ObjectLockEnabled: "Enabled",
					Rule: &Rule{
						DefaultRetention: lock.DefaultRetention{
							Mode: "INVALID",
						},
					},
				})
				require.ErrorAs(t, err, new(minio.InvalidArgument))
			})

			var zero int32
			for _, tt := range []struct {
				name  string
				days  *int32
				years *int32
			}{
				{
					name:  "Days and years specified",
					days:  i32Ptr(3),
					years: i32Ptr(5),
				}, {
					name: "Days below minimum",
					days: &zero,
				}, {
					name: "Days above maximum",
					days: i32Ptr(36501),
				}, {
					name:  "Years below minimum",
					years: &zero,
				}, {
					name:  "Years above maximum",
					years: i32Ptr(11),
				},
			} {
				t.Run(tt.name, func(t *testing.T) {
					err := layer.SetObjectLockConfig(ctx, bucketName, &lock.Config{
						ObjectLockEnabled: "Enabled",
						Rule: &Rule{
							DefaultRetention: lock.DefaultRetention{
								Mode:  lock.RetCompliance,
								Days:  tt.days,
								Years: tt.years,
							},
						},
					})
					require.ErrorIs(t, err, minioErr(miniogw.ErrBucketInvalidObjectLockConfig))
				})
			}
		})

		t.Run("Versioning not enabled", func(t *testing.T) {
			bucketName := testrand.BucketName()
			require.NoError(t, layer.MakeBucketWithLocation(ctx, bucketName, minio.BucketOptions{}))

			err := layer.SetObjectLockConfig(ctx, bucketName, lock.NewObjectLockConfig())
			require.ErrorIs(t, err, minioErr(miniogw.ErrBucketInvalidStateObjectLock))

			// Suspend versioning
			require.NoError(t, bucket.SetBucketVersioning(ctx, project, bucketName, true))
			require.NoError(t, bucket.SetBucketVersioning(ctx, project, bucketName, false))

			err = layer.SetObjectLockConfig(ctx, bucketName, lock.NewObjectLockConfig())
			require.ErrorIs(t, err, minioErr(miniogw.ErrBucketInvalidStateObjectLock))
		})
	})
}

func TestPutObject(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		hashReader, err := hash.NewDefaultReader(bytes.NewReader([]byte("test")),
			int64(len("test")),
			"098f6bcd4621d373cade4e832627b4f6",
			"9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
			int64(len("test")),
		)
		require.NoError(t, err)
		data := minio.NewPutObjReader(hashReader)

		metadata := map[string]string{
			"content-type":         "media/foo",
			"key1":                 "value1",
			"key2":                 "value2",
			xhttp.AmzObjectTagging: "key3=value3&key4=value4",
		}

		expectedMetaInfo := pb.SerializableMeta{
			ContentType: metadata["content-type"],
			UserDefined: map[string]string{
				"key1":    metadata["key1"],
				"key2":    metadata["key2"],
				"s3:tags": "key3=value3&key4=value4",
			},
		}

		// Check the error when putting an object to a bucket with empty name
		_, err = layer.PutObject(ctx, "", "", nil, minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNameInvalid{}, err)

		// Check the error when putting an object to a non-existing bucket
		_, err = layer.PutObject(ctx, testBucket, testFile, nil, minio.ObjectOptions{UserDefined: metadata})
		assert.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)

		// Create the bucket using the Uplink API
		testBucketInfo, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		// Check the error when putting an object with empty name
		_, err = layer.PutObject(ctx, testBucket, "", nil, minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNameInvalid{Bucket: testBucket}, err)

		// Put the object using the Minio API
		info, err := layer.PutObject(ctx, testBucket, testFile, data, minio.ObjectOptions{UserDefined: metadata})
		require.NoError(t, err)
		assert.Equal(t, testFile, info.Name)
		assert.Equal(t, testBucket, info.Bucket)
		assert.False(t, info.IsDir)
		assert.True(t, time.Since(info.ModTime) < 1*time.Minute)
		assert.Equal(t, data.Size(), info.Size)
		assert.NotEmpty(t, info.ETag)
		assert.Equal(t, expectedMetaInfo.ContentType, info.ContentType)

		expectedMetaInfo.UserDefined["content-type"] = info.ContentType
		assert.Equal(t, expectedMetaInfo.UserDefined, info.UserDefined)

		// Check that the object is uploaded using the Uplink API
		obj, err := versioned.StatObject(ctx, project, testBucketInfo.Name, testFile, nil)
		require.NoError(t, err)
		assert.Equal(t, testFile, obj.Key)
		assert.False(t, obj.IsPrefix)

		// TODO upload.Info() is using StreamID creation time but this value is different
		// than last segment creation time, CommitObject request should return latest info
		// about object and those values should be used with upload.Info()
		// This should be working after final fix
		// assert.Equal(t, info.ModTime, obj.Info.Created)
		assert.WithinDuration(t, info.ModTime, obj.System.Created, 1*time.Second)

		assert.Equal(t, info.Size, obj.System.ContentLength)
		assert.Equal(t, info.ETag, string(obj.ETag))
		assert.Equal(t, info.ContentType, obj.Custom["content-type"])
		assert.EqualValues(t, info.UserDefined, obj.Custom)
	})
}

func TestPutObjectMetadataTooLarge(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		_, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		hashReader, err := hash.NewDefaultReader(bytes.NewReader(nil), 0, "", "", 0)
		require.NoError(t, err)

		// Encryption makes the metadata larger than the satellite's limit.
		_, err = layer.PutObject(ctx, testBucket, testFile, minio.NewPutObjReader(hashReader), minio.ObjectOptions{
			UserDefined: map[string]string{"key": strings.Repeat("x", 2048)},
		})
		assert.Equal(t, minioErr(apierr.CodeMetadataTooLarge), err)
	})
}

func TestPutObjectWithObjectLock(t *testing.T) {
	t.Parallel()

	runTestWithObjectLock(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		hashReader, err := hash.NewDefaultReader(bytes.NewReader([]byte("test")),
			int64(len("test")),
			"098f6bcd4621d373cade4e832627b4f6",
			"9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
			int64(len("test")),
		)
		require.NoError(t, err)
		data := minio.NewPutObjReader(hashReader)

		metadata := map[string]string{
			"content-type":         "media/foo",
			"key1":                 "value1",
			"key2":                 "value2",
			xhttp.AmzObjectTagging: "key3=value3&key4=value4",
		}

		expectedMetaInfo := pb.SerializableMeta{
			ContentType: metadata["content-type"],
			UserDefined: map[string]string{
				"key1":    metadata["key1"],
				"key2":    metadata["key2"],
				"s3:tags": "key3=value3&key4=value4",
			},
		}

		// Check the error when putting an object to a bucket with empty name
		_, err = layer.PutObject(ctx, "", "", nil, minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNameInvalid{}, err)

		// Check the error when putting an object to a non-existing bucket
		_, err = layer.PutObject(ctx, testBucket, testFile, nil, minio.ObjectOptions{UserDefined: metadata})
		assert.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)

		// Create the bucket using the Uplink API
		err = layer.MakeBucketWithLocation(ctx, testBucket, minio.BucketOptions{
			LockEnabled: true,
		})
		require.NoError(t, err)

		// Check the error when putting an object with empty name
		_, err = layer.PutObject(ctx, testBucket, "", nil, minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNameInvalid{Bucket: testBucket}, err)

		retention := metaclient.Retention{
			Mode:        storj.ComplianceMode,
			RetainUntil: time.Now().Add(time.Hour).Truncate(time.Hour).UTC(),
		}
		govRetention := metaclient.Retention{
			Mode:        storj.GovernanceMode,
			RetainUntil: time.Now().Add(time.Hour).Truncate(time.Hour).UTC(),
		}

		expectedErr := minioErr(miniogw.ErrObjectProtected)

		for _, testCase := range []struct {
			name                    string
			expectedRetention       *metaclient.Retention
			legalHold               bool
			expectedDeleteObjectErr error
		}{
			{
				name: "no retention, no legal hold",
			},
			{
				name:                    "retention - compliance, no legal hold",
				expectedRetention:       &retention,
				expectedDeleteObjectErr: expectedErr,
			},
			{
				name:                    "retention - governance, no legal hold",
				expectedRetention:       &govRetention,
				expectedDeleteObjectErr: expectedErr,
			},
			{
				name:                    "no retention, legal hold",
				legalHold:               true,
				expectedDeleteObjectErr: expectedErr,
			},
			{
				name:                    "retention - compliance, legal hold",
				expectedRetention:       &retention,
				legalHold:               true,
				expectedDeleteObjectErr: expectedErr,
			},
			{
				name:                    "retention - governance, legal hold",
				expectedRetention:       &govRetention,
				legalHold:               true,
				expectedDeleteObjectErr: expectedErr,
			},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				legalHold := lock.LegalHoldOff
				if testCase.legalHold {
					legalHold = lock.LegalHoldOn
				}
				var ret *lock.ObjectRetention
				if testCase.expectedRetention != nil {
					retMode := lock.RetCompliance
					if testCase.expectedRetention.Mode == storj.GovernanceMode {
						retMode = lock.RetGovernance
					}
					ret = &lock.ObjectRetention{
						Mode: retMode,
						RetainUntilDate: lock.RetentionDate{
							Time: testCase.expectedRetention.RetainUntil,
						},
					}
				}
				// Put the object using the Minio API
				info, err := layer.PutObject(ctx, testBucket, testFile, data, minio.ObjectOptions{
					Retention:   ret,
					LegalHold:   &legalHold,
					UserDefined: metadata,
				})
				require.NoError(t, err)
				assert.Equal(t, expectedMetaInfo.ContentType, info.ContentType)

				expectedMetaInfo.UserDefined["content-type"] = info.ContentType
				assert.Equal(t, expectedMetaInfo.UserDefined, info.UserDefined)

				version, err := hex.DecodeString(info.VersionID)
				require.NoError(t, err)

				// Check that the object is uploaded using the Uplink API
				obj, err := versioned.StatObject(ctx, project, testBucket, testFile, version)
				require.NoError(t, err)
				assert.Equal(t, info.ETag, string(obj.ETag))
				assert.Equal(t, testCase.expectedRetention, obj.Retention)
				assert.Equal(t, &testCase.legalHold, obj.LegalHold)

				_, err = layer.DeleteObject(ctx, testBucket, testFile, minio.ObjectOptions{
					VersionID: info.VersionID,
				})
				require.ErrorIs(t, err, testCase.expectedDeleteObjectErr)
			})
		}
	})
}

func TestPutObjectZeroBytes(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		bucket, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		h, err := hash.NewDefaultReader(
			bytes.NewReader(make([]byte, 0)),
			0,
			"d41d8cd98f00b204e9800998ecf8427e",
			"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
			0)
		require.NoError(t, err)

		r := minio.NewPutObjReader(h)

		opts := minio.ObjectOptions{
			UserDefined: make(map[string]string),
		}

		obj, err := layer.PutObject(ctx, bucket.Name, testFile, r, opts)
		require.NoError(t, err)

		assert.Zero(t, obj.Size)

		downloaded, err := project.DownloadObject(ctx, obj.Bucket, obj.Name, nil)
		require.NoError(t, err)

		_, err = downloaded.Read(make([]byte, 1))
		assert.ErrorIs(t, err, io.EOF)

		assert.Zero(t, downloaded.Info().System.ContentLength)

		require.NoError(t, downloaded.Close())
	})
}

func TestGetAndSetObjectLegalHold(t *testing.T) {
	t.Parallel()

	runTestWithObjectLock(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		invalidBucket := testBucket + "-invalid"
		err := layer.MakeBucketWithLocation(ctx, invalidBucket, minio.BucketOptions{
			LockEnabled: false,
		})
		require.NoError(t, err)

		_, err = createFile(ctx, project, invalidBucket, testFile, []byte("test"), nil)
		require.NoError(t, err)

		lh, err := layer.GetObjectLegalHold(ctx, invalidBucket, testFile, "")
		require.ErrorIs(t, err, minioErr(miniogw.ErrBucketObjectLockNotEnabled))
		require.Nil(t, lh)

		lhRequest := &lock.ObjectLegalHold{
			Status: lock.LegalHoldOn,
		}
		err = layer.SetObjectLegalHold(ctx, invalidBucket, testFile, "", lhRequest)
		require.ErrorIs(t, minioErr(miniogw.ErrBucketObjectLockNotEnabled), err)

		err = layer.MakeBucketWithLocation(ctx, testBucket, minio.BucketOptions{
			LockEnabled: true,
		})
		require.NoError(t, err)

		_, err = createFile(ctx, project, testBucket, testFile, []byte("test"), nil)
		require.NoError(t, err)

		err = layer.SetObjectLegalHold(ctx, testBucket, testFile, "", lhRequest)
		require.NoError(t, err)

		lh, err = layer.GetObjectLegalHold(ctx, testBucket, testFile, "")
		require.NoError(t, err)
		require.NotNil(t, lh)
		require.Equal(t, lock.LegalHoldOn, lh.Status)

		lhRequest.Status = lock.LegalHoldOff
		err = layer.SetObjectLegalHold(ctx, testBucket, testFile, "", lhRequest)
		require.NoError(t, err)

		lh, err = layer.GetObjectLegalHold(ctx, testBucket, testFile, "")
		require.NoError(t, err)
		require.NotNil(t, lh)
		require.Equal(t, lock.LegalHoldOff, lh.Status)
	})
}

func runRetentionModeTests(t *testing.T, name string, fn func(*testing.T, storj.RetentionMode)) {
	for _, tt := range []struct {
		name string
		mode storj.RetentionMode
	}{
		{name: "Compliance", mode: storj.ComplianceMode},
		{name: "Governance", mode: storj.GovernanceMode},
	} {
		t.Run(fmt.Sprintf("%s (%s)", name, tt.name), func(t *testing.T) {
			fn(t, tt.mode)
		})
	}
}

func uplinkToMinioRetention(t *testing.T, retention metaclient.Retention) *lock.ObjectRetention {
	minioRetention := lock.ObjectRetention{
		RetainUntilDate: lock.RetentionDate{
			Time: retention.RetainUntil,
		},
	}
	switch retention.Mode {
	case storj.ComplianceMode:
		minioRetention.Mode = lock.RetCompliance
	case storj.GovernanceMode:
		minioRetention.Mode = lock.RetGovernance
	default:
		require.Fail(t, "invalid retention mode %d", retention.Mode)
	}
	return &minioRetention
}

func TestSetObjectRetention(t *testing.T) {
	t.Parallel()

	testplanet.Run(t, testplanet.Config{
		SatelliteCount:   1,
		StorageNodeCount: 1,
		UplinkCount:      1,
		NonParallel:      true, // we control parallelism ourselves in this test
		Reconfigure: testplanet.Reconfigure{
			Satellite: func(log *zap.Logger, index int, config *satellite.Config) {
				config.Metainfo.MaxSegmentSize = segmentSize
			},
			Uplink: func(log *zap.Logger, index int, config *testplanet.UplinkConfig) {
				config.DefaultPathCipher = storj.EncNull
				config.APIKeyVersion = macaroon.APIKeyVersionObjectLock
			},
		},
	}, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		project, err := planet.Uplinks[0].OpenProject(ctx, planet.Satellites[0])
		require.NoError(t, err)
		defer ctx.Check(project.Close)

		// Establish new context with *uplink.Project for the gateway to pick up.
		ctxWithProject := miniogw.WithCredentials(ctx, project, miniogw.CredentialsInfo{})

		layer, err := miniogw.NewStorjGateway(defaultS3CompatibilityConfig).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)

		defer func() { require.NoError(t, layer.Shutdown(ctxWithProject)) }()

		bucketName := testrand.BucketName()
		require.NoError(t, layer.MakeBucketWithLocation(ctxWithProject, bucketName, minio.BucketOptions{
			LockEnabled: true,
		}))

		future := time.Now().Add(time.Hour)

		runRetentionModeTests(t, "Set", func(t *testing.T, mode storj.RetentionMode) {
			objectKey := testrand.Path()
			_, err := createFile(ctxWithProject, project, bucketName, objectKey, []byte("test"), nil)
			require.NoError(t, err)

			newRetention := uplinkToMinioRetention(t, metaclient.Retention{
				Mode:        mode,
				RetainUntil: future,
			})

			require.NoError(t, layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", minio.ObjectOptions{
				Retention: newRetention,
			}))
		})

		runRetentionModeTests(t, "Shorten", func(t *testing.T, mode storj.RetentionMode) {
			objectKey := testrand.Path()
			retention := metaclient.Retention{
				Mode:        mode,
				RetainUntil: future,
			}

			_, err := createVersionedFile(ctxWithProject, project, bucketName, objectKey, []byte("test"), retention)
			require.NoError(t, err)

			newRetention := uplinkToMinioRetention(t, retention)
			newRetention.RetainUntilDate.Time = newRetention.RetainUntilDate.Time.Add(-time.Minute)

			opts := minio.ObjectOptions{Retention: newRetention}
			err = layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", opts)
			require.ErrorIs(t, err, minioErr(miniogw.ErrObjectProtected))

			opts.BypassGovernanceRetention = true
			if mode == storj.GovernanceMode {
				require.NoError(t, layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", opts))
			} else {
				err = layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", opts)
				require.ErrorIs(t, err, minioErr(miniogw.ErrObjectProtected))
			}
		})

		runRetentionModeTests(t, "Extend", func(t *testing.T, mode storj.RetentionMode) {
			objectKey := testrand.Path()
			retention := metaclient.Retention{
				Mode:        mode,
				RetainUntil: future,
			}

			_, err := createVersionedFile(ctxWithProject, project, bucketName, objectKey, []byte("test"), retention)
			require.NoError(t, err)

			newRetention := uplinkToMinioRetention(t, retention)
			newRetention.RetainUntilDate.Time = newRetention.RetainUntilDate.Time.Add(time.Minute)

			opts := minio.ObjectOptions{Retention: newRetention}
			require.NoError(t, layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", opts))
		})

		t.Run("Change mode", func(t *testing.T) {
			objectKey := testrand.Path()
			retention := metaclient.Retention{
				Mode:        storj.GovernanceMode,
				RetainUntil: future,
			}

			_, err := createVersionedFile(ctxWithProject, project, bucketName, objectKey, []byte("test"), retention)
			require.NoError(t, err)

			opts := minio.ObjectOptions{Retention: &lock.ObjectRetention{
				Mode: lock.RetCompliance,
				RetainUntilDate: lock.RetentionDate{
					Time: retention.RetainUntil,
				},
			}}

			err = layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", opts)
			require.ErrorIs(t, err, minioErr(miniogw.ErrObjectProtected))

			opts.BypassGovernanceRetention = true
			require.NoError(t, layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", opts))

			opts.BypassGovernanceRetention = false
			opts.Retention.Mode = lock.RetGovernance
			err = layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", opts)
			require.ErrorIs(t, err, minioErr(miniogw.ErrObjectProtected))

			opts.BypassGovernanceRetention = true
			err = layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", opts)
			require.ErrorIs(t, err, minioErr(miniogw.ErrObjectProtected))
		})

		runRetentionModeTests(t, "Remove active", func(t *testing.T, mode storj.RetentionMode) {
			objectKey := testrand.Path()
			retention := metaclient.Retention{
				Mode:        mode,
				RetainUntil: time.Now().Add(time.Hour),
			}

			_, err := createVersionedFile(ctxWithProject, project, bucketName, objectKey, []byte("test"), retention)
			require.NoError(t, err)

			opts := minio.ObjectOptions{}
			err = layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", opts)
			require.ErrorIs(t, err, minioErr(miniogw.ErrObjectProtected))

			opts.BypassGovernanceRetention = true
			if mode == storj.GovernanceMode {
				require.NoError(t, layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", opts))
			} else {
				err = layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", opts)
				require.ErrorIs(t, err, minioErr(miniogw.ErrObjectProtected))
			}
		})

		runRetentionModeTests(t, "Remove expired", func(t *testing.T, mode storj.RetentionMode) {
			objectKey := testrand.Path()
			objStream := metabase.ObjectStream{
				ProjectID:  planet.Uplinks[0].Projects[0].ID,
				BucketName: metabase.BucketName(bucketName),
				ObjectKey:  metabase.ObjectKey(objectKey),
				Version:    1,
				StreamID:   testrand.UUID(),
			}

			metabasetest.CreateTestObject{
				BeginObjectExactVersion: &metabase.BeginObjectExactVersion{
					ObjectStream: objStream,
					Encryption:   metabasetest.DefaultEncryption,
					Retention: metabase.Retention{
						Mode:        mode,
						RetainUntil: time.Now().Add(-time.Hour),
					},
				},
			}.Run(ctx, t, planet.Satellites[0].Metabase.DB, objStream, 0)

			require.NoError(t, layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", minio.ObjectOptions{}))
		})

		t.Run("Invalid mode", func(t *testing.T) {
			objectKey := testrand.Path()
			_, err := createFile(ctxWithProject, project, bucketName, objectKey, []byte("test"), nil)
			require.NoError(t, err)

			err = layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", minio.ObjectOptions{
				Retention: &lock.ObjectRetention{
					Mode: lock.RetMode("INVALID"),
					RetainUntilDate: lock.RetentionDate{
						Time: future,
					},
				},
			})
			require.ErrorAs(t, err, new(minio.InvalidArgument))
		})

		objectOpts := minio.ObjectOptions{
			Retention: &lock.ObjectRetention{
				Mode: lock.RetCompliance,
				RetainUntilDate: lock.RetentionDate{
					Time: future,
				},
			},
		}

		t.Run("Missing object", func(t *testing.T) {
			objectKey := testrand.Path()
			err = layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", objectOpts)
			require.Error(t, err)
			require.Equal(t, minio.ObjectNotFound{Bucket: bucketName, Object: objectKey}, err)
		})

		t.Run("Object Lock disabled for bucket", func(t *testing.T) {
			bucketName := testrand.BucketName()
			require.NoError(t, layer.MakeBucketWithLocation(ctxWithProject, bucketName, minio.BucketOptions{
				LockEnabled: false,
			}))

			objectKey := testrand.Path()
			_, err := createFile(ctxWithProject, project, bucketName, objectKey, []byte("test"), nil)
			require.NoError(t, err)

			err = layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", objectOpts)
			require.ErrorIs(t, err, minioErr(miniogw.ErrBucketObjectLockNotEnabled))
		})

		t.Run("Invalid object state with delete marker", func(t *testing.T) {
			objectKey := testrand.Path()
			_, err := createFile(ctxWithProject, project, bucketName, objectKey, []byte("test"), nil)
			require.NoError(t, err)

			_, err = project.DeleteObject(ctxWithProject, bucketName, objectKey)
			require.NoError(t, err)

			err = layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", minio.ObjectOptions{
				Retention: &lock.ObjectRetention{
					Mode: lock.RetCompliance,
					RetainUntilDate: lock.RetentionDate{
						Time: future,
					},
				},
			})
			require.ErrorIs(t, err, minio.MethodNotAllowed{Bucket: bucketName, Object: objectKey})
		})

		t.Run("Invalid object state with expiring object", func(t *testing.T) {
			objectKey := testrand.Path()

			upload, err := project.UploadObject(ctx, bucketName, objectKey, &uplink.UploadOptions{
				Expires: time.Now().Add(time.Hour),
			})
			require.NoError(t, err)

			_, err = sync2.Copy(ctx, upload, bytes.NewBufferString("test"))
			require.NoError(t, err)
			require.NoError(t, upload.Commit())

			err = layer.SetObjectRetention(ctxWithProject, bucketName, objectKey, "", minio.ObjectOptions{
				Retention: &lock.ObjectRetention{
					Mode: lock.RetCompliance,
					RetainUntilDate: lock.RetentionDate{
						Time: future,
					},
				},
			})
			require.ErrorIs(t, err, minio.MethodNotAllowed{Bucket: bucketName, Object: objectKey})
		})
	})
}

func TestGetObjectRetention(t *testing.T) {
	t.Parallel()

	runTestWithObjectLock(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		bucketName := testrand.BucketName()
		require.NoError(t, layer.MakeBucketWithLocation(ctx, bucketName, minio.BucketOptions{
			LockEnabled: true,
		}))

		future := time.Now().Add(time.Hour).Truncate(time.Microsecond).UTC()

		runRetentionModeTests(t, "Success", func(t *testing.T, mode storj.RetentionMode) {
			objectKey := testrand.Path()
			expectedRetention := metaclient.Retention{
				Mode:        mode,
				RetainUntil: future,
			}

			_, err := createVersionedFile(ctx, project, bucketName, objectKey, []byte("test"), expectedRetention)
			require.NoError(t, err)

			retention, err := layer.GetObjectRetention(ctx, bucketName, objectKey, "")
			require.NoError(t, err)
			require.NotNil(t, retention)
			require.Equal(t, uplinkToMinioRetention(t, expectedRetention), retention)
		})

		t.Run("No retention", func(t *testing.T) {
			objectKey := testrand.Path()
			_, err := createFile(ctx, project, bucketName, objectKey, []byte("test"), nil)
			require.NoError(t, err)

			retention, err := layer.GetObjectRetention(ctx, bucketName, objectKey, "")
			require.ErrorIs(t, err, minioErr(miniogw.ErrRetentionNotFound))
			require.Nil(t, retention)
		})

		t.Run("Missing object", func(t *testing.T) {
			objectKey := testrand.Path()
			retention, err := layer.GetObjectRetention(ctx, bucketName, objectKey, "")
			require.Error(t, err)
			require.Equal(t, minio.ObjectNotFound{Bucket: bucketName, Object: objectKey}, err)
			require.Nil(t, retention)
		})

		t.Run("Object Lock disabled for bucket", func(t *testing.T) {
			bucketName := testrand.BucketName()
			require.NoError(t, layer.MakeBucketWithLocation(ctx, bucketName, minio.BucketOptions{
				LockEnabled: false,
			}))

			objectKey := testrand.Path()
			_, err := createFile(ctx, project, bucketName, objectKey, []byte("test"), nil)
			require.NoError(t, err)

			retention, err := layer.GetObjectRetention(ctx, bucketName, objectKey, "")
			require.ErrorIs(t, err, minioErr(miniogw.ErrBucketObjectLockNotEnabled))
			require.Nil(t, retention)
		})
	})
}

func TestGetObjectInfo(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Check the error when getting an object from a bucket with empty name
		_, err := layer.GetObjectInfo(ctx, "", "", minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNameInvalid{}, err)

		// Check the error when getting an object from non-existing bucket
		_, err = layer.GetObjectInfo(ctx, testBucket, testFile, minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)

		// Create the bucket using the Uplink API
		testBucketInfo, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		// Check the error when getting an object with empty name
		_, err = layer.GetObjectInfo(ctx, testBucket, "", minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNameInvalid{Bucket: testBucket}, err)

		// Check the error when getting a non-existing object
		_, err = layer.GetObjectInfo(ctx, testBucket, testFile, minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNotFound{Bucket: testBucket, Object: testFile}, err)

		// Create the object using the Uplink API
		metadata := map[string]string{
			"content-type": "text/plain",
			"key1":         "value1",
			"key2":         "value2",
		}
		obj, err := createFile(ctx, project, testBucketInfo.Name, testFile, []byte("test"), metadata)
		require.NoError(t, err)

		// Get the object info using the Minio API
		info, err := layer.GetObjectInfo(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Equal(t, testFile, info.Name)
		assert.Equal(t, testBucket, info.Bucket)
		assert.False(t, info.IsDir)

		// TODO upload.Info() is using StreamID creation time but this value is different
		// than last segment creation time, CommitObject request should return latest info
		// about object and those values should be used with upload.Info()
		// This should be working after final fix
		// assert.Equal(t, info.ModTime, obj.Info.Created)
		assert.WithinDuration(t, info.ModTime, obj.System.Created, 1*time.Second)

		assert.Equal(t, obj.System.ContentLength, info.Size)
		assert.Equal(t, obj.Custom["s3:etag"], info.ETag)
		assert.Equal(t, "text/plain", info.ContentType)
		assert.Equal(t, metadata, info.UserDefined)
	})
}

func TestGetDeleteMarker(t *testing.T) {
	t.Parallel()

	runTestWithVersioning(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		_, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)
		require.NoError(t, layer.SetBucketVersioning(ctx, testBucket, &versioning.Versioning{
			Status: versioning.Enabled,
		}))

		_, err = createFile(ctx, project, testBucket, testFile, []byte("test"), nil)
		require.NoError(t, err)
		_, err = layer.DeleteObject(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)

		versions, err := layer.ListObjectVersions(ctx, testBucket, testFile, "", "", "", 10)
		require.NoError(t, err)
		require.Len(t, versions.Objects, 2)
		marker := versions.Objects[0]
		require.True(t, marker.DeleteMarker)

		expected := miniogw.DeleteMarkerError{
			MethodNotAllowed: objectlayer.MethodNotAllowed{Bucket: testBucket, Object: testFile},
			VersionID:        marker.VersionID,
		}
		opts := minio.ObjectOptions{VersionID: marker.VersionID}

		_, err = layer.GetObjectInfo(ctx, testBucket, testFile, opts)
		require.Equal(t, expected, err)
		require.ErrorIs(t, err, objectlayer.MethodNotAllowed{Bucket: testBucket, Object: testFile})

		_, err = layer.GetObjectNInfo(ctx, testBucket, testFile, nil, nil, 0, opts)
		require.Equal(t, expected, err)

		// The satellite reports a latest delete marker as a missing object.
		_, err = layer.GetObjectInfo(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.Equal(t, minio.ObjectNotFound{Bucket: testBucket, Object: testFile}, err)
	})
}

func TestGetObjectInfoWithObjectLock(t *testing.T) {
	t.Parallel()

	runTestWithObjectLock(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// make bucket with object lock enabled
		err := layer.MakeBucketWithLocation(ctx, testBucket, minio.BucketOptions{
			LockEnabled: true,
		})
		require.NoError(t, err)

		metadata := map[string]string{
			"content-type": "text/plain",
			"key1":         "value1",
			"key2":         "value2",
			strings.ToLower(lock.AmzObjectLockLegalHold): "OFF",
		}
		_, err = createFile(ctx, project, testBucket, testFile, []byte("test"), metadata)
		require.NoError(t, err)

		info, err := layer.GetObjectInfo(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Equal(t, metadata, info.UserDefined)

		// The satellite keeps the date in microseconds.
		retentionPeriod := time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond)
		err = layer.SetObjectRetention(ctx, testBucket, testFile, info.VersionID, minio.ObjectOptions{Retention: &lock.ObjectRetention{
			Mode: lock.RetCompliance,
			RetainUntilDate: lock.RetentionDate{
				Time: retentionPeriod,
			},
		}})
		require.NoError(t, err)

		metadata[strings.ToLower(lock.AmzObjectLockMode)] = string(lock.RetCompliance)
		metadata[strings.ToLower(lock.AmzObjectLockRetainUntilDate)] = retentionPeriod.Format(time.RFC3339Nano)

		// Get the object info using the Minio API
		info, err = layer.GetObjectInfo(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Equal(t, metadata, info.UserDefined)

		lhRequest := &lock.ObjectLegalHold{
			Status: lock.LegalHoldOn,
		}
		err = layer.SetObjectLegalHold(ctx, testBucket, testFile, "", lhRequest)
		require.NoError(t, err)

		metadata[strings.ToLower(lock.AmzObjectLockLegalHold)] = string(lock.LegalHoldOn)

		// Get the object info using the Minio API
		info, err = layer.GetObjectInfo(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Equal(t, metadata, info.UserDefined)
	})
}

func TestGetObjectNInfo(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Check the error when getting an object from a bucket with empty name
		_, err := layer.GetObjectNInfo(ctx, "", "", nil, nil, 0, minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNameInvalid{}, err)

		// Check the error when getting an object from non-existing bucket
		_, err = layer.GetObjectNInfo(ctx, testBucket, testFile, nil, nil, 0, minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)

		// Create the bucket using the Uplink API
		testBucketInfo, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		// Check the error when getting an object with empty name
		_, err = layer.GetObjectNInfo(ctx, testBucket, "", nil, nil, 0, minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNameInvalid{Bucket: testBucket}, err)

		// Check the error when getting a non-existing object
		_, err = layer.GetObjectNInfo(ctx, testBucket, testFile, nil, nil, 0, minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNotFound{Bucket: testBucket, Object: testFile}, err)

		// Create the object using the Uplink API
		metadata := map[string]string{
			"content-type": "text/plain",
			"key1":         "value1",
			"key2":         "value2",
		}
		_, err = createFile(ctx, project, testBucketInfo.Name, testFile, []byte("abcdef"), metadata)
		require.NoError(t, err)

		for i, tt := range []struct {
			rangeSpec *minio.HTTPRangeSpec
			substr    string
			err       bool
		}{
			{rangeSpec: nil, substr: "abcdef"},
			{rangeSpec: &minio.HTTPRangeSpec{Start: 0, End: 0}, substr: "a"},
			{rangeSpec: &minio.HTTPRangeSpec{Start: 3, End: 3}, substr: "d"},
			{rangeSpec: &minio.HTTPRangeSpec{Start: 0, End: -1}, substr: "abcdef"},
			{rangeSpec: &minio.HTTPRangeSpec{Start: 0, End: 100}, substr: "abcdef"},
			{rangeSpec: &minio.HTTPRangeSpec{Start: 3, End: -1}, substr: "def"},
			{rangeSpec: &minio.HTTPRangeSpec{Start: 3, End: 100}, substr: "def"},
			{rangeSpec: &minio.HTTPRangeSpec{Start: 0, End: 5}, substr: "abcdef"},
			{rangeSpec: &minio.HTTPRangeSpec{Start: 0, End: 4}, substr: "abcde"},
			{rangeSpec: &minio.HTTPRangeSpec{Start: 0, End: 3}, substr: "abcd"},
			{rangeSpec: &minio.HTTPRangeSpec{Start: 1, End: 4}, substr: "bcde"},
			{rangeSpec: &minio.HTTPRangeSpec{Start: 2, End: 5}, substr: "cdef"},
			{rangeSpec: &minio.HTTPRangeSpec{IsSuffixLength: true, Start: 0, End: -1}, substr: ""},
			{rangeSpec: &minio.HTTPRangeSpec{IsSuffixLength: true, Start: -2, End: -1}, substr: "ef"},
			{rangeSpec: &minio.HTTPRangeSpec{IsSuffixLength: true, Start: -100, End: -1}, substr: "abcdef"},
			{rangeSpec: &minio.HTTPRangeSpec{Start: -1, End: 3}, err: true},
			{rangeSpec: &minio.HTTPRangeSpec{Start: 0, End: -2}, err: true},
			{rangeSpec: &minio.HTTPRangeSpec{IsSuffixLength: true, Start: 1}, err: true},
		} {
			errTag := fmt.Sprintf("%d. %v", i, tt)

			// Get the object info using the Minio API
			reader, err := layer.GetObjectNInfo(ctx, testBucket, testFile, tt.rangeSpec, nil, 0, minio.ObjectOptions{})

			if tt.err {
				require.ErrorIs(t, err, minio.InvalidRange{OffsetBegin: tt.rangeSpec.Start, OffsetEnd: tt.rangeSpec.End}, errTag)
			} else if assert.NoError(t, err) {
				data, err := io.ReadAll(reader)
				require.NoError(t, err, errTag)

				err = reader.Close()
				require.NoError(t, err, errTag)

				assert.Equal(t, tt.substr, string(data), errTag)
			}
		}
	})
}

func TestGetObjectNInfoWithObjectLock(t *testing.T) {
	t.Parallel()

	runTestWithObjectLock(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// make bucket with object lock enabled
		err := layer.MakeBucketWithLocation(ctx, testBucket, minio.BucketOptions{
			LockEnabled: true,
		})
		require.NoError(t, err)

		metadata := map[string]string{
			"content-type": "text/plain",
			"key1":         "value1",
			"key2":         "value2",
			strings.ToLower(lock.AmzObjectLockLegalHold): "OFF",
		}
		_, err = createFile(ctx, project, testBucket, testFile, []byte("test"), metadata)
		require.NoError(t, err)

		info, err := layer.GetObjectInfo(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Equal(t, metadata, info.UserDefined)

		// The satellite keeps the date in microseconds.
		retentionPeriod := time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond)
		err = layer.SetObjectRetention(ctx, testBucket, testFile, info.VersionID, minio.ObjectOptions{Retention: &lock.ObjectRetention{
			Mode: lock.RetCompliance,
			RetainUntilDate: lock.RetentionDate{
				Time: retentionPeriod,
			},
		}})
		require.NoError(t, err)

		metadata[strings.ToLower(lock.AmzObjectLockMode)] = string(lock.RetCompliance)
		metadata[strings.ToLower(lock.AmzObjectLockRetainUntilDate)] = retentionPeriod.Format(time.RFC3339Nano)

		// Get the object info using the Minio API
		reader, err := layer.GetObjectNInfo(ctx, testBucket, testFile, &minio.HTTPRangeSpec{Start: 0, End: 0}, nil, 0, minio.ObjectOptions{})
		require.NoError(t, err)
		require.NoError(t, reader.Close())
		assert.Equal(t, metadata, reader.ObjInfo.UserDefined)

		lhRequest := &lock.ObjectLegalHold{
			Status: lock.LegalHoldOn,
		}
		err = layer.SetObjectLegalHold(ctx, testBucket, testFile, "", lhRequest)
		require.NoError(t, err)

		metadata[strings.ToLower(lock.AmzObjectLockLegalHold)] = string(lock.LegalHoldOn)

		// Get the object info using the Minio API
		info, err = layer.GetObjectInfo(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Equal(t, metadata, info.UserDefined)
	})
}

// TODO(artur): probably remove TestGetObject for good. GetObject was removed
// from cmd.ObjectLayer and cmd.GetObject adaptor that calls cmd.GetObjectNInfo
// has been introduced. However, this adaptor calculates ranges in a weird way
// where the range end is offset + length. This is mostly incorrect because, for
// example, this will always give us a byte extra for a download from nth byte
// with length m. The tests here were adjusted to adhere to this weird behavior.
// Luckily, cmd.GetObject isn't used anywhere and is supposed to plumb tests.
func TestGetObject(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Check the error when getting an object from a bucket with empty name
		err := minio.GetObject(ctx, layer, "", "", 0, 0, nil, "", minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNameInvalid{}, err)

		// Check the error when getting an object from non-existing bucket
		err = minio.GetObject(ctx, layer, testBucket, testFile, 0, 0, nil, "", minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)

		// Create the bucket using the Uplink API
		testBucketInfo, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		// Check the error when getting an object with empty name
		err = minio.GetObject(ctx, layer, testBucket, "", 0, 0, nil, "", minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNameInvalid{Bucket: testBucket}, err)

		// Check the error when getting a non-existing object
		err = minio.GetObject(ctx, layer, testBucket, testFile, 0, 0, nil, "", minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNotFound{Bucket: testBucket, Object: testFile}, err)

		// Create the object using the Uplink API
		metadata := map[string]string{
			"content-type": "text/plain",
			"key1":         "value1",
			"key2":         "value2",
		}
		_, err = createFile(ctx, project, testBucketInfo.Name, testFile, []byte("abcdef"), metadata)
		require.NoError(t, err)

		for i, tt := range []struct {
			offset, length int64
			substr         string
			err            bool
		}{
			{
				offset: 0,
				length: -1,
				substr: "abcdef",
			},
			{
				offset: 0,
				length: 100,
				substr: "abcdef",
			},
			{
				offset: 3,
				length: -1,
				substr: "",
			},
			{
				offset: 3,
				length: 100,
				substr: "def",
			},
			{
				offset: 0,
				length: 6,
				substr: "abcdef",
			},
			{
				offset: 0,
				length: 4,
				substr: "abcde",
			},
			{
				offset: 0,
				length: 3,
				substr: "abcd",
			},
			{
				offset: 1,
				length: 3,
				substr: "bcde",
			},
			{
				offset: 2,
				length: 4,
				substr: "cdef",
			},
			{
				offset: -1,
				length: 7,
				err:    true,
			},
			{
				offset: 0,
				length: -2,
				err:    true,
			},
		} {
			errTag := fmt.Sprintf("%d. %+v", i, tt)

			var buf bytes.Buffer

			// Get the object info using the Minio API
			err = minio.GetObject(ctx, layer, testBucket, testFile, tt.offset, tt.length, &buf, "", minio.ObjectOptions{})

			if tt.err {
				assert.Error(t, err, errTag)
			} else if assert.NoError(t, err) {
				assert.Equal(t, tt.substr, buf.String(), errTag)
			}
		}
	})
}

func TestCopyObject(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Check the error when copying an object from a bucket with empty name
		_, err := layer.CopyObject(ctx, "", testFile, destBucket, destFile, minio.ObjectInfo{}, minio.ObjectOptions{}, minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNameInvalid{}, err)

		// Check the error when copying an object from non-existing bucket
		_, err = layer.CopyObject(ctx, testBucket, testFile, destBucket, destFile, minio.ObjectInfo{}, minio.ObjectOptions{}, minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)

		// Create the source bucket using the Uplink API
		testBucketInfo, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		// Check the error when copying an object with empty name
		_, err = layer.CopyObject(ctx, testBucket, "", destBucket, destFile, minio.ObjectInfo{}, minio.ObjectOptions{}, minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNameInvalid{Bucket: testBucket}, err)

		// Create the source object using the Uplink API
		metadata := map[string]string{
			"content-type": "text/plain",
			"key1":         "value1",
			"key2":         "value2",
			"s3:etag":      "123",
			strings.ToLower(lock.AmzObjectLockLegalHold): "OFF",
		}
		obj, err := createFile(ctx, project, testBucketInfo.Name, testFile, []byte("test"), metadata)
		require.NoError(t, err)

		// Get the source object info using the Minio API
		srcInfo, err := layer.GetObjectInfo(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)

		// Check the error when copying an object to a bucket with empty name
		_, err = layer.CopyObject(ctx, testBucket, testFile, "", destFile, srcInfo, minio.ObjectOptions{}, minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNameInvalid{}, err)

		// Check the error when copying an object to a non-existing bucket
		_, err = layer.CopyObject(ctx, testBucket, testFile, destBucket, destFile, srcInfo, minio.ObjectOptions{}, minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNotFound{Bucket: destBucket}, err)

		// Create the destination bucket using the Uplink API
		destBucketInfo, err := project.CreateBucket(ctx, destBucket)
		require.NoError(t, err)

		// Copy the object using the Minio API
		info, err := layer.CopyObject(ctx, testBucket, testFile, destBucket, destFile, srcInfo, minio.ObjectOptions{}, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Equal(t, destFile, info.Name)
		assert.Equal(t, destBucket, info.Bucket)
		assert.False(t, info.IsDir)

		// TODO upload.Info() is using StreamID creation time but this value is different
		// than last segment creation time, CommitObject request should return latest info
		// about object and those values should be used with upload.Info()
		// This should be working after final fix
		// assert.Equal(t, info.ModTime, obj.Info.Created)
		assert.WithinDuration(t, info.ModTime, obj.System.Created, 5*time.Second)

		assert.Equal(t, obj.System.ContentLength, info.Size)
		assert.Equal(t, "text/plain", info.ContentType)
		assert.EqualValues(t, obj.Custom, info.UserDefined)

		// Check that the destination object is uploaded using the Uplink API
		obj, err = project.StatObject(ctx, destBucketInfo.Name, destFile)
		require.NoError(t, err)
		assert.Equal(t, destFile, obj.Key)
		assert.False(t, obj.IsPrefix)

		// TODO upload.Info() is using StreamID creation time but this value is different
		// than last segment creation time, CommitObject request should return latest info
		// about object and those values should be used with upload.Info()
		// This should be working after final fix
		// assert.Equal(t, info.ModTime, obj.Info.Created)
		assert.WithinDuration(t, info.ModTime, obj.System.Created, 2*time.Second)

		assert.Equal(t, info.Size, obj.System.ContentLength)
		assert.Equal(t, info.ContentType, obj.Custom["content-type"])
		assert.EqualValues(t, info.UserDefined, obj.Custom)
	})
}

func TestCopyObjectWithObjectLock(t *testing.T) {
	t.Parallel()

	runTestWithObjectLock(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// create buckets with object lock enabled
		err := layer.MakeBucketWithLocation(ctx, testBucket, minio.BucketOptions{
			LockEnabled: true,
		})
		require.NoError(t, err)

		metadata := map[string]string{
			"content-type": "text/plain",
			"key1":         "value1",
			"key2":         "value2",
			"s3:etag":      "123",
		}
		_, err = createFile(ctx, project, testBucket, testFile, []byte("test"), metadata)
		require.NoError(t, err)

		// Get the source object info using the Minio API
		srcInfo, err := layer.GetObjectInfo(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)

		// Create the destination bucket using the Uplink API
		_, err = project.CreateBucket(ctx, destBucket)
		require.NoError(t, err)

		// The satellite keeps the date in microseconds.
		retentionPeriod := time.Now().Add(time.Hour).Truncate(time.Microsecond)
		amzObjectLockMode := strings.ToLower(lock.AmzObjectLockMode)
		amzObjectLockRetainUntilDate := strings.ToLower(lock.AmzObjectLockRetainUntilDate)
		amzObjectLockLegalHold := strings.ToLower(lock.AmzObjectLockLegalHold)
		legalHoldStatus := lock.LegalHoldOn

		// Copy the object to destBucket without object lock
		_, err = layer.CopyObject(ctx, testBucket, testFile, destBucket, destFile, srcInfo, minio.ObjectOptions{}, minio.ObjectOptions{
			Retention: &lock.ObjectRetention{
				Mode: lock.RetCompliance,
				RetainUntilDate: lock.RetentionDate{
					Time: retentionPeriod,
				},
			},
			LegalHold: &legalHoldStatus,
		})
		require.Error(t, err)
		require.ErrorIs(t, err, minioErr(miniogw.ErrBucketObjectLockNotEnabled))

		_, err = project.DeleteBucketWithObjects(ctx, destBucket)
		require.NoError(t, err)

		// create destBucket with object lock enabled
		err = layer.MakeBucketWithLocation(ctx, destBucket, minio.BucketOptions{
			LockEnabled: true,
		})
		require.NoError(t, err)

		retention := lock.ObjectRetention{
			Mode: lock.RetCompliance,
			RetainUntilDate: lock.RetentionDate{
				Time: retentionPeriod,
			},
		}
		govRetention := lock.ObjectRetention{
			Mode: lock.RetGovernance,
			RetainUntilDate: lock.RetentionDate{
				Time: retentionPeriod,
			},
		}
		for _, testCase := range []struct {
			name              string
			expectedRetention *lock.ObjectRetention
			legalHold         lock.LegalHoldStatus
		}{
			{
				name:      "no retention, no legal hold",
				legalHold: lock.LegalHoldOff,
			},
			{
				name:              "retention - compliance, no legal hold",
				expectedRetention: &retention,
				legalHold:         lock.LegalHoldOff,
			},
			{
				name:              "retention - governance, no legal hold",
				expectedRetention: &govRetention,
				legalHold:         lock.LegalHoldOff,
			},
			{
				name:      "no retention, legal hold",
				legalHold: lock.LegalHoldOn,
			},
			{
				name:              "retention - compliance, legal hold",
				expectedRetention: &retention,
				legalHold:         lock.LegalHoldOn,
			},
			{
				name:              "retention - governance, legal hold",
				expectedRetention: &govRetention,
				legalHold:         lock.LegalHoldOn,
			},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				// Copy destBucket with object lock enabled
				info, err := layer.CopyObject(ctx, testBucket, testFile, destBucket, destFile, srcInfo, minio.ObjectOptions{}, minio.ObjectOptions{
					Retention: testCase.expectedRetention,
					LegalHold: &testCase.legalHold,
				})
				require.NoError(t, err)
				if testCase.expectedRetention != nil {
					assert.Equal(t, string(testCase.expectedRetention.Mode), info.UserDefined[amzObjectLockMode])
					assert.Equal(t, testCase.expectedRetention.RetainUntilDate.UTC().Format(time.RFC3339Nano), info.UserDefined[amzObjectLockRetainUntilDate])
				}
				assert.Equal(t, string(testCase.legalHold), info.UserDefined[amzObjectLockLegalHold])

				// copied object should have the same retention info
				info, err = layer.GetObjectInfo(ctx, destBucket, destFile, minio.ObjectOptions{})
				require.NoError(t, err)
				if testCase.expectedRetention != nil {
					assert.Equal(t, string(testCase.expectedRetention.Mode), info.UserDefined[amzObjectLockMode])
					assert.Equal(t, testCase.expectedRetention.RetainUntilDate.UTC().Format(time.RFC3339Nano), info.UserDefined[amzObjectLockRetainUntilDate])
				}
				assert.Equal(t, string(testCase.legalHold), info.UserDefined[amzObjectLockLegalHold])
			})
		}
	})
}

func TestCopyObjectMetadata(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Create the source bucket using the Uplink API
		testBucketInfo, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		// Create the destination bucket using the Uplink API
		destBucketInfo, err := project.CreateBucket(ctx, destBucket)
		require.NoError(t, err)

		// Create the source object using the Uplink API
		srcMetadata := map[string]string{
			"content-type": "text/plain",
			"key1":         "value1",
			"key2":         "value2",
			"s3:etag":      "123",
			"s3:tags":      "key=value",
		}
		_, err = createFile(ctx, project, testBucketInfo.Name, testFile, []byte("test"), srcMetadata)
		require.NoError(t, err)

		// Get the source object info using the Minio API
		srcInfo, err := layer.GetObjectInfo(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)

		// Copy the object. Metadata and tagging copied from source to destination.
		_, err = layer.CopyObject(ctx, testBucket, testFile, destBucket, destFile, srcInfo, minio.ObjectOptions{}, minio.ObjectOptions{})
		require.NoError(t, err)
		obj, err := project.StatObject(ctx, destBucketInfo.Name, destFile)
		require.NoError(t, err)
		require.EqualValues(t, obj.Custom, srcMetadata)

		// Copy the object with metadata in request. This will be set on the copied object.
		srcInfo.UserDefined = map[string]string{
			"key3": "value3",
		}
		_, err = layer.CopyObject(ctx, testBucket, testFile, destBucket, destFile, srcInfo, minio.ObjectOptions{}, minio.ObjectOptions{})
		require.NoError(t, err)
		obj, err = project.StatObject(ctx, destBucketInfo.Name, destFile)
		require.NoError(t, err)
		require.EqualValues(t, obj.Custom, map[string]string{
			"key3":    "value3",
			"s3:etag": srcMetadata["s3:etag"],
			"s3:tags": srcMetadata["s3:tags"],
		})

		// Tagging directive "REPLACE" will set new tags on the copied object.
		srcInfo.UserDefined = map[string]string{
			xhttp.AmzTagDirective:  "REPLACE",
			xhttp.AmzObjectTagging: "key1=value1,key2=value2",
		}
		_, err = layer.CopyObject(ctx, testBucket, testFile, destBucket, destFile, srcInfo, minio.ObjectOptions{}, minio.ObjectOptions{})
		require.NoError(t, err)
		obj, err = project.StatObject(ctx, destBucketInfo.Name, destFile)
		require.NoError(t, err)
		require.EqualValues(t, obj.Custom, map[string]string{
			"s3:etag": srcMetadata["s3:etag"],
			"s3:tags": "key1=value1,key2=value2",
		})

		// Tagging directive "COPY" will copy existing tags to the copied object.
		srcInfo.UserDefined = map[string]string{
			xhttp.AmzTagDirective:  "COPY",
			xhttp.AmzObjectTagging: "no=effect",
		}
		_, err = layer.CopyObject(ctx, testBucket, testFile, destBucket, destFile, srcInfo, minio.ObjectOptions{}, minio.ObjectOptions{})
		require.NoError(t, err)
		obj, err = project.StatObject(ctx, destBucketInfo.Name, destFile)
		require.NoError(t, err)
		require.EqualValues(t, obj.Custom, map[string]string{
			"s3:etag": srcMetadata["s3:etag"],
			"s3:tags": srcMetadata["s3:tags"],
		})
	})
}

func TestCopyObjectSameSourceAndDestUpdatesMetadata(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Explicitly disable CopyObject, as we want to test that copying metadata
		// for same source and destination works even if the endpoint is disabled
		// as it's an exceptional case.
		s3Compatibility := miniogw.S3CompatibilityConfig{
			DisableCopyObject: true,
			MaxKeysLimit:      maxKeysLimit,
		}

		layer, err := miniogw.NewStorjGateway(s3Compatibility).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)

		defer func() { require.NoError(t, layer.Shutdown(ctx)) }()

		// Create the source bucket using the Uplink API
		testBucketInfo, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		// Create the source object using the Uplink API
		metadata := map[string]string{
			"content-type": "text/plain",
			"mykey":        "originalvalue",
			"s3:etag":      "123",
			"s3:tags":      "key=value",
		}
		_, err = createFile(ctx, project, testBucketInfo.Name, testFile, []byte("test"), metadata)
		require.NoError(t, err)

		// Get the source object info using the Minio API
		srcInfo, err := layer.GetObjectInfo(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)

		// Copy the object. Metadata and tagging copied from source to destination.
		_, err = layer.CopyObject(ctx, testBucket, testFile, testBucket, testFile, srcInfo, minio.ObjectOptions{}, minio.ObjectOptions{})
		require.NoError(t, err)
		obj, err := project.StatObject(ctx, testBucketInfo.Name, testFile)
		require.NoError(t, err)
		require.EqualValues(t, obj.Custom, metadata)

		// Copy the object with new metadata in request. This will be set on the copied object.
		srcInfo.UserDefined = map[string]string{
			"mykey": "newvalue",
		}
		_, err = layer.CopyObject(ctx, testBucket, testFile, testBucket, testFile, srcInfo, minio.ObjectOptions{}, minio.ObjectOptions{})
		require.NoError(t, err)
		obj, err = project.StatObject(ctx, testBucketInfo.Name, testFile)
		require.NoError(t, err)
		require.EqualValues(t, obj.Custom, map[string]string{
			"mykey":   "newvalue",
			"s3:etag": metadata["s3:etag"],
			"s3:tags": metadata["s3:tags"],
		})
	})
}

func TestDeleteObject(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Check the error when deleting an object from a bucket with empty name
		deleted, err := layer.DeleteObject(ctx, "", "", minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNameInvalid{}, err)
		assert.Empty(t, deleted)

		// Check the error when deleting an object from non-existing bucket
		deleted, err = layer.DeleteObject(ctx, testBucket, testFile, minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)
		assert.Empty(t, deleted)

		// Create the bucket using the Uplink API
		testBucketInfo, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		// Check the error when deleting an object with empty name
		deleted, err = layer.DeleteObject(ctx, testBucket, "", minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNameInvalid{Bucket: testBucket}, err)
		assert.Empty(t, deleted)

		// Check that no error being returned when deleting a non-existing object
		_, err = layer.DeleteObject(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)

		// Create the object using the Uplink API
		_, err = createFile(ctx, project, testBucketInfo.Name, testFile, nil, nil)
		require.NoError(t, err)

		// Delete the object info using the Minio API
		deleted, err = layer.DeleteObject(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Equal(t, testBucket, deleted.Bucket)
		assert.Equal(t, testFile, deleted.Name)

		// Check that the object is deleted using the Uplink API
		_, err = project.StatObject(ctx, testBucketInfo.Name, testFile)
		assert.True(t, errors.Is(err, uplink.ErrObjectNotFound))
	})
}

func TestDeleteObjectWithObjectLock(t *testing.T) {
	t.Parallel()

	testplanet.Run(t, testplanet.Config{
		SatelliteCount:   1,
		StorageNodeCount: 1,
		UplinkCount:      1,
		NonParallel:      true, // we control parallelism ourselves in this test
		Reconfigure: testplanet.Reconfigure{
			Satellite: func(log *zap.Logger, index int, config *satellite.Config) {
				config.Metainfo.MaxSegmentSize = segmentSize
			},
			Uplink: func(log *zap.Logger, index int, config *testplanet.UplinkConfig) {
				config.DefaultPathCipher = storj.EncNull
				config.APIKeyVersion = macaroon.APIKeyVersionObjectLock
			},
		},
	}, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		project, err := planet.Uplinks[0].OpenProject(ctx, planet.Satellites[0])
		require.NoError(t, err)
		defer ctx.Check(project.Close)

		// Establish new context with *uplink.Project for the gateway to pick up.
		ctxWithProject := miniogw.WithCredentials(ctx, project, miniogw.CredentialsInfo{})

		layer, err := miniogw.NewStorjGateway(defaultS3CompatibilityConfig).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)

		defer func() { require.NoError(t, layer.Shutdown(ctxWithProject)) }()

		bucketName := testrand.BucketName()
		require.NoError(t, layer.MakeBucketWithLocation(ctxWithProject, bucketName, minio.BucketOptions{
			LockEnabled: true,
		}))

		runRetentionModeTests(t, "Active retention period", func(t *testing.T, mode storj.RetentionMode) {
			objectKey := testrand.Path()

			_, err := createVersionedFile(ctxWithProject, project, bucketName, objectKey, []byte("test"), metaclient.Retention{
				Mode:        mode,
				RetainUntil: time.Now().Add(time.Hour),
			})
			require.NoError(t, err)

			info, err := layer.GetObjectInfo(ctxWithProject, bucketName, objectKey, minio.ObjectOptions{})
			require.NoError(t, err)

			opts := minio.ObjectOptions{VersionID: info.VersionID}
			deleted, err := layer.DeleteObject(ctxWithProject, bucketName, objectKey, opts)
			require.ErrorIs(t, err, minioErr(miniogw.ErrObjectProtected))
			require.Zero(t, deleted)

			opts.BypassGovernanceRetention = true
			deleted, err = layer.DeleteObject(ctxWithProject, bucketName, objectKey, opts)
			if mode == storj.GovernanceMode {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, minioErr(miniogw.ErrObjectProtected))
				require.Zero(t, deleted)
			}
		})

		runRetentionModeTests(t, "Expired retention period", func(t *testing.T, mode storj.RetentionMode) {
			objectKey := testrand.Path()
			objStream := metabase.ObjectStream{
				ProjectID:  planet.Uplinks[0].Projects[0].ID,
				BucketName: metabase.BucketName(bucketName),
				ObjectKey:  metabase.ObjectKey(objectKey),
				Version:    1,
				StreamID:   testrand.UUID(),
			}

			metabasetest.CreateTestObject{
				BeginObjectExactVersion: &metabase.BeginObjectExactVersion{
					ObjectStream: objStream,
					Encryption:   metabasetest.DefaultEncryption,
					Retention: metabase.Retention{
						Mode:        mode,
						RetainUntil: time.Now().Add(-time.Hour),
					},
				},
				CommitObject: &metabase.CommitObject{
					ObjectStream: objStream,
					Versioned:    true,
				},
			}.Run(ctx, t, planet.Satellites[0].Metabase.DB, objStream, 0)

			info, err := layer.GetObjectInfo(ctxWithProject, bucketName, objectKey, minio.ObjectOptions{})
			require.NoError(t, err)

			_, err = layer.DeleteObject(ctxWithProject, bucketName, objectKey, minio.ObjectOptions{
				VersionID: info.VersionID,
			})
			require.NoError(t, err)
		})
	})
}

func TestDeleteObjects(t *testing.T) {
	t.Parallel()

	testplanet.Run(t, testplanet.Config{
		SatelliteCount:   1,
		StorageNodeCount: 1,
		UplinkCount:      1,
		NonParallel:      true, // we control parallelism ourselves in this test
		Reconfigure: testplanet.Reconfigure{
			Satellite: func(log *zap.Logger, index int, config *satellite.Config) {
				config.Metainfo.DeleteObjectsEnabled = true
			},
			Uplink: func(log *zap.Logger, index int, config *testplanet.UplinkConfig) {
				config.DefaultPathCipher = storj.EncNull
				config.APIKeyVersion = macaroon.APIKeyVersionObjectLock
			},
		},
	}, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		sat := planet.Satellites[0]

		project, err := planet.Uplinks[0].OpenProject(ctx, sat)
		require.NoError(t, err)
		defer ctx.Check(project.Close)

		// Establish new context with *uplink.Project for the gateway to pick up.
		ctxWithProject := miniogw.WithCredentials(ctx, project, miniogw.CredentialsInfo{})

		layer, err := miniogw.NewStorjGateway(defaultS3CompatibilityConfig).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)

		defer func() { require.NoError(t, layer.Shutdown(ctxWithProject)) }()

		require.NoError(t, layer.MakeBucketWithLocation(ctxWithProject, testBucket, minio.BucketOptions{
			LockEnabled: true,
		}))

		type minimalObject struct {
			key       string
			versionID string
		}

		createObject := func(t *testing.T, prefix string, retention metaclient.Retention) minimalObject {
			objectKey := prefix + testrand.Path()
			info, err := createVersionedFile(ctxWithProject, project, testBucket, objectKey, nil, retention)
			require.NoError(t, err)

			return minimalObject{
				key:       objectKey,
				versionID: hex.EncodeToString(info.Version),
			}
		}

		getLastCommittedVersion := func(t *testing.T, objectKey string) minio.ObjectInfo {
			maxVersion := hex.EncodeToString(metabase.NewStreamVersionID(metabase.MaxVersion+1, uuid.UUID{}).Bytes())

			result, err := layer.ListObjectVersions(ctxWithProject, testBucket, "", objectKey, maxVersion, "", 1)
			require.NoError(t, err)
			require.NotEmpty(t, result.Objects)
			require.Equal(t, objectKey, result.Objects[0].Name)

			return result.Objects[0]
		}

		t.Run("Basic", func(t *testing.T) {
			obj1 := createObject(t, "", metaclient.Retention{})
			obj2 := createObject(t, "", metaclient.Retention{})

			deleted, deleteErrs, err := layer.DeleteObjects(ctxWithProject, testBucket, []minio.ObjectToDelete{
				{
					ObjectName: obj1.key,
					VersionID:  obj1.versionID,
				},
				{
					ObjectName: obj2.key,
				},
			}, minio.ObjectOptions{})
			require.NoError(t, err)
			require.Empty(t, deleteErrs)

			obj2Marker := getLastCommittedVersion(t, obj2.key)
			require.True(t, obj2Marker.DeleteMarker)

			require.ElementsMatch(t, []minio.DeletedObject{
				{
					ObjectName: obj1.key,
					VersionID:  obj1.versionID,
				},
				{
					ObjectName:            obj2.key,
					DeleteMarker:          true,
					DeleteMarkerVersionID: obj2Marker.VersionID,
				},
			}, deleted)
		})

		t.Run("Missing objects", func(t *testing.T) {
			obj1 := minimalObject{
				key:       testrand.Path(),
				versionID: randomVersionID(),
			}
			obj2Key := testrand.Path()

			deleted, deleteErrs, err := layer.DeleteObjects(ctxWithProject, testBucket, []minio.ObjectToDelete{
				{
					ObjectName: obj1.key,
					VersionID:  obj1.versionID,
				}, {
					ObjectName: obj2Key,
				},
			}, minio.ObjectOptions{})
			require.NoError(t, err)
			require.Empty(t, deleteErrs)

			obj2Marker := getLastCommittedVersion(t, obj2Key)
			require.True(t, obj2Marker.DeleteMarker)

			require.ElementsMatch(t, []minio.DeletedObject{
				{
					ObjectName: obj1.key,
					VersionID:  obj1.versionID,
				},
				{
					ObjectName:            obj2Key,
					DeleteMarker:          true,
					DeleteMarkerVersionID: obj2Marker.VersionID,
				},
			}, deleted)
		})

		t.Run("Missing bucket", func(t *testing.T) {
			bucketName := "nonexistent-bucket"

			deleted, deleteErrors, err := layer.DeleteObjects(ctxWithProject, bucketName, []minio.ObjectToDelete{{
				ObjectName: testrand.Path(),
			}}, minio.ObjectOptions{})
			require.Equal(t, minio.BucketNotFound{Bucket: bucketName}, err)
			require.Empty(t, deleted)
			require.Empty(t, deleteErrors)
		})

		t.Run("Quiet mode", func(t *testing.T) {
			const prefix = "prefix/"

			access := planet.Uplinks[0].Access[sat.ID()]
			access, err := access.Share(uplink.FullPermission(), uplink.SharePrefix{
				Bucket: testBucket,
				Prefix: prefix,
			})
			require.NoError(t, err)

			project, err := uplink.OpenProject(ctx, access)
			require.NoError(t, err)
			defer ctx.Check(project.Close)

			ctxWithProject := miniogw.WithCredentials(ctx, project, miniogw.CredentialsInfo{})

			obj := createObject(t, prefix, metaclient.Retention{})

			unauthorizedObj := createObject(t, "", metaclient.Retention{})

			lockedObj := createObject(t, prefix, metaclient.Retention{
				Mode:        storj.ComplianceMode,
				RetainUntil: time.Now().Add(time.Hour),
			})

			deleted, deleteErrs, err := layer.DeleteObjects(ctxWithProject, testBucket, []minio.ObjectToDelete{
				{
					ObjectName: obj.key,
					VersionID:  obj.versionID,
				},
				{
					ObjectName: lockedObj.key,
					VersionID:  lockedObj.versionID,
				},
				{
					ObjectName: unauthorizedObj.key,
					VersionID:  unauthorizedObj.versionID,
				},
			}, minio.ObjectOptions{
				Quiet: true,
			})
			require.NoError(t, err)
			require.Empty(t, deleted)

			require.ElementsMatch(t, []minio.DeleteObjectsError{
				{
					ObjectName: lockedObj.key,
					VersionID:  lockedObj.versionID,
					Error:      minioErr(miniogw.ErrObjectProtected),
				},
				{
					ObjectName: unauthorizedObj.key,
					VersionID:  unauthorizedObj.versionID,
					Error:      minioErr(miniogw.ErrAccessDenied),
				},
			}, deleteErrs)
		})

		t.Run("Governance bypass", func(t *testing.T) {
			obj := createObject(t, "", metaclient.Retention{
				Mode:        storj.GovernanceMode,
				RetainUntil: time.Now().Add(time.Hour),
			})

			objsToDelete := []minio.ObjectToDelete{{
				ObjectName: obj.key,
				VersionID:  obj.versionID,
			}}

			deleted, deleteErrs, err := layer.DeleteObjects(ctxWithProject, testBucket, objsToDelete, minio.ObjectOptions{})
			require.NoError(t, err)
			require.Empty(t, deleted)

			require.Equal(t, []minio.DeleteObjectsError{{
				ObjectName: obj.key,
				VersionID:  obj.versionID,
				Error:      minioErr(miniogw.ErrObjectProtected),
			}}, deleteErrs)

			deleted, deleteErrs, err = layer.DeleteObjects(ctxWithProject, testBucket, objsToDelete, minio.ObjectOptions{
				BypassGovernanceRetention: true,
			})
			require.NoError(t, err)
			require.Empty(t, deleteErrs)

			require.Equal(t, []minio.DeletedObject{{
				ObjectName: obj.key,
				VersionID:  obj.versionID,
			}}, deleted)
		})

		t.Run("Invalid options", func(t *testing.T) {
			object := minio.ObjectToDelete{
				ObjectName: testrand.Path(),
				VersionID:  randomVersionID(),
			}

			test := func(t *testing.T, bucketName string, objects []minio.ObjectToDelete, expectedError error) {
				deleted, deleteErrs, err := layer.DeleteObjects(ctxWithProject, bucketName, objects, minio.ObjectOptions{})
				require.Empty(t, deleted)
				require.Empty(t, deleteErrs)
				require.ErrorIs(t, err, expectedError)
			}

			t.Run("Missing bucket name", func(t *testing.T) {
				test(t, "", []minio.ObjectToDelete{object}, minio.BucketNameInvalid{})
			})

			t.Run("Invalid bucket name", func(t *testing.T) {
				bucketName := string(testrand.RandAlphaNumeric(64))
				test(t, bucketName, []minio.ObjectToDelete{object}, minio.BucketNameInvalid{Bucket: bucketName})
			})

			t.Run("No items", func(t *testing.T) {
				test(t, testBucket, []minio.ObjectToDelete{}, minioErr(miniogw.ErrDeleteObjectsNoItems))
			})

			t.Run("Too many items", func(t *testing.T) {
				objects := make([]minio.ObjectToDelete, 0, 1001)
				for range metabase.DeleteObjectsMaxItems + 1 {
					objects = append(objects, object)
				}
				test(t, testBucket, objects, minioErr(miniogw.ErrDeleteObjectsTooManyItems))
			})

			t.Run("Missing object key", func(t *testing.T) {
				test(t, testBucket, []minio.ObjectToDelete{{
					VersionID: randomVersionID(),
				}}, minioErr(miniogw.ErrObjectKeyMissing))
			})

			t.Run("Object key too long", func(t *testing.T) {
				objectKey := string(testrand.RandAlphaNumeric(sat.Config.Metainfo.MaxEncryptedObjectKeyLength + 1))
				test(t, testBucket, []minio.ObjectToDelete{{
					ObjectName: objectKey,
				}}, minioErr(miniogw.ErrObjectKeyTooLong))
			})

			t.Run("Invalid object version", func(t *testing.T) {
				test(t, testrand.BucketName(), []minio.ObjectToDelete{{
					ObjectName: testrand.Path(),
					VersionID:  randomVersionID()[:8],
				}}, minioErr(miniogw.ErrObjectVersionInvalid))
			})
		})
	})
}

func TestDeleteObjectsFallback(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Check the error when deleting an object from a bucket with empty name
		deletedObjects, deleteErrors, err := layer.DeleteObjects(ctx, "", []minio.ObjectToDelete{{ObjectName: testFile}}, minio.ObjectOptions{})
		require.Equal(t, minio.BucketNameInvalid{}, err)
		assert.Empty(t, deletedObjects)
		assert.Empty(t, deleteErrors)

		// Check the error when deleting an object from non-existing bucket
		deletedObjects, deleteErrors, err = layer.DeleteObjects(ctx, testBucket, []minio.ObjectToDelete{{ObjectName: testFile}}, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Equal(t, []minio.DeleteObjectsError{{
			ObjectName: testFile,
			Error:      minio.BucketNotFound{Bucket: testBucket},
		}}, deleteErrors)
		assert.Empty(t, deletedObjects)

		// Create the bucket using the Uplink API
		testBucketInfo, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		// Check the error when deleting an object with empty name
		deletedObjects, deleteErrors, err = layer.DeleteObjects(ctx, testBucket, []minio.ObjectToDelete{{ObjectName: ""}}, minio.ObjectOptions{})
		require.Equal(t, minioErr(miniogw.ErrObjectKeyMissing), err)
		assert.Empty(t, deletedObjects)
		assert.Empty(t, deleteErrors)

		// Check that there is NO error when deleting a non-existing object
		deletedObjects, deleteErrors, err = layer.DeleteObjects(ctx, testBucket, []minio.ObjectToDelete{{ObjectName: testFile}}, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Empty(t, deleteErrors)
		assert.Equal(t, []minio.DeletedObject{{ObjectName: testFile}}, deletedObjects)

		// Create the 3 objects using the Uplink API
		_, err = createFile(ctx, project, testBucketInfo.Name, testFile, nil, nil)
		require.NoError(t, err)
		_, err = createFile(ctx, project, testBucketInfo.Name, testFile2, nil, nil)
		require.NoError(t, err)
		_, err = createFile(ctx, project, testBucketInfo.Name, testFile3, nil, nil)
		require.NoError(t, err)

		// Delete the 1st and the 3rd object using the Minio API
		deletedObjects, deleteErrors, err = layer.DeleteObjects(ctx, testBucket, []minio.ObjectToDelete{{ObjectName: testFile}, {ObjectName: testFile3}}, minio.ObjectOptions{})
		require.NoError(t, err)
		require.Empty(t, deleteErrors)
		require.Len(t, deletedObjects, 2)
		assert.NotEmpty(t, deletedObjects[0])
		assert.NotEmpty(t, deletedObjects[1])

		// Check using the Uplink API that the 1st and the 3rd objects are deleted, but the 2nd is still there
		_, err = project.StatObject(ctx, testBucketInfo.Name, testFile)
		assert.True(t, errors.Is(err, uplink.ErrObjectNotFound))
		_, err = project.StatObject(ctx, testBucketInfo.Name, testFile2)
		require.NoError(t, err)
		_, err = project.StatObject(ctx, testBucketInfo.Name, testFile3)
		assert.True(t, errors.Is(err, uplink.ErrObjectNotFound))
	})
}

func TestListMultipartUploads(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Check the error when listing an object from a bucket with empty name
		uploads, err := layer.ListMultipartUploads(ctx, "", "", "", "", "", 1)
		assert.Equal(t, minio.BucketNameInvalid{}, err)
		assert.Empty(t, uploads)

		// Check the error when listing objects from non-existing bucket
		uploads, err = layer.ListMultipartUploads(ctx, testBucket, "", "", "", "", 1)
		assert.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)
		assert.Empty(t, uploads)

		// Create the bucket using the Uplink API
		_, err = project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		keyPaths := []string{
			"a", "aa", "b", "bb", "c",
			"a/xa", "a/xaa", "a/xb", "a/xbb", "a/xc",
			"b/ya", "b/yaa", "b/yb", "b/ybb", "b/yc",
			"i", "i/i", "ii", "j", "j/i", "k", "kk", "l",
			"m/i", "mm", "n/i", "oo",
		}

		keys := make(map[string]map[string]string, len(keyPaths))

		metadata := map[string]string{
			"content-type": "text/plain",
			"key1":         "value1",
			"key2":         "value2",
		}
		for _, key := range keyPaths {
			upload, err := layer.NewMultipartUpload(ctx, testBucket, key, minio.ObjectOptions{
				UserDefined: metadata,
			})
			require.NoError(t, err)
			require.NotEmpty(t, upload)
			keys[key] = metadata
		}

		for i, tt := range []struct {
			name       string
			prefix     string
			marker     string
			delimiter  string
			maxUploads int
			more       bool
			prefixes   []string
			uploads    []string
		}{
			{
				name:       "Basic non-recursive",
				delimiter:  "/",
				maxUploads: maxUploadsLimit,
				prefixes:   []string{"a/", "b/", "i/", "j/", "m/", "n/"},
				uploads:    []string{"a", "aa", "b", "bb", "c", "i", "ii", "j", "k", "kk", "l", "mm", "oo"},
			}, {
				name:       "Basic non-recursive with non-existing mark",
				marker:     "`",
				delimiter:  "/",
				maxUploads: maxUploadsLimit,
				prefixes:   []string{"a/", "b/", "i/", "j/", "m/", "n/"},
				uploads:    []string{"a", "aa", "b", "bb", "c", "i", "ii", "j", "k", "kk", "l", "mm", "oo"},
			}, {
				name:       "Basic non-recursive with existing mark",
				marker:     "b",
				delimiter:  "/",
				maxUploads: maxUploadsLimit,
				prefixes:   []string{"b/", "i/", "j/", "m/", "n/"},
				uploads:    []string{"bb", "c", "i", "ii", "j", "k", "kk", "l", "mm", "oo"},
			}, {
				name:       "Basic non-recursive with last mark",
				marker:     "oo",
				delimiter:  "/",
				maxUploads: maxUploadsLimit,
			}, {
				name:       "Basic non-recursive with past last mark",
				marker:     "ooa",
				delimiter:  "/",
				maxUploads: maxUploadsLimit,
			}, {
				name:       "Basic non-recursive with max uploads limit of 0",
				marker:     "",
				delimiter:  "/",
				maxUploads: 0,
				more:       false,
				prefixes:   nil,
				uploads:    nil,
			}, {
				name:       "Basic non-recursive with max uploads limit of 0 and marker",
				marker:     "b",
				delimiter:  "/",
				maxUploads: 0,
				more:       false,
				prefixes:   nil,
				uploads:    nil,
			}, {
				name:       "Basic non-recursive with max uploads limit of 1",
				delimiter:  "/",
				maxUploads: 1,
				more:       true,
				uploads:    []string{"a"},
			}, {
				name:       "Basic non-recursive with max uploads limit of 1 with non-existing mark",
				marker:     "`",
				delimiter:  "/",
				maxUploads: 1,
				more:       true,
				uploads:    []string{"a"},
			}, {
				name:       "Basic non-recursive with max uploads limit of 1 with existing mark",
				marker:     "aa",
				delimiter:  "/",
				maxUploads: 1,
				more:       true,
				uploads:    []string{"b"},
			}, {
				name:       "Basic non-recursive with max uploads limit of 1 with last mark",
				marker:     "oo",
				delimiter:  "/",
				maxUploads: 1,
			}, {
				name:       "Basic non-recursive with max uploads limit of 1 past last mark",
				marker:     "ooa",
				delimiter:  "/",
				maxUploads: 1,
			}, {
				name:       "Basic non-recursive with max uploads limit of 2",
				delimiter:  "/",
				maxUploads: 2,
				more:       true,
				prefixes:   []string{"a/"},
				uploads:    []string{"a"},
			}, {
				name:       "Basic non-recursive with max uploads limit of 2 with non-existing mark",
				marker:     "`",
				delimiter:  "/",
				maxUploads: 2,
				more:       true,
				prefixes:   []string{"a/"},
				uploads:    []string{"a"},
			}, {
				name:       "Basic non-recursive with max uploads limit of 2 with existing mark",
				marker:     "aa",
				delimiter:  "/",
				maxUploads: 2,
				more:       true,
				prefixes:   []string{"b/"},
				uploads:    []string{"b"},
			}, {
				name:       "Basic non-recursive with max uploads limit of 2 with mark right before the end",
				marker:     "nm",
				delimiter:  "/",
				maxUploads: 2,
				uploads:    []string{"oo"},
			}, {
				name:       "Basic non-recursive with max uploads limit of 2 with last mark",
				marker:     "oo",
				delimiter:  "/",
				maxUploads: 2,
			}, {
				name:       "Basic non-recursive with max uploads limit of 2 past last mark",
				marker:     "ooa",
				delimiter:  "/",
				maxUploads: 2,
			}, {
				name:       "Basic non-recursive with max uploads limit of 1 ending in a prefix",
				marker:     "l",
				delimiter:  "/",
				maxUploads: 1,
				more:       true,
				prefixes:   []string{"m/"},
			}, {
				name:       "Prefix non-recursive",
				prefix:     "a/",
				delimiter:  "/",
				maxUploads: maxUploadsLimit,
				uploads:    []string{"xa", "xaa", "xb", "xbb", "xc"},
			}, {
				name:       "Prefix non-recursive with mark",
				prefix:     "a/",
				marker:     "xb",
				delimiter:  "/",
				maxUploads: maxUploadsLimit,
				uploads:    []string{"xbb", "xc"},
			}, {
				name:       "Prefix non-recursive with mark and max keys",
				prefix:     "a/",
				marker:     "xaa",
				delimiter:  "/",
				maxUploads: 2,
				more:       true,
				uploads:    []string{"xb", "xbb"},
			},
		} {
			errTag := fmt.Sprintf("%d. %+v", i, tt)

			result, err := layer.ListMultipartUploads(ctx, testBucket, tt.prefix, tt.marker, "", tt.delimiter, tt.maxUploads)
			require.NoError(t, err, errTag)
			assert.Equal(t, tt.more, result.IsTruncated, errTag)
			assert.Equal(t, tt.marker, result.KeyMarker, errTag)
			assert.Equal(t, tt.prefixes, result.CommonPrefixes, errTag)
			require.Equal(t, len(tt.uploads), len(result.Uploads), errTag)
			for i, uploadInfo := range result.Uploads {
				_, found := keys[uploadInfo.Object]
				if assert.True(t, found) {
					if tt.prefix != "" && strings.HasSuffix(tt.prefix, "/") {
						assert.Equal(t, tt.prefix+tt.uploads[i], uploadInfo.Object, errTag)
					} else {
						assert.Equal(t, tt.uploads[i], uploadInfo.Object, errTag)
					}
					assert.Equal(t, testBucket, uploadInfo.Bucket, errTag)
				}
			}
		}

		// A key can have several uploads, and a page must not end between them, because the next
		// page starts after the key.
		_, err = layer.NewMultipartUpload(ctx, testBucket, "c", minio.ObjectOptions{})
		require.NoError(t, err)

		// Paging must visit every upload and prefix once, whatever the page size.
		for maxUploads := 1; maxUploads <= 8; maxUploads++ {
			var paged []string
			for marker := ""; ; {
				result, err := layer.ListMultipartUploads(ctx, testBucket, "", marker, "", "/", maxUploads)
				require.NoError(t, err)
				for _, upload := range result.Uploads {
					paged = append(paged, upload.Object)
				}
				paged = append(paged, result.CommonPrefixes...)
				if !result.IsTruncated {
					break
				}
				require.NotEqual(t, marker, result.NextKeyMarker)
				marker = result.NextKeyMarker
			}
			slices.Sort(paged)
			assert.Equal(t, []string{
				"a", "a/", "aa", "b", "b/", "bb", "c", "c", "i", "i/", "ii", "j", "j/",
				"k", "kk", "l", "m/", "mm", "n/", "oo",
			}, paged, maxUploads)
		}

		// S3 pages inside a key when max-uploads is reached.
		cappedConfig := defaultS3CompatibilityConfig
		cappedConfig.MaxUploadsLimit = 1
		cappedLayer, err := miniogw.NewStorjGateway(cappedConfig).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)
		defer func() { require.NoError(t, cappedLayer.Shutdown(ctx)) }()

		for range 10 {
			_, err = layer.NewMultipartUpload(ctx, testBucket, "c", minio.ObjectOptions{})
			require.NoError(t, err)
		}
		var pagedIDs []string
		keyMarker, uploadIDMarker := "", ""
		for {
			result, err := cappedLayer.ListMultipartUploads(ctx, testBucket, "c", keyMarker, uploadIDMarker, "", 1)
			require.NoError(t, err)
			assert.LessOrEqual(t, len(result.Uploads), 1)
			for _, upload := range result.Uploads {
				pagedIDs = append(pagedIDs, upload.UploadID)
			}
			if !result.IsTruncated {
				break
			}
			assert.Equal(t, "c", result.NextKeyMarker)
			require.NotEmpty(t, result.NextUploadIDMarker)
			keyMarker, uploadIDMarker = result.NextKeyMarker, result.NextUploadIDMarker
		}
		assert.Len(t, slices.Compact(slices.Sorted(slices.Values(pagedIDs))), 12)
	})
}

// TestListMultipartUploadsUploadIDMarker checks that ListMultipartUploads continues a key's
// uploads after the upload ID marker before listing the keys after the key marker.
func TestListMultipartUploadsUploadIDMarker(t *testing.T) {
	t.Parallel()

	testplanet.Run(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 0, UplinkCount: 1,
		NonParallel: true,
		Reconfigure: testplanet.Reconfigure{
			Satellite: func(log *zap.Logger, index int, config *satellite.Config) {
				// The test creates several uploads of one key in quick succession.
				config.Metainfo.RateLimiter.Enabled = false
				config.Metainfo.UploadLimiter.Enabled = false
			},
		},
	}, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		project, err := planet.Uplinks[0].OpenProject(ctx, planet.Satellites[0])
		require.NoError(t, err)
		defer ctx.Check(project.Close)

		ctxWithProject := miniogw.WithCredentials(ctx, project, miniogw.CredentialsInfo{
			Access: planet.Uplinks[0].Access[planet.Satellites[0].ID()],
		})
		layer, err := miniogw.NewStorjGateway(defaultS3CompatibilityConfig).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)
		defer func() { require.NoError(t, layer.Shutdown(ctxWithProject)) }()

		_, err = project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		var uploadIDs []string
		for _, key := range []string{"a", "a", "a", "b", "c"} {
			uploadID, err := layer.NewMultipartUpload(ctxWithProject, testBucket, key, minio.ObjectOptions{})
			require.NoError(t, err)
			uploadIDs = append(uploadIDs, uploadID)
			// Uploads are ordered by creation time, which has microsecond precision.
			time.Sleep(time.Millisecond)
		}
		// The uploads of a key are ordered by creation time, not upload ID.
		a := uploadIDs[:3]

		list := func(prefix, keyMarker, uploadIDMarker string, maxUploads int) minio.ListMultipartsInfo {
			result, err := layer.ListMultipartUploads(ctxWithProject, testBucket, prefix, keyMarker, uploadIDMarker, "", maxUploads)
			require.NoError(t, err)
			return result
		}
		ids := func(result minio.ListMultipartsInfo) []string {
			var ids []string
			for _, upload := range result.Uploads {
				ids = append(ids, upload.UploadID)
			}
			return ids
		}

		// An upload ID marker without a key marker is ignored.
		result := list("", "", a[0], 10)
		require.Len(t, result.Uploads, 5)

		// The key marker's uploads after the upload ID marker come first, then the keys after the
		// key marker.
		result = list("", "a", a[0], 10)
		require.Equal(t, []string{a[1], a[2], uploadIDs[3], uploadIDs[4]}, ids(result))
		require.False(t, result.IsTruncated)

		result = list("", "a", a[2], 10)
		require.Equal(t, []string{uploadIDs[3], uploadIDs[4]}, ids(result))
		require.False(t, result.IsTruncated)

		// Paging one upload at a time visits every upload once.
		var paged []string
		keyMarker, uploadIDMarker := "a", a[0]
		for {
			result := list("", keyMarker, uploadIDMarker, 1)
			paged = append(paged, ids(result)...)
			if !result.IsTruncated {
				break
			}
			require.NotEqual(t, [2]string{keyMarker, uploadIDMarker}, [2]string{result.NextKeyMarker, result.NextUploadIDMarker})
			keyMarker, uploadIDMarker = result.NextKeyMarker, result.NextUploadIDMarker
		}
		require.Equal(t, []string{a[1], a[2], uploadIDs[3], uploadIDs[4]}, paged)

		// The same markers work with a slash-terminated prefix, which the listing's cursor is
		// relative to.
		var prefixedIDs []string
		for range 2 {
			uploadID, err := layer.NewMultipartUpload(ctxWithProject, testBucket, "p/a", minio.ObjectOptions{})
			require.NoError(t, err)
			prefixedIDs = append(prefixedIDs, uploadID)
			time.Sleep(time.Millisecond)
		}
		p := prefixedIDs
		result = list("p/", "p/a", p[0], 10)
		require.Equal(t, []string{p[1]}, ids(result))
		require.False(t, result.IsTruncated)

		// With a delimiter, the rest of the key marker's folder is skipped, including the other
		// uploads of the marker's key and the folder's common prefix.
		var folderIDs []string
		for _, key := range []string{"d/x", "d/x", "d/y", "e", "f/z"} {
			uploadID, err := layer.NewMultipartUpload(ctxWithProject, testBucket, key, minio.ObjectOptions{})
			require.NoError(t, err)
			folderIDs = append(folderIDs, uploadID)
			time.Sleep(time.Millisecond)
		}
		result, err = layer.ListMultipartUploads(ctxWithProject, testBucket, "", "d/x", folderIDs[0], "/", 10)
		require.NoError(t, err)
		require.Equal(t, []string{uploadIDs[3], uploadIDs[4], folderIDs[3]}, ids(result))
		require.Equal(t, []string{"f/", "p/"}, result.CommonPrefixes)
		require.False(t, result.IsTruncated)

		// A marker from another key's upload is refused.
		_, err = layer.ListMultipartUploads(ctxWithProject, testBucket, "", "a", uploadIDs[3], "", 10)
		require.ErrorAs(t, err, new(minio.InvalidArgument))
		require.Contains(t, err.Error(), "Invalid uploadId marker")

		// A malformed marker is refused.
		_, err = layer.ListMultipartUploads(ctxWithProject, testBucket, "", "a", "garbage", "", 10)
		require.ErrorAs(t, err, new(minio.InvalidArgument))
		require.Contains(t, err.Error(), "Invalid uploadId marker")
	})
}

// TestListMultipartUploadsPrefix checks that a prefix that doesn't end with a slash selects the
// keys it starts, that each key's uploads are ordered by creation time, and that the listing
// applies the exhaustive-listing guards.
func TestListMultipartUploadsPrefix(t *testing.T) {
	t.Parallel()

	testplanet.Run(t, testplanet.Config{
		SatelliteCount: 1, StorageNodeCount: 0, UplinkCount: 1,
		NonParallel: true,
		Reconfigure: testplanet.Reconfigure{
			Satellite: func(log *zap.Logger, index int, config *satellite.Config) {
				// The test creates several uploads in quick succession.
				config.Metainfo.RateLimiter.Enabled = false
				config.Metainfo.UploadLimiter.Enabled = false
			},
		},
	}, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		project, err := planet.Uplinks[0].OpenProject(ctx, planet.Satellites[0])
		require.NoError(t, err)
		defer ctx.Check(project.Close)

		ctxWithProject := miniogw.WithCredentials(ctx, project, miniogw.CredentialsInfo{
			Access: planet.Uplinks[0].Access[planet.Satellites[0].ID()],
		})
		layer, err := miniogw.NewStorjGateway(defaultS3CompatibilityConfig).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)
		defer func() { require.NoError(t, layer.Shutdown(ctxWithProject)) }()

		_, err = project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		uploadIDs := make(map[string][]string)
		for _, key := range []string{"foo", "foo", "foo/bar", "foobar", "foobar/baz", "foobaz", "qux"} {
			uploadID, err := layer.NewMultipartUpload(ctxWithProject, testBucket, key, minio.ObjectOptions{})
			require.NoError(t, err)
			uploadIDs[key] = append(uploadIDs[key], uploadID)
			time.Sleep(time.Millisecond)
		}
		// A key's uploads are ordered by creation time, not upload ID.
		foo := uploadIDs["foo"]

		list := func(prefix, delimiter, keyMarker, uploadIDMarker string, maxUploads int) minio.ListMultipartsInfo {
			result, err := layer.ListMultipartUploads(ctxWithProject, testBucket, prefix, keyMarker, uploadIDMarker, delimiter, maxUploads)
			require.NoError(t, err)
			return result
		}
		ids := func(result minio.ListMultipartsInfo) []string {
			var ids []string
			for _, upload := range result.Uploads {
				ids = append(ids, upload.Object+"\x00"+upload.UploadID)
			}
			return ids
		}

		// The prefix selects the keys it starts, like S3, not only the exact key.
		expected := []string{
			"foo\x00" + foo[0], "foo\x00" + foo[1],
			"foo/bar\x00" + uploadIDs["foo/bar"][0],
			"foobar\x00" + uploadIDs["foobar"][0],
			"foobar/baz\x00" + uploadIDs["foobar/baz"][0],
			"foobaz\x00" + uploadIDs["foobaz"][0],
		}
		result := list("foo", "", "", "", 100)
		require.Equal(t, expected, ids(result))
		require.False(t, result.IsTruncated)

		// A delimiter collapses the keys that have one after the prefix.
		result = list("foo", "/", "", "", 100)
		require.Equal(t, []string{
			"foo\x00" + foo[0],
			"foo\x00" + foo[1],
			"foobar\x00" + uploadIDs["foobar"][0],
			"foobaz\x00" + uploadIDs["foobaz"][0],
		}, ids(result))
		require.Equal(t, []string{"foo/", "foobar/"}, result.CommonPrefixes)
		require.False(t, result.IsTruncated)

		// Paging with a delimiter visits each upload and common prefix once; a common-prefix key
		// marker does not start the prefix's folder again.
		var uploadPages []string
		prefixPages := make(map[string]int)
		keyMarker, uploadIDMarker := "", ""
		for pages := 0; ; pages++ {
			require.Less(t, pages, 20, "paging did not terminate")
			result := list("foo", "/", keyMarker, uploadIDMarker, 1)
			for _, upload := range result.Uploads {
				uploadPages = append(uploadPages, upload.Object+"\x00"+upload.UploadID)
			}
			for _, prefix := range result.CommonPrefixes {
				prefixPages[prefix]++
			}
			require.LessOrEqual(t, len(result.Uploads)+len(result.CommonPrefixes), 1)
			if !result.IsTruncated {
				break
			}
			keyMarker, uploadIDMarker = result.NextKeyMarker, result.NextUploadIDMarker
		}
		require.Len(t, uploadPages, 4)
		require.Equal(t, map[string]int{"foo/": 1, "foobar/": 1}, prefixPages)

		// Paging visits every upload once, paging inside keys like S3.
		var paged []string
		keyMarker, uploadIDMarker = "", ""
		for {
			result := list("foo", "", keyMarker, uploadIDMarker, 1)
			paged = append(paged, ids(result)...)
			if !result.IsTruncated {
				break
			}
			require.NotEqual(t, [2]string{keyMarker, uploadIDMarker}, [2]string{result.NextKeyMarker, result.NextUploadIDMarker})
			keyMarker, uploadIDMarker = result.NextKeyMarker, result.NextUploadIDMarker
		}
		require.Equal(t, expected, paged)

		// The markers continue the key's uploads by creation time.
		result = list("foo", "", "foo", foo[0], 100)
		require.Equal(t, expected[1:], ids(result))
		require.False(t, result.IsTruncated)

		// A non-matching upload between the prefix's parent and the matches counts against the
		// exhaustive cap, and exceeding it answers the object listing's 501 instead of a partial
		// page.
		limited := defaultS3CompatibilityConfig
		limited.MaxKeysExhaustiveLimit = 3
		limitedLayer, err := miniogw.NewStorjGateway(limited).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)
		defer func() { require.NoError(t, limitedLayer.Shutdown(ctxWithProject)) }()

		_, err = limitedLayer.ListMultipartUploads(ctxWithProject, testBucket, "foo", "", "", "", 100)
		require.ErrorAs(t, err, new(minio.NotImplemented))
		require.Contains(t, err.Error(), "too many items")
	})
}

func TestNewMultipartUpload(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		bucket, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)
		require.Equal(t, bucket.Name, testBucket)

		listParts, err := layer.ListMultipartUploads(ctx, testBucket, "", "", "", "", 1)
		require.NoError(t, err)
		require.Empty(t, listParts.Uploads)

		_, err = layer.NewMultipartUpload(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		_, err = layer.NewMultipartUpload(ctx, testBucket, testFile2, minio.ObjectOptions{})
		require.NoError(t, err)

		listParts, err = layer.ListMultipartUploads(ctx, testBucket, "", "", "", "", 2)
		require.NoError(t, err)
		require.Len(t, listParts.Uploads, 2)
	})
}

func TestPutObjectWithOL(t *testing.T) {
	t.Parallel()

	runTestWithObjectLock(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		unversionedBucket := testrand.BucketName()
		require.NoError(t, layer.MakeBucketWithLocation(ctx, unversionedBucket, minio.BucketOptions{}))

		versionedBucketWithoutOL := testrand.BucketName()
		require.NoError(t, layer.MakeBucketWithLocation(ctx, versionedBucketWithoutOL, minio.BucketOptions{}))

		require.NoError(t, layer.SetBucketVersioning(ctx, versionedBucketWithoutOL, &versioning.Versioning{
			Status: versioning.Enabled,
		}))

		require.NoError(t, layer.MakeBucketWithLocation(ctx, testBucket, minio.BucketOptions{
			LockEnabled: true,
		}))

		retention := &lock.ObjectRetention{
			Mode: lock.RetCompliance,
			RetainUntilDate: lock.RetentionDate{
				Time: time.Now().Add(time.Hour),
			},
		}

		userDefined := map[string]string{}
		opts := minio.ObjectOptions{UserDefined: userDefined, Retention: retention}

		_, err := layer.PutObject(ctx, unversionedBucket, testFile, nil, opts)
		require.ErrorIs(t, err, minioErr(miniogw.ErrBucketObjectLockNotEnabled))

		_, err = layer.PutObject(ctx, versionedBucketWithoutOL, testFile, nil, opts)
		require.ErrorIs(t, err, minioErr(miniogw.ErrBucketObjectLockNotEnabled))

		_, err = layer.PutObject(ctx, testBucket, testFile, nil, opts)
		require.NoError(t, err)

		objRetention, err := layer.GetObjectRetention(ctx, testBucket, testFile, "")
		require.NoError(t, err)
		require.NotNil(t, objRetention)
		require.WithinDuration(t, retention.RetainUntilDate.Time, objRetention.RetainUntilDate.Time, time.Minute)
		require.Equal(t, retention.Mode, objRetention.Mode)
	})
}

func TestNewMultipartUploadWithOL(t *testing.T) {
	t.Parallel()

	runTestWithObjectLock(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		err := layer.MakeBucketWithLocation(ctx, testBucket, minio.BucketOptions{
			LockEnabled: true,
		})
		require.NoError(t, err)

		retention := &lock.ObjectRetention{
			Mode: lock.RetCompliance,
			RetainUntilDate: lock.RetentionDate{
				Time: time.Now().Add(time.Hour),
			},
		}

		legalHoldOn := lock.LegalHoldOn

		uploadID, err := layer.NewMultipartUpload(ctx, testBucket, testFile, minio.ObjectOptions{
			Retention: retention,
			LegalHold: &legalHoldOn,
		})
		require.NoError(t, err)

		// The upload ID carries the object lock settings, which listed upload IDs don't,
		// so the layer's upload ID check must still find the upload.
		part, err := layer.PutObjectPart(ctx, testBucket, testFile, uploadID, 1, newMinioPutObjReader(t), minio.ObjectOptions{})
		require.NoError(t, err)

		parts, err := layer.ListObjectParts(ctx, testBucket, testFile, uploadID, 0, 1000, minio.ObjectOptions{})
		require.NoError(t, err)
		require.Len(t, parts.Parts, 1)

		_, err = layer.CompleteMultipartUpload(ctx, testBucket, testFile, uploadID, []minio.CompletePart{{PartNumber: 1, ETag: part.ETag}}, minio.ObjectOptions{})
		require.NoError(t, err)

		objRetention, err := layer.GetObjectRetention(ctx, testBucket, testFile, "")
		require.NoError(t, err)
		require.NotNil(t, objRetention)
		require.WithinDuration(t, retention.RetainUntilDate.Time, objRetention.RetainUntilDate.Time, time.Minute)
		require.Equal(t, retention.Mode, objRetention.Mode)

		objLegalHold, err := layer.GetObjectLegalHold(ctx, testBucket, testFile, "")
		require.NoError(t, err)
		require.NotNil(t, objLegalHold)
		require.Equal(t, legalHoldOn, objLegalHold.Status)
	})
}

func TestStorageClassSupport(t *testing.T) {
	t.Parallel()

	const (
		apiPutObjectStorageClass          = "PutObject (storage class)"
		apiNewMultipartUploadStorageClass = "NewMultipartUpload (storage class)"
		apiCopyObjectStorageClass         = "CopyObject (storage class)"
	)

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		for _, class := range []string{
			storageclass.RRS,
			storageclass.STANDARD,
			storageclass.DMA,
		} {
			userDefined := map[string]string{xhttp.AmzStorageClass: class}
			opts := minio.ObjectOptions{UserDefined: userDefined}
			info := minio.ObjectInfo{UserDefined: userDefined}

			_, errPutObject := layer.PutObject(ctx, "test-a", "o", nil, opts)
			_, errNewMultipartUpload := layer.NewMultipartUpload(ctx, "test-a", "o", opts)
			_, errCopyObject := layer.CopyObject(ctx, "test-a", "so", "test-b", "do", info, minio.ObjectOptions{}, minio.ObjectOptions{})

			if class != storageclass.STANDARD {
				assert.ErrorIs(t, errPutObject, minio.NotImplemented{Message: apiPutObjectStorageClass})
				assert.ErrorIs(t, errNewMultipartUpload, minio.NotImplemented{Message: apiNewMultipartUploadStorageClass})
				assert.ErrorIs(t, errCopyObject, minio.NotImplemented{Message: apiCopyObjectStorageClass})
			} else {
				assert.NotErrorIs(t, errPutObject, minio.NotImplemented{Message: apiPutObjectStorageClass})
				assert.NotErrorIs(t, errNewMultipartUpload, minio.NotImplemented{Message: apiNewMultipartUploadStorageClass})
				assert.NotErrorIs(t, errCopyObject, minio.NotImplemented{Message: apiCopyObjectStorageClass})
			}
		}
	})
}

func TestPutObjectPart(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		bucket, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)
		require.Equal(t, bucket.Name, testBucket)

		listInfo, err := layer.ListMultipartUploads(ctx, testBucket, "", "", "", "", 1)
		require.NoError(t, err)
		require.Empty(t, listInfo.Uploads)

		uploadID, err := layer.NewMultipartUpload(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)

		totalPartsCount := 3
		for i := 1; i <= totalPartsCount; i++ {
			info, err := layer.PutObjectPart(ctx, testBucket, testFile, uploadID, i, newMinioPutObjReader(t), minio.ObjectOptions{})
			require.NoError(t, err)
			require.Equal(t, i, info.PartNumber)
		}

		listParts, err := layer.ListObjectParts(ctx, testBucket, testFile, uploadID, 0, totalPartsCount, minio.ObjectOptions{})
		require.NoError(t, err)
		require.Len(t, listParts.Parts, totalPartsCount)
		require.Equal(t, testBucket, listParts.Bucket)
		require.Equal(t, testFile, listParts.Object)
		require.Equal(t, uploadID, listParts.UploadID)

		require.Equal(t, listParts.Parts[0].PartNumber, 1)
		require.Equal(t, listParts.Parts[1].PartNumber, 2)
		require.Equal(t, listParts.Parts[2].PartNumber, 3)
	})
}

func TestPutObjectPartZeroBytesOnlyPart(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		bucket, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		uploadID, err := layer.NewMultipartUpload(ctx, bucket.Name, testFile, minio.ObjectOptions{})
		require.NoError(t, err)

		defer func() {
			if err = layer.AbortMultipartUpload(ctx, bucket.Name, testFile, uploadID, minio.ObjectOptions{}); err != nil {
				assert.ErrorIs(t, err, minio.InvalidUploadID{Bucket: bucket.Name, Object: testFile, UploadID: uploadID})
			}
		}()

		h, err := hash.NewDefaultReader(
			bytes.NewReader(make([]byte, 0)),
			0,
			"d41d8cd98f00b204e9800998ecf8427e",
			"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
			0)
		require.NoError(t, err)

		r := minio.NewPutObjReader(h)

		opts := minio.ObjectOptions{
			UserDefined: make(map[string]string),
		}

		part, err := layer.PutObjectPart(ctx, bucket.Name, testFile, uploadID, 1, r, opts)
		require.NoError(t, err)

		assert.Zero(t, part.Size)
		assert.Zero(t, part.ActualSize)

		parts := []minio.CompletePart{
			{
				PartNumber: part.PartNumber,
				ETag:       part.ETag,
			},
		}

		obj, err := layer.CompleteMultipartUpload(ctx, bucket.Name, testFile, uploadID, parts, opts)
		require.NoError(t, err)

		assert.Zero(t, obj.Size)

		downloaded, err := project.DownloadObject(ctx, obj.Bucket, obj.Name, nil)
		require.NoError(t, err)

		_, err = downloaded.Read(make([]byte, 1))
		assert.ErrorIs(t, err, io.EOF)

		assert.Zero(t, downloaded.Info().System.ContentLength)

		require.NoError(t, downloaded.Close())
	})
}

func TestPutObjectPartZeroBytesLastPart(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		bucket, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		uploadID, err := layer.NewMultipartUpload(ctx, bucket.Name, testFile, minio.ObjectOptions{})
		require.NoError(t, err)

		defer func() {
			if err = layer.AbortMultipartUpload(ctx, bucket.Name, testFile, uploadID, minio.ObjectOptions{}); err != nil {
				assert.ErrorIs(t, err, minio.InvalidUploadID{Bucket: bucket.Name, Object: testFile, UploadID: uploadID})
			}
		}()

		const (
			nonZeroContent          = "test"
			nonZeroContentLen       = int64(4)
			nonZeroContentMD5Hex    = "098f6bcd4621d373cade4e832627b4f6"
			nonZeroContentSHA256Hex = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
		)

		var parts []minio.CompletePart

		// Upload two non-zero parts:

		for i := range 2 {
			h, err := hash.NewDefaultReader(
				bytes.NewReader([]byte(nonZeroContent)),
				nonZeroContentLen,
				nonZeroContentMD5Hex,
				nonZeroContentSHA256Hex,
				nonZeroContentLen)
			require.NoError(t, err)

			r := minio.NewPutObjReader(h)

			opts := minio.ObjectOptions{
				UserDefined: make(map[string]string),
			}

			part, err := layer.PutObjectPart(ctx, bucket.Name, testFile, uploadID, i+1, r, opts)
			require.NoError(t, err)

			assert.Equal(t, nonZeroContentLen, part.Size)
			assert.Equal(t, nonZeroContentLen, part.ActualSize)

			parts = append(parts, minio.CompletePart{PartNumber: part.PartNumber, ETag: part.ETag})
		}

		// Upload one (last) zero-byte part:

		h, err := hash.NewDefaultReader(
			bytes.NewReader(make([]byte, 0)),
			0,
			"d41d8cd98f00b204e9800998ecf8427e",
			"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
			0)
		require.NoError(t, err)

		r := minio.NewPutObjReader(h)

		opts := minio.ObjectOptions{
			UserDefined: make(map[string]string),
		}

		part, err := layer.PutObjectPart(ctx, bucket.Name, testFile, uploadID, 3, r, opts)
		require.NoError(t, err)

		assert.Zero(t, part.Size)
		assert.Zero(t, part.ActualSize)

		parts = append(parts, minio.CompletePart{PartNumber: part.PartNumber, ETag: part.ETag})

		obj, err := layer.CompleteMultipartUpload(ctx, bucket.Name, testFile, uploadID, parts, opts)
		require.NoError(t, err)

		// The uplink library contains unresolved TODO for returning real
		// objects after committing.
		//
		// TODO(amwolff): enable this check after mentioned TODO is completed.
		//
		// assert.Equal(t, 2*nonZeroContentLen, obj.Size)

		// Verify state:

		downloaded, err := project.DownloadObject(ctx, obj.Bucket, obj.Name, nil)
		require.NoError(t, err)

		defer func() { require.NoError(t, downloaded.Close()) }()

		buf := new(bytes.Buffer)

		_, err = sync2.Copy(ctx, buf, downloaded)
		require.NoError(t, err)

		assert.Equal(t, nonZeroContent+nonZeroContent, buf.String())

		assert.Equal(t, 2*nonZeroContentLen, downloaded.Info().System.ContentLength)
	})
}

// TestPutObjectPartSegmentSize ensures that completing multipart upload after
// uploading parts of segment size will not return an error. This has happened
// before because of bad encryption/decryption of ETag in libuplink, so this
// test mainly assures it doesn't happen again.
//
// Related fix: https://review.dev.storj.tools/c/storj/uplink/+/5710
func TestPutObjectPartSegmentSize(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		bucket, err := project.CreateBucket(ctx, testrand.BucketName())
		require.NoError(t, err)

		object := testrand.Path()

		uploadID, err := layer.NewMultipartUpload(ctx, bucket.Name, object, minio.ObjectOptions{})
		require.NoError(t, err)

		defer func() {
			if err = layer.AbortMultipartUpload(ctx, bucket.Name, object, uploadID, minio.ObjectOptions{}); err != nil {
				assert.ErrorIs(t, err, minio.InvalidUploadID{Bucket: bucket.Name, Object: object, UploadID: uploadID})
			}
		}()

		var parts []minio.CompletePart

		for i, s := range []memory.Size{segmentSize, memory.KiB} { // 641 KiB file
			data := testrand.Bytes(s)

			h, err := hash.NewDefaultReader(bytes.NewReader(data), s.Int64(), md5Hex(data), sha256Hex(data), s.Int64())
			require.NoError(t, err)

			r := minio.NewPutObjReader(h)

			opts := minio.ObjectOptions{
				UserDefined: make(map[string]string),
			}

			part, err := layer.PutObjectPart(ctx, bucket.Name, object, uploadID, i+1, r, opts)
			require.NoError(t, err)

			parts = append(parts, minio.CompletePart{PartNumber: part.PartNumber, ETag: part.ETag})
		}

		opts := minio.ObjectOptions{
			UserDefined: make(map[string]string),
		}

		obj, err := layer.CompleteMultipartUpload(ctx, bucket.Name, object, uploadID, parts, opts)
		require.NoError(t, err)

		downloaded, err := project.DownloadObject(ctx, obj.Bucket, obj.Name, nil)
		require.NoError(t, err)

		defer func() { require.NoError(t, downloaded.Close()) }()

		buf := new(bytes.Buffer)

		_, err = sync2.Copy(ctx, buf, downloaded)
		require.NoError(t, err)

		expectedSize := segmentSize + memory.KiB

		assert.Equal(t, expectedSize, memory.Size(len(buf.Bytes())))
		assert.Equal(t, expectedSize, memory.Size(downloaded.Info().System.ContentLength))
	})
}

func TestListObjectParts(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Check the error when listing parts from a bucket with empty name
		parts, err := layer.ListObjectParts(ctx, "", "", "", 0, 1, minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNameInvalid{}, err)
		assert.Empty(t, parts)

		// Check the error when listing parts of an object with empty key
		parts, err = layer.ListObjectParts(ctx, testBucket, "", "", 0, 1, minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNameInvalid{Bucket: testBucket}, err)
		assert.Empty(t, parts)

		// Check the error when listing parts of a multipart upload is empty upload ID
		parts, err = layer.ListObjectParts(ctx, testBucket, testFile, "", 0, 1, minio.ObjectOptions{})
		assert.Equal(t, minio.InvalidUploadID{Bucket: testBucket, Object: testFile}, err)
		assert.Empty(t, parts)

		// TODO: This fails because InvalidUploadID is returned instead of BucketNotFound. Check if this is a bug.
		// Check the error when listing parts from non-existing bucket
		// parts, err = layer.ListObjectParts(ctx, TestBucket, TestFile, "uploadid", 0, 1, minio.ObjectOptions{})
		// assert.Equal(t, minio.BucketNotFound{Bucket: TestBucket}, err)
		// assert.Empty(t, parts)

		bucket, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)
		require.Equal(t, bucket.Name, testBucket)

		listInfo, err := layer.ListMultipartUploads(ctx, testBucket, "", "", "", "", 1)
		require.NoError(t, err)
		require.Empty(t, listInfo.Uploads)

		uploadID, err := layer.NewMultipartUpload(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)

		now := time.Now()
		totalPartsCount := 3
		minioReaders := make([]*minio.PutObjReader, 3)
		for i := range totalPartsCount {
			minioReaders[i] = newMinioPutObjReader(t)
			info, err := layer.PutObjectPart(ctx, testBucket, testFile, uploadID, i+1, minioReaders[i], minio.ObjectOptions{})
			require.NoError(t, err)
			assert.Equal(t, i+1, info.PartNumber)
			assert.Equal(t, minioReaders[i].Size(), info.Size)
			assert.Equal(t, minioReaders[i].ActualSize(), info.ActualSize)

			md5Str, err := minioReaders[i].MD5HexString()
			if assert.NoError(t, err) {
				assert.Equal(t, md5Str, info.ETag)
			}
		}

		listParts, err := layer.ListObjectParts(ctx, testBucket, testFile, uploadID, 0, totalPartsCount, minio.ObjectOptions{})
		require.NoError(t, err)
		require.Equal(t, testBucket, listParts.Bucket)
		require.Equal(t, testFile, listParts.Object)
		require.Equal(t, uploadID, listParts.UploadID)
		require.Len(t, listParts.Parts, totalPartsCount)
		for i := range totalPartsCount {
			assert.Equal(t, i+1, listParts.Parts[i].PartNumber)
			assert.Equal(t, minioReaders[i].Size(), listParts.Parts[i].Size)
			assert.Equal(t, minioReaders[i].ActualSize(), listParts.Parts[i].ActualSize)
			assert.WithinDuration(t, now, listParts.Parts[i].LastModified, 5*time.Second)

			md5Str, err := minioReaders[i].MD5HexString()
			if assert.NoError(t, err) {
				assert.Equal(t, md5Str, listParts.Parts[i].ETag)
			}
		}

		// try batch of two
		listParts, err = layer.ListObjectParts(ctx, testBucket, testFile, uploadID, 0, 2, minio.ObjectOptions{})
		require.NoError(t, err)
		require.Equal(t, testBucket, listParts.Bucket)
		require.Equal(t, testFile, listParts.Object)
		require.Equal(t, uploadID, listParts.UploadID)
		require.Equal(t, 0, listParts.PartNumberMarker)
		require.Equal(t, 0+2, listParts.NextPartNumberMarker)
		require.Len(t, listParts.Parts, 2)
		for i := range 2 {
			assert.Equal(t, i+1, listParts.Parts[i].PartNumber)
			assert.Equal(t, minioReaders[i].Size(), listParts.Parts[i].Size)
			assert.Equal(t, minioReaders[i].ActualSize(), listParts.Parts[i].ActualSize)
			assert.WithinDuration(t, now, listParts.Parts[i].LastModified, 5*time.Second)

			md5Str, err := minioReaders[i].MD5HexString()
			if assert.NoError(t, err) {
				assert.Equal(t, md5Str, listParts.Parts[i].ETag)
			}
		}

		// try batch of remaining
		listParts, err = layer.ListObjectParts(ctx, testBucket, testFile, uploadID, 2, 1000, minio.ObjectOptions{})
		require.NoError(t, err)
		require.Equal(t, testBucket, listParts.Bucket)
		require.Equal(t, testFile, listParts.Object)
		require.Equal(t, uploadID, listParts.UploadID)
		require.Equal(t, 2, listParts.PartNumberMarker)
		require.Equal(t, totalPartsCount, listParts.NextPartNumberMarker)
		require.Len(t, listParts.Parts, totalPartsCount-2)
		for i := 0; i < totalPartsCount-2; i++ {
			assert.Equal(t, i+1+2, listParts.Parts[i].PartNumber)
			assert.Equal(t, minioReaders[i].Size(), listParts.Parts[i].Size)
			assert.Equal(t, minioReaders[i].ActualSize(), listParts.Parts[i].ActualSize)
			assert.WithinDuration(t, now, listParts.Parts[i].LastModified, 5*time.Second)

			md5Str, err := minioReaders[i].MD5HexString()
			if assert.NoError(t, err) {
				assert.Equal(t, md5Str, listParts.Parts[i].ETag)
			}
		}

		// max-parts=0 returns no parts
		listParts, err = layer.ListObjectParts(ctx, testBucket, testFile, uploadID, 1, 0, minio.ObjectOptions{})
		require.NoError(t, err)
		require.Equal(t, 0, listParts.MaxParts)
		require.Empty(t, listParts.Parts)
		require.Equal(t, 1, listParts.PartNumberMarker)
		require.Equal(t, 1, listParts.NextPartNumberMarker)
		require.True(t, listParts.IsTruncated)
	})
}

func TestAbortMultipartUpload(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// invalid upload
		err := layer.AbortMultipartUpload(ctx, testBucket, testFile, "uploadID", minio.ObjectOptions{})
		require.Error(t, err)

		bucket, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)
		require.Equal(t, bucket.Name, testBucket)

		uploadID, err := layer.NewMultipartUpload(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)

		err = layer.AbortMultipartUpload(ctx, testBucket, testFile, uploadID, minio.ObjectOptions{})
		require.NoError(t, err)

		// already aborted
		err = layer.AbortMultipartUpload(ctx, testBucket, testFile, uploadID, minio.ObjectOptions{})
		require.ErrorIs(t, err, minio.InvalidUploadID{Bucket: testBucket, Object: testFile, UploadID: uploadID})
	})
}

func TestMultipartUploadIDOtherKey(t *testing.T) {
	t.Parallel()

	// The upload ID carries the encrypted key, so the check must also hold with encrypted keys.
	for _, pathCipher := range []storj.CipherSuite{storj.EncNull, storj.EncAESGCM} {
		t.Run(pathCipher.String(), func(t *testing.T) {
			t.Parallel()
			testMultipartUploadIDOtherKey(t, pathCipher)
		})
	}
}

func testMultipartUploadIDOtherKey(t *testing.T, pathCipher storj.CipherSuite) {
	runTestWithPathCipher(t, pathCipher, false, false, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		otherBucket := testBucket + "-other"
		for _, name := range []string{testBucket, otherBucket} {
			_, err := project.CreateBucket(ctx, name)
			require.NoError(t, err)
		}

		_, err := createFile(ctx, project, testBucket, "src", []byte("test"), nil)
		require.NoError(t, err)

		for _, key := range []string{testFile, "dir/"} {
			uploadID, err := layer.NewMultipartUpload(ctx, testBucket, key, minio.ObjectOptions{})
			require.NoError(t, err)

			part, err := layer.PutObjectPart(ctx, testBucket, key, uploadID, 1, newMinioPutObjReader(t), minio.ObjectOptions{})
			require.NoError(t, err)
			completeParts := []minio.CompletePart{{PartNumber: 1, ETag: part.ETag}}

			for _, other := range []struct{ bucket, key string }{
				{testBucket, testFile2},
				{testBucket, key + "x"},
				{otherBucket, key},
			} {
				invalid := minio.InvalidUploadID{Bucket: other.bucket, Object: other.key, UploadID: uploadID}

				_, err = layer.PutObjectPart(ctx, other.bucket, other.key, uploadID, 2, newMinioPutObjReader(t), minio.ObjectOptions{})
				require.ErrorIs(t, err, invalid)

				_, err = layer.CopyObjectPart(ctx, testBucket, "src", other.bucket, other.key, uploadID, 3, 0, 4, minio.ObjectInfo{}, minio.ObjectOptions{}, minio.ObjectOptions{})
				require.ErrorIs(t, err, invalid)

				_, err = layer.ListObjectParts(ctx, other.bucket, other.key, uploadID, 0, 1000, minio.ObjectOptions{})
				require.ErrorIs(t, err, invalid)

				err = layer.AbortMultipartUpload(ctx, other.bucket, other.key, uploadID, minio.ObjectOptions{})
				require.ErrorIs(t, err, invalid)

				_, err = layer.CompleteMultipartUpload(ctx, other.bucket, other.key, uploadID, completeParts, minio.ObjectOptions{})
				require.ErrorIs(t, err, invalid)
			}

			// the upload is untouched
			parts, err := layer.ListObjectParts(ctx, testBucket, key, uploadID, 0, 1000, minio.ObjectOptions{})
			require.NoError(t, err)
			require.Len(t, parts.Parts, 1)

			// listed upload IDs are accepted too
			uploads, err := layer.ListMultipartUploads(ctx, testBucket, key, "", "", "", 1000)
			require.NoError(t, err)
			var listedID string
			for _, upload := range uploads.Uploads {
				if upload.Object == key {
					listedID = upload.UploadID
				}
			}
			require.NotEmpty(t, listedID)
			parts, err = layer.ListObjectParts(ctx, testBucket, key, listedID, 0, 1000, minio.ObjectOptions{})
			require.NoError(t, err)
			require.Len(t, parts.Parts, 1)

			require.NoError(t, layer.AbortMultipartUpload(ctx, testBucket, key, uploadID, minio.ObjectOptions{}))
		}
	})
}

func TestCompleteMultipartUpload(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		_, err := layer.CompleteMultipartUpload(ctx, "bucket", "object", "invalid-upload", nil, minio.ObjectOptions{})
		require.Error(t, err)

		bucket, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)
		require.Equal(t, bucket.Name, testBucket)

		listInfo, err := layer.ListMultipartUploads(ctx, testBucket, "", "", "", "", 1)
		require.NoError(t, err)
		require.Empty(t, listInfo.Uploads)

		metadata := map[string]string{
			"content-type":         "text/plain",
			xhttp.AmzObjectTagging: "key1=value1&key2=value2",
		}

		uploadID, err := layer.NewMultipartUpload(ctx, testBucket, testFile, minio.ObjectOptions{UserDefined: metadata})
		require.NoError(t, err)

		totalPartsCount := 3
		completeParts := make([]minio.CompletePart, 0, totalPartsCount)
		for i := 1; i <= totalPartsCount; i++ {
			info, err := layer.PutObjectPart(ctx, testBucket, testFile, uploadID, i, newMinioPutObjReader(t), minio.ObjectOptions{})
			require.NoError(t, err)
			require.Equal(t, i, info.PartNumber)
			completeParts = append(completeParts, minio.CompletePart{
				ETag:       info.ETag,
				PartNumber: i,
			})
		}

		expectedMetadata := map[string]string{
			"content-type": "text/plain",
			"s3:tags":      "key1=value1&key2=value2",
		}

		completeInfo, err := layer.CompleteMultipartUpload(ctx, testBucket, testFile, uploadID, completeParts, minio.ObjectOptions{})
		require.NoError(t, err)

		obj, err := layer.GetObjectInfo(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		require.Equal(t, testBucket, obj.Bucket)
		require.Equal(t, testFile, obj.Name)

		require.Equal(t, completeInfo.ETag, obj.ETag)
		require.Equal(t, expectedMetadata, obj.UserDefined)

		_, err = layer.CompleteMultipartUpload(ctx, testBucket, testFile, uploadID, completeParts, minio.ObjectOptions{})
		require.ErrorIs(t, err, minio.InvalidUploadID{Bucket: testBucket, Object: testFile, UploadID: uploadID})
	})
}

func TestCompleteMultipartUploadPartNumberETagChecks(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		for _, tt := range [...]struct {
			name                string
			expectedPartNumbers []int
			receivedPartNumbers []int
			receivedETags       []string
			err                 error
		}{
			{
				name:                "ok",
				expectedPartNumbers: []int{1, 2},
				receivedPartNumbers: []int{1, 2},
				receivedETags:       []string{"098f6bcd4621d373cade4e832627b4f6", "098f6bcd4621d373cade4e832627b4f6"},
				err:                 nil,
			},
			{
				name:                "more expected than received parts I",
				expectedPartNumbers: []int{1, 2},
				receivedPartNumbers: []int{1},
				receivedETags:       []string{"098f6bcd4621d373cade4e832627b4f6"},
				err:                 minio.InvalidPart{PartNumber: 2, ExpETag: "098f6bcd4621d373cade4e832627b4f6", GotETag: ""},
			},
			{
				name:                "more expected than received parts II",
				expectedPartNumbers: []int{1},
				receivedPartNumbers: nil,
				receivedETags:       nil,
				err:                 minio.InvalidPart{PartNumber: 1, ExpETag: "098f6bcd4621d373cade4e832627b4f6", GotETag: ""},
			},
			{
				name:                "invalid part number",
				expectedPartNumbers: []int{1, 2},
				receivedPartNumbers: []int{8, 9},
				receivedETags:       []string{"098f6bcd4621d373cade4e832627b4f6", "098f6bcd4621d373cade4e832627b4f6"},
				err:                 minio.InvalidPart{PartNumber: 8, ExpETag: "", GotETag: "098f6bcd4621d373cade4e832627b4f6"},
			},
			{
				name:                "invalid etag",
				expectedPartNumbers: []int{1, 2, 3, 4, 5},
				receivedPartNumbers: []int{1, 2, 3, 4, 5},
				receivedETags:       []string{"shine", "on", "you", "crazy", "etag"},
				err:                 minio.InvalidPart{PartNumber: 1, ExpETag: "098f6bcd4621d373cade4e832627b4f6", GotETag: "shine"},
			},
			{
				name:                "more received than expected parts I",
				expectedPartNumbers: []int{1},
				receivedPartNumbers: []int{1, 2},
				receivedETags:       []string{"098f6bcd4621d373cade4e832627b4f6", "098f6bcd4621d373cade4e832627b4f6"},
				err:                 minio.InvalidPart{PartNumber: 2, ExpETag: "", GotETag: "098f6bcd4621d373cade4e832627b4f6"},
			},
			{
				name:                "more received than expected parts II",
				expectedPartNumbers: []int{},
				receivedPartNumbers: []int{1},
				receivedETags:       []string{"098f6bcd4621d373cade4e832627b4f6"},
				err:                 minio.InvalidPart{PartNumber: 1, ExpETag: "", GotETag: "098f6bcd4621d373cade4e832627b4f6"},
			},
			{
				name:                "all over the place I",
				expectedPartNumbers: []int{1, 2},
				receivedPartNumbers: []int{3, 4, 99},
				receivedETags:       []string{"acerola", "apple", "apricots", "avocado"},
				err:                 minio.InvalidPart{PartNumber: 3, ExpETag: "", GotETag: "acerola"},
			},
			{
				name:                "all over the place II",
				expectedPartNumbers: []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11},
				receivedPartNumbers: []int{1, 2, 9000},
				receivedETags:       []string{"", "", "3"},
				err:                 minio.InvalidPart{PartNumber: 1, ExpETag: "098f6bcd4621d373cade4e832627b4f6", GotETag: ""},
			},
			{
				name:                "all over the place III",
				expectedPartNumbers: []int{9000, 2, 1},
				receivedPartNumbers: []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11},
				receivedETags:       []string{"098f6bcd4621d373cade4e832627b4f6", "2", ""},
				err:                 minio.InvalidPart{PartNumber: 2, ExpETag: "098f6bcd4621d373cade4e832627b4f6", GotETag: "2"},
			},
		} {
			bucket, err := project.CreateBucket(ctx, testrand.BucketName())
			require.NoError(t, err, tt.name)
			object := testrand.Path()
			uploadID, err := layer.NewMultipartUpload(ctx, bucket.Name, object, minio.ObjectOptions{})
			require.NoError(t, err, tt.name)
			defer func(name string) { //nolint:gocritic
				if err = layer.AbortMultipartUpload(ctx, bucket.Name, object, uploadID, minio.ObjectOptions{}); err != nil {
					assert.ErrorIs(t, err, minio.InvalidUploadID{Bucket: bucket.Name, Object: object, UploadID: uploadID}, name)
				}
			}(tt.name)

			for _, n := range tt.expectedPartNumbers {
				_, err = layer.PutObjectPart(ctx, bucket.Name, object, uploadID, n, newMinioPutObjReader(t), minio.ObjectOptions{})
				require.NoError(t, err, tt.name)
			}

			var uploadedParts []minio.CompletePart
			for i, n := range tt.receivedPartNumbers {
				p := minio.CompletePart{
					PartNumber: n,
				}
				if len(tt.receivedETags) > i {
					p.ETag = tt.receivedETags[i]
				}
				uploadedParts = append(uploadedParts, p)
			}

			_, err = layer.CompleteMultipartUpload(ctx, bucket.Name, object, uploadID, uploadedParts, minio.ObjectOptions{})
			if tt.err != nil {
				assert.ErrorIs(t, err, tt.err, tt.name)
			} else {
				require.NoError(t, err, tt.name)
			}
		}
	})
}

func TestCompleteMultipartUploadSizeCheck(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, _ minio.ObjectLayer, project *uplink.Project) {
		// Reconfigure the layer so we can hit MinPartSize limit.
		c := miniogw.S3CompatibilityConfig{MinPartSize: 50 * memory.KiB.Int64()}
		l, err := miniogw.NewStorjGateway(c).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)

		defer func() { require.NoError(t, l.Shutdown(ctx)) }()

		for _, tt := range [...]struct {
			name  string
			sizes []memory.Size
			err   error
		}{
			{
				name:  "all parts meet or are above the size threshold",
				sizes: []memory.Size{50 * memory.KiB, 51 * memory.KiB, 52 * memory.KiB},
				err:   nil,
			},
			{
				name:  "the last part is below the size threshold",
				sizes: []memory.Size{51 * memory.KiB, 52 * memory.KiB, 1 * memory.KiB},
				err:   nil,
			},
			{
				name:  "the middle part is below the size threshold",
				sizes: []memory.Size{51 * memory.KiB, 0 * memory.KiB, 53 * memory.KiB},
				// In tests, we rewrite this 0 KiB part with a part of size 7
				// (still under the threshold) and the following ETag.
				err: minio.PartTooSmall{PartNumber: 2, PartSize: 7, PartETag: "d69b751558e2033dd8e63fa124676d5a"},
			},
			{
				name:  "only one part and meets the size threshold",
				sizes: []memory.Size{50 * memory.KiB},
				err:   nil,
			},
			{
				name:  "only one part and is above the size threshold",
				sizes: []memory.Size{1123 * memory.KiB},
				err:   nil,
			},
			{
				name:  "only one part and is below the size threshold",
				sizes: []memory.Size{25 * memory.KiB},
				err:   nil,
			},
		} {
			bucket, err := project.CreateBucket(ctx, testrand.BucketName())
			require.NoError(t, err, tt.name)
			object := testrand.Path()
			uploadID, err := l.NewMultipartUpload(ctx, bucket.Name, object, minio.ObjectOptions{})
			require.NoError(t, err, tt.name)
			defer func(name string) { //nolint:gocritic
				if err = l.AbortMultipartUpload(ctx, bucket.Name, object, uploadID, minio.ObjectOptions{}); err != nil {
					assert.ErrorIs(t, err, minio.InvalidUploadID{Bucket: bucket.Name, Object: object, UploadID: uploadID}, name)
				}
			}(tt.name)

			var uploadedParts []minio.CompletePart
			for i, n := range tt.sizes {
				var b []byte
				if n == 0 {
					b = []byte("3.14159")
				} else {
					b = testrand.Bytes(n)
				}
				h, err := hash.NewDefaultReader(bytes.NewReader(b), int64(len(b)), md5Hex(b), sha256Hex(b), int64(len(b)))
				require.NoError(t, err, tt.name)
				r := minio.NewPutObjReader(h)
				p, err := l.PutObjectPart(ctx, bucket.Name, object, uploadID, i+1, r, minio.ObjectOptions{})
				require.NoError(t, err, tt.name)
				uploadedParts = append(uploadedParts, minio.CompletePart{PartNumber: p.PartNumber, ETag: p.ETag})
			}

			_, err = l.CompleteMultipartUpload(ctx, bucket.Name, object, uploadID, uploadedParts, minio.ObjectOptions{})
			if tt.err != nil {
				assert.ErrorIs(t, err, tt.err, tt.name)
			} else {
				require.NoError(t, err, tt.name)
			}
		}
	})
}

func TestDeleteObjectWithNoReadOrListPermission(t *testing.T) {
	t.Parallel()

	testplanet.Run(t, testplanet.Config{
		SatelliteCount: 1,
		UplinkCount:    1,
		NonParallel:    true, // we control parallelism ourselves in this test
		Reconfigure: testplanet.Reconfigure{
			Uplink: func(log *zap.Logger, index int, config *testplanet.UplinkConfig) {
				config.DefaultPathCipher = storj.EncNull
			},
		},
	}, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		project, err := planet.Uplinks[0].OpenProject(ctx, planet.Satellites[0])
		require.NoError(t, err)
		defer ctx.Check(project.Close)

		access := planet.Uplinks[0].Access[planet.Satellites[0].ID()]

		// Create the bucket using the Uplink API
		testBucketInfo, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		// Create the object using the Uplink API
		_, err = createFile(ctx, project, testBucketInfo.Name, testFile, nil, nil)
		require.NoError(t, err)

		// Restrict the access grant to deletes only
		restrictedAccess, err := access.Share(uplink.Permission{AllowDelete: true})
		require.NoError(t, err)

		projectWithRestrictedAccess, err := uplink.OpenProject(ctx, restrictedAccess)
		require.NoError(t, err)

		defer func() { require.NoError(t, projectWithRestrictedAccess.Close()) }()

		// Establish new context with *uplink.Project for the gateway to pick up.
		ctxWithProject := miniogw.WithCredentials(ctx, projectWithRestrictedAccess, miniogw.CredentialsInfo{})

		layer, err := miniogw.NewStorjGateway(defaultS3CompatibilityConfig).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)

		defer func() { require.NoError(t, layer.Shutdown(ctxWithProject)) }()

		// Delete the object info using the Minio API
		deleted, err := layer.DeleteObject(ctxWithProject, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)

		require.Equal(t, testBucket, deleted.Bucket)
		require.Empty(t, deleted.Name)

		// Check that the object is deleted using the Uplink API
		_, err = project.StatObject(ctx, testBucketInfo.Name, testFile)
		require.ErrorIs(t, err, uplink.ErrObjectNotFound)
	})
}

// TODO(artur): TestPutObjectTags should check all PutObjectTags's return
// values.
func TestPutObjectTags(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Check the error when putting object tags from a bucket with empty name
		_, err := layer.PutObjectTags(ctx, "", "", "key1=value1", minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNameInvalid{}, err)

		// Check the error when putting object tags with a non-existent bucket
		_, err = layer.PutObjectTags(ctx, testBucket, testFile, "key1=value1", minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)

		// Create the bucket using the Uplink API
		testBucketInfo, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		// Check the error when putting object tags for an object with empty name
		_, err = layer.PutObjectTags(ctx, testBucket, "", "key1=value1", minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNameInvalid{Bucket: testBucket}, err)

		// Check the error when putting object tags with a non-existing object
		_, err = layer.PutObjectTags(ctx, testBucket, testFile, "key1=value1", minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNotFound{Bucket: testBucket, Object: testFile}, err)

		// These are the object tags we want to put
		objectTags := "key3=value3&key4=value4"

		// This is the tag map expected from GetObjectTags
		expectedObjectTags := map[string]string{
			"key3": "value3",
			"key4": "value4",
		}

		// Create the object using the Uplink API
		_, err = createFile(ctx, project, testBucketInfo.Name, testFile, []byte("test"), nil)
		require.NoError(t, err)

		_, err = layer.PutObjectTags(ctx, testBucket, testFile, objectTags, minio.ObjectOptions{})
		require.NoError(t, err)

		ts, err := layer.GetObjectTags(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Equal(t, expectedObjectTags, ts.ToMap())

		// Test that sending an empty tag set is effectively the same as deleting them
		_, err = layer.PutObjectTags(ctx, testBucket, testFile, "", minio.ObjectOptions{})
		require.NoError(t, err)

		ts, err = layer.GetObjectTags(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Empty(t, ts.ToMap())
	})
}

func TestGetObjectTags(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Check the error when getting object tags from a bucket with empty name
		_, err := layer.GetObjectTags(ctx, "", "", minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNameInvalid{}, err)

		// Check the error when getting object tags with a non-existent bucket
		_, err = layer.GetObjectTags(ctx, testBucket, testFile, minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)

		// Create the bucket using the Uplink API
		testBucketInfo, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		// Check the error when getting object tags for an object with empty name
		_, err = layer.GetObjectTags(ctx, testBucket, "", minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNameInvalid{Bucket: testBucket}, err)

		// Check the error when getting object tags with a non-existent object
		_, err = layer.GetObjectTags(ctx, testBucket, testFile, minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNotFound{Bucket: testBucket, Object: testFile}, err)

		// This is the custom metadata for the object.
		metadata := map[string]string{
			"content-type": "text/plain",
			"s3:tags":      "key1=value1&key2=value2",
		}

		// These are the expected object tags from that metadata.
		expected := map[string]string{
			"key1": "value1",
			"key2": "value2",
		}

		// Create the object using the Uplink API
		_, err = createFile(ctx, project, testBucketInfo.Name, testFile, []byte("test"), metadata)
		require.NoError(t, err)

		ts, err := layer.GetObjectTags(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Equal(t, expected, ts.ToMap())

		metadataNoObjectTags := map[string]string{
			"content-type": "text/plain",
		}

		_, err = createFile(ctx, project, testBucketInfo.Name, testFile, []byte("test"), metadataNoObjectTags)
		require.NoError(t, err)

		ts, err = layer.GetObjectTags(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Empty(t, ts.ToMap())

		metadataEmptyObjectTags := map[string]string{
			"content-type": "text/plain",
			"s3:tags":      "",
		}

		_, err = createFile(ctx, project, testBucketInfo.Name, testFile, []byte("test"), metadataEmptyObjectTags)
		require.NoError(t, err)

		ts, err = layer.GetObjectTags(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Empty(t, ts.ToMap())
	})
}

// TODO(artur): TestDeleteObjectTags should check all DeleteObjectTags's return
// values.
func TestDeleteObjectTags(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		// Check the error when deleting object tags from a bucket with empty name
		_, err := layer.DeleteObjectTags(ctx, "", "", minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNameInvalid{}, err)

		// Check the error when deleting object tags with a non-existent bucket
		_, err = layer.DeleteObjectTags(ctx, testBucket, testFile, minio.ObjectOptions{})
		assert.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)

		// Create the bucket using the Uplink API
		testBucketInfo, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		// Check the error when deleting object tags for an object with empty name
		_, err = layer.DeleteObjectTags(ctx, testBucket, "", minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNameInvalid{Bucket: testBucket}, err)

		// Check the error when deleting object tags for a non-existing object
		_, err = layer.DeleteObjectTags(ctx, testBucket, testFile, minio.ObjectOptions{})
		assert.Equal(t, minio.ObjectNotFound{Bucket: testBucket, Object: testFile}, err)

		metadata := map[string]string{
			"s3:tags": "key5=value5&key6=value6",
		}

		// Create the object using the Uplink API
		_, err = createFile(ctx, project, testBucketInfo.Name, testFile, []byte("test"), metadata)
		require.NoError(t, err)

		_, err = layer.DeleteObjectTags(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)

		ts, err := layer.GetObjectTags(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		assert.Empty(t, ts.ToMap())
	})
}

func TestObjectNameTooLong(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, _ *uplink.Project) {
		bucket := testrand.BucketName()
		object := string(testrand.Bytes(memory.KiB + 1))

		_, err := layer.PutObject(ctx, bucket, object, nil, minio.ObjectOptions{})
		require.ErrorIs(t, err, minio.ObjectNameTooLong{Bucket: bucket, Object: object})

		object = string(testrand.Bytes(10 * memory.KiB))

		_, err = layer.NewMultipartUpload(ctx, bucket, object, minio.ObjectOptions{})
		require.ErrorIs(t, err, minio.ObjectNameTooLong{Bucket: bucket, Object: object})

		object = string(testrand.Bytes(memory.MiB))

		_, err = layer.CopyObject(ctx, "", "", bucket, object, minio.ObjectInfo{}, minio.ObjectOptions{}, minio.ObjectOptions{})
		require.ErrorIs(t, err, minio.ObjectNameTooLong{Bucket: bucket, Object: object})
	})
}

func TestBucketNameInvalid(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		for _, bucket := range []string{
			"",
			"test.",
			"-test",
			"test-",
			"!test",
			"test\\",
			"test%",
			"Test",
			"a",
			".",
			"1.1.1.1",
			string(testrand.Bytes(memory.KiB + 1)),
		} {
			require.ErrorIs(t, layer.MakeBucketWithLocation(ctx, bucket, minio.BucketOptions{}),
				minio.BucketNameInvalid{Bucket: bucket}, bucket,
				bucket)

			require.ErrorIs(t, layer.DeleteBucket(ctx, bucket, false),
				minio.BucketNameInvalid{Bucket: bucket},
				bucket)

			_, err := layer.ListObjects(ctx, bucket, "", "", "", 1000)
			require.ErrorIs(t, err, minio.BucketNameInvalid{Bucket: bucket}, bucket)

			_, err = layer.ListObjectsV2(ctx, bucket, "", "", "", 1000, false, "")
			require.ErrorIs(t, err, minio.BucketNameInvalid{Bucket: bucket}, bucket)

			_, err = layer.GetObjectNInfo(ctx, bucket, "test", nil, nil, 0, minio.ObjectOptions{})
			require.ErrorIs(t, err, minio.BucketNameInvalid{Bucket: bucket}, bucket)

			_, err = layer.GetObjectInfo(ctx, bucket, "test", minio.ObjectOptions{})
			require.ErrorIs(t, err, minio.BucketNameInvalid{Bucket: bucket}, bucket)

			_, err = layer.PutObject(ctx, bucket, "test", nil, minio.ObjectOptions{})
			require.ErrorIs(t, err, minio.BucketNameInvalid{Bucket: bucket}, bucket)

			_, err = layer.CopyObject(ctx, bucket, "test", "test", "test", minio.ObjectInfo{}, minio.ObjectOptions{}, minio.ObjectOptions{})
			require.ErrorIs(t, err, minio.BucketNameInvalid{Bucket: bucket}, bucket)

			_, err = layer.CopyObject(ctx, "test", "test", bucket, "test", minio.ObjectInfo{}, minio.ObjectOptions{}, minio.ObjectOptions{})
			require.ErrorIs(t, err, minio.BucketNameInvalid{Bucket: bucket}, bucket)

			_, err = layer.DeleteObject(ctx, bucket, "test", minio.ObjectOptions{})
			require.ErrorIs(t, err, minio.BucketNameInvalid{Bucket: bucket}, bucket)

			_, err = layer.PutObjectTags(ctx, bucket, "test", "", minio.ObjectOptions{})
			require.ErrorIs(t, err, minio.BucketNameInvalid{Bucket: bucket}, bucket)

			_, err = layer.GetObjectTags(ctx, bucket, "test", minio.ObjectOptions{})
			require.ErrorIs(t, err, minio.BucketNameInvalid{Bucket: bucket}, bucket)

			_, err = layer.DeleteObjectTags(ctx, bucket, "test", minio.ObjectOptions{})
			require.ErrorIs(t, err, minio.BucketNameInvalid{Bucket: bucket}, bucket)

			_, err = layer.ListMultipartUploads(ctx, bucket, "", "", "", "", 1000)
			require.ErrorIs(t, err, minio.BucketNameInvalid{Bucket: bucket}, bucket)

			_, err = layer.NewMultipartUpload(ctx, bucket, "test", minio.ObjectOptions{})
			require.ErrorIs(t, err, minio.BucketNameInvalid{Bucket: bucket}, bucket)

			_, err = layer.ListObjectParts(ctx, bucket, "test", "", 0, 1000, minio.ObjectOptions{})
			require.ErrorIs(t, err, minio.BucketNameInvalid{Bucket: bucket}, bucket)

			require.ErrorIs(t, layer.AbortMultipartUpload(ctx, bucket, "test", "", minio.ObjectOptions{}),
				minio.BucketNameInvalid{Bucket: bucket},
				bucket)

			_, err = layer.CompleteMultipartUpload(ctx, bucket, "test", "", []minio.CompletePart{}, minio.ObjectOptions{})
			require.ErrorIs(t, err, minio.BucketNameInvalid{Bucket: bucket}, bucket)
		}
	})
}

func TestObjectTTL(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		bucket := testrand.BucketName()

		_, err := project.CreateBucket(ctx, bucket)
		require.NoError(t, err)

		for _, tt := range []struct {
			ttl         string
			expectedTTL time.Time
			expectedErr error
		}{
			{
				ttl:         "none",
				expectedTTL: time.Time{},
				expectedErr: nil,
			},
			{
				ttl:         "",
				expectedTTL: time.Time{},
				expectedErr: nil,
			},
			{
				ttl:         "+2h",
				expectedTTL: time.Now().Add(2 * time.Hour).UTC(),
				expectedErr: nil,
			},
			{
				ttl:         time.Unix(2147483647, 0).UTC().Format(time.RFC3339),
				expectedTTL: time.Unix(2147483647, 0).UTC(),
				expectedErr: nil,
			},
			{
				ttl:         "-2h",
				expectedTTL: time.Time{},
				expectedErr: minioErr(miniogw.ErrInvalidTTL),
			},
			{
				ttl:         "now",
				expectedTTL: time.Time{},
				expectedErr: minioErr(miniogw.ErrInvalidTTL),
			},
			{
				ttl:         "+0xc0ffeeµs",
				expectedTTL: time.Time{},
				expectedErr: minioErr(miniogw.ErrInvalidTTL),
			},
		} {
			testObjectTTL(ctx, t, layer, project, bucket, "X-Amz-Meta-Object-Expires", tt.ttl, tt.expectedTTL, tt.expectedErr)
			testObjectTTL(ctx, t, layer, project, bucket, "X-Minio-Meta-Object-Expires", tt.ttl, tt.expectedTTL, tt.expectedErr)
			testObjectTTL(ctx, t, layer, project, bucket, "X-Amz-Meta-Storj-Expires", tt.ttl, tt.expectedTTL, tt.expectedErr)
			testObjectTTL(ctx, t, layer, project, bucket, "X-Minio-Meta-Storj-Expires", tt.ttl, tt.expectedTTL, tt.expectedErr)
			testMultipartObjectTTL(ctx, t, layer, project, bucket, "X-Amz-Meta-Object-Expires", tt.ttl, tt.expectedTTL, tt.expectedErr)
			testMultipartObjectTTL(ctx, t, layer, project, bucket, "X-Minio-Meta-Object-Expires", tt.ttl, tt.expectedTTL, tt.expectedErr)
			testMultipartObjectTTL(ctx, t, layer, project, bucket, "X-Amz-Meta-Storj-Expires", tt.ttl, tt.expectedTTL, tt.expectedErr)
			testMultipartObjectTTL(ctx, t, layer, project, bucket, "X-Minio-Meta-Storj-Expires", tt.ttl, tt.expectedTTL, tt.expectedErr)
		}
	})
}

func testObjectTTL(
	ctx context.Context,
	t *testing.T,
	layer minio.ObjectLayer,
	project *uplink.Project,
	bucket, ttlKey, ttl string,
	expectedTTL time.Time,
	expectedErr error,
) {
	object := testrand.Path()

	_, err := layer.PutObject(ctx, bucket, object, nil, minio.ObjectOptions{
		UserDefined: map[string]string{
			ttlKey: ttl,
		},
	})
	if expectedErr != nil {
		require.ErrorIs(t, err, expectedErr)
		return
	}
	require.NoError(t, err)

	downloaded, err := project.DownloadObject(ctx, bucket, object, nil)
	require.NoError(t, err)

	assert.WithinDuration(t, expectedTTL, downloaded.Info().System.Expires, time.Minute)

	require.NoError(t, downloaded.Close())
}

func testMultipartObjectTTL(
	ctx context.Context,
	t *testing.T,
	layer minio.ObjectLayer,
	project *uplink.Project,
	bucket, ttlKey, ttl string,
	expectedTTL time.Time,
	expectedErr error,
) {
	object := testrand.Path()

	uploadID, err := layer.NewMultipartUpload(ctx, bucket, object, minio.ObjectOptions{
		UserDefined: map[string]string{
			ttlKey: ttl,
		},
	})
	if expectedErr != nil {
		require.ErrorIs(t, err, expectedErr)
		return
	}
	require.NoError(t, err)

	_, err = layer.CompleteMultipartUpload(ctx, bucket, object, uploadID, nil, minio.ObjectOptions{})
	require.NoError(t, err)

	downloaded, err := project.DownloadObject(ctx, bucket, object, nil)
	require.NoError(t, err)

	assert.WithinDuration(t, expectedTTL, downloaded.Info().System.Expires, time.Minute)

	require.NoError(t, downloaded.Close())
}

// md5Hex returns MD5 hash in hex encoding of given data.
func md5Hex(data []byte) string {
	sum := md5.Sum(data)
	return hex.EncodeToString(sum[:])
}

// sha256Hex returns SHA-256 hash in hex encoding of given data.
func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func TestProjectUsageLimit(t *testing.T) {
	t.Parallel()

	testplanet.Run(t, testplanet.Config{
		SatelliteCount:   1,
		StorageNodeCount: 4,
		UplinkCount:      1,
		NonParallel:      true, // we control parallelism ourselves in this test
		Reconfigure: testplanet.Reconfigure{
			Uplink: func(log *zap.Logger, index int, config *testplanet.UplinkConfig) {
				config.DefaultPathCipher = storj.EncNull
			},
		},
	}, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		satDB := planet.Satellites[0].DB
		acctDB := satDB.ProjectAccounting()

		now := time.Now()

		// set custom bandwidth limit for project 512 Kb
		bandwidthLimit := 500 * memory.KiB
		err := acctDB.UpdateProjectBandwidthLimit(ctx, planet.Uplinks[0].Projects[0].ID, bandwidthLimit)
		require.NoError(t, err)

		dataSize := 100 * memory.KiB
		data := testrand.Bytes(dataSize)

		project, err := planet.Uplinks[0].OpenProject(ctx, planet.Satellites[0])
		require.NoError(t, err)
		defer ctx.Check(project.Close)

		// Establish new context with *uplink.Project for the gateway to pick up.
		ctxWithProject := miniogw.WithCredentials(ctx, project, miniogw.CredentialsInfo{})

		layer, err := miniogw.NewStorjGateway(defaultS3CompatibilityConfig).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)

		defer func() { require.NoError(t, layer.Shutdown(ctxWithProject)) }()

		// Create a bucket with the Minio API
		err = layer.MakeBucketWithLocation(ctxWithProject, "testbucket", minio.BucketOptions{})
		require.NoError(t, err)

		hashReader, err := hash.NewDefaultReader(bytes.NewReader(data), int64(dataSize), md5Hex(data), sha256Hex(data), int64(dataSize))
		require.NoError(t, err)
		putObjectReader := minio.NewPutObjReader(hashReader)

		info, err := layer.PutObject(ctxWithProject, "testbucket", "test/path1", putObjectReader, minio.ObjectOptions{UserDefined: make(map[string]string)})
		require.NoError(t, err)
		assert.Equal(t, "test/path1", info.Name)
		assert.Equal(t, "testbucket", info.Bucket)
		assert.False(t, info.IsDir)
		assert.True(t, time.Since(info.ModTime) < 1*time.Minute)
		assert.NotEmpty(t, info.ETag)

		time.Sleep(10 * time.Second)
		// We'll be able to download 5X before reach the limit.
		for range 5 {
			err = minio.GetObject(ctxWithProject, layer, "testbucket", "test/path1", 0, -1, io.Discard, "", minio.ObjectOptions{})
			require.NoError(t, err)
		}

		// An extra download should return 'Exceeded Usage Limit' error
		err = minio.GetObject(ctxWithProject, layer, "testbucket", "test/path1", 0, -1, io.Discard, "", minio.ObjectOptions{})
		require.Error(t, err)
		require.ErrorIs(t, err, minioErr(miniogw.ErrBandwidthLimitExceeded))

		// Simulate new billing cycle (next month)
		planet.Satellites[0].API.Accounting.ProjectUsage.SetNow(func() time.Time {
			return time.Date(now.Year(), now.Month()+1, 1, 0, 0, 0, 0, time.UTC)
		})

		// Should not return an error since it's a new month
		err = minio.GetObject(ctxWithProject, layer, "testbucket", "test/path1", 0, -1, io.Discard, "", minio.ObjectOptions{})
		require.NoError(t, err)
	})
}

// TestSlowDown tests whether uplink.ErrTooManyRequests error converts to
// miniogw.ErrSlowDown correctly.
func TestSlowDown(t *testing.T) {
	t.Parallel()

	testplanet.Run(t, testplanet.Config{
		SatelliteCount:   1,
		StorageNodeCount: 0,
		UplinkCount:      1,
		NonParallel:      true, // we control parallelism ourselves in this test
		Reconfigure: testplanet.Reconfigure{
			Satellite: func(log *zap.Logger, index int, config *satellite.Config) {
				config.Metainfo.RateLimiter.Rate = 0
			},
		},
	}, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		project, err := planet.Uplinks[0].OpenProject(ctx, planet.Satellites[0])
		require.NoError(t, err)
		defer ctx.Check(project.Close)

		// Establish new context with *uplink.Project for the gateway to pick up.
		ctxWithProject := miniogw.WithCredentials(ctx, project, miniogw.CredentialsInfo{})

		layer, err := miniogw.NewStorjGateway(defaultS3CompatibilityConfig).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)

		defer func() { require.NoError(t, layer.Shutdown(ctxWithProject)) }()

		bucket := testrand.BucketName()
		require.ErrorIs(t, layer.MakeBucketWithLocation(ctxWithProject, bucket, minio.BucketOptions{}), minio.PrefixAccessDenied{Bucket: bucket, Object: ""})
	})
	testplanet.Run(t, testplanet.Config{
		SatelliteCount:   1,
		StorageNodeCount: 0,
		UplinkCount:      1,
		NonParallel:      true, // we control parallelism ourselves in this test
		Reconfigure: testplanet.Reconfigure{
			Satellite: func(log *zap.Logger, index int, config *satellite.Config) {
				config.Metainfo.RateLimiter.Rate = 1
			},
		},
	}, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		project, err := planet.Uplinks[0].OpenProject(ctx, planet.Satellites[0])
		require.NoError(t, err)
		defer ctx.Check(project.Close)

		// Establish new context with *uplink.Project for the gateway to pick up.
		ctxWithProject := miniogw.WithCredentials(ctx, project, miniogw.CredentialsInfo{})

		layer, err := miniogw.NewStorjGateway(defaultS3CompatibilityConfig).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)

		defer func() { require.NoError(t, layer.Shutdown(ctxWithProject)) }()

		bucket := testrand.BucketName()
		require.NoError(t, layer.MakeBucketWithLocation(ctxWithProject, bucket, minio.BucketOptions{}))
		require.ErrorIs(t, layer.MakeBucketWithLocation(ctxWithProject, bucket, minio.BucketOptions{}), minioErr(miniogw.ErrSlowDown))
	})
}

func TestConditionalWrites(t *testing.T) {
	t.Parallel()

	runTestWithVersioning(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		unversionedBucket, versionedBucket := testrand.BucketName(), testrand.BucketName()

		require.NoError(t, layer.MakeBucketWithLocation(ctx, unversionedBucket, minio.BucketOptions{}))
		require.NoError(t, layer.MakeBucketWithLocation(ctx, versionedBucket, minio.BucketOptions{}))
		require.NoError(t, layer.SetBucketVersioning(ctx, versionedBucket, &versioning.Versioning{
			Status: versioning.Enabled,
		}))

		runTest := func(name string, fn func(t *testing.T, bucket, key string)) {
			for _, tc := range []struct {
				name, bucket string
			}{
				{name: "unversioned bucket", bucket: unversionedBucket},
				{name: "versioned bucket", bucket: versionedBucket},
			} {
				t.Run(fmt.Sprintf("%s %s", name, tc.name), func(t *testing.T) {
					fn(t, tc.bucket, testrand.Path())
				})
			}
		}

		runTest("Unimplemented", func(t *testing.T, bucket, object string) {
			_, err := layer.PutObject(ctx, bucket, object, newMinioPutObjReader(t), minio.ObjectOptions{
				IfNoneMatch: []string{"somethingnew"},
			})
			require.ErrorIs(t, err, minio.NotImplemented{
				Message: "If-None-Match only supports a single value of '*'",
			})
		})

		runTest("PutObject", func(t *testing.T, bucket, object string) {
			opts := minio.ObjectOptions{
				UserDefined: make(map[string]string),
				IfNoneMatch: []string{"*"},
			}

			_, err := layer.PutObject(ctx, bucket, object, newMinioPutObjReader(t), opts)
			require.NoError(t, err)

			_, err = layer.PutObject(ctx, bucket, object, newMinioPutObjReader(t), opts)
			require.ErrorIs(t, err, minioErr(apierr.CodePreconditionFailed))

			_, err = layer.DeleteObject(ctx, bucket, object, minio.ObjectOptions{})
			require.NoError(t, err)

			_, err = layer.PutObject(ctx, bucket, object, newMinioPutObjReader(t), opts)
			require.NoError(t, err)
		})

		runTest("CopyObject", func(t *testing.T, bucket, object string) {
			srcObject, destObject := object, testrand.Path()

			opts := minio.ObjectOptions{
				UserDefined: make(map[string]string),
				IfNoneMatch: []string{"*"},
			}

			_, err := layer.PutObject(ctx, bucket, srcObject, newMinioPutObjReader(t), opts)
			require.NoError(t, err)

			_, err = layer.CopyObject(ctx, bucket, srcObject, bucket, destObject, minio.ObjectInfo{}, minio.ObjectOptions{}, opts)
			require.NoError(t, err)

			_, err = layer.CopyObject(ctx, bucket, srcObject, bucket, destObject, minio.ObjectInfo{}, minio.ObjectOptions{}, opts)
			require.ErrorIs(t, err, minioErr(apierr.CodePreconditionFailed))

			_, err = layer.DeleteObject(ctx, bucket, destObject, minio.ObjectOptions{})
			require.NoError(t, err)

			_, err = layer.CopyObject(ctx, bucket, srcObject, bucket, destObject, minio.ObjectInfo{}, minio.ObjectOptions{}, opts)
			require.NoError(t, err)

			// Copying an object onto itself only updates its metadata, but the object still exists.
			srcInfo := minio.ObjectInfo{UserDefined: map[string]string{"key": "value"}}
			_, err = layer.CopyObject(ctx, bucket, srcObject, bucket, srcObject, srcInfo, minio.ObjectOptions{}, opts)
			require.ErrorIs(t, err, minioErr(apierr.CodePreconditionFailed))

			info, err := layer.GetObjectInfo(ctx, bucket, srcObject, minio.ObjectOptions{})
			require.NoError(t, err)
			require.NotContains(t, info.UserDefined, "key")
		})

		runTest("CompleteMultipartUpload", func(t *testing.T, bucket, object string) {
			newUpload := func() (string, []minio.CompletePart) {
				uploadID, err := layer.NewMultipartUpload(ctx, bucket, object, minio.ObjectOptions{})
				require.NoError(t, err)

				partInfo, err := layer.PutObjectPart(ctx, bucket, object, uploadID, 1, newMinioPutObjReader(t), minio.ObjectOptions{})
				require.NoError(t, err)

				return uploadID, []minio.CompletePart{{PartNumber: 1, ETag: partInfo.ETag}}
			}

			opts := minio.ObjectOptions{
				UserDefined: make(map[string]string),
				IfNoneMatch: []string{"*"},
			}

			uploadID, completedParts := newUpload()
			_, err := layer.CompleteMultipartUpload(ctx, bucket, object, uploadID, completedParts, opts)
			require.NoError(t, err)

			uploadID, completedParts = newUpload()
			_, err = layer.CompleteMultipartUpload(ctx, bucket, object, uploadID, completedParts, opts)
			require.ErrorIs(t, err, minioErr(apierr.CodePreconditionFailed))

			_, err = layer.DeleteObject(ctx, bucket, object, minio.ObjectOptions{})
			require.NoError(t, err)

			uploadID, completedParts = newUpload()
			_, err = layer.CompleteMultipartUpload(ctx, bucket, object, uploadID, completedParts, opts)
			require.NoError(t, err)
		})
	})
}

func runTest(t *testing.T, test func(*testing.T, context.Context, minio.ObjectLayer, *uplink.Project)) {
	runTestWithPathCipher(t, storj.EncNull, false, false, test)
}

func runTestWithObjectLock(t *testing.T, test func(*testing.T, context.Context, minio.ObjectLayer, *uplink.Project)) {
	runTestWithPathCipher(t, storj.EncNull, true, true, test)
}

func runTestWithVersioning(t *testing.T, test func(*testing.T, context.Context, minio.ObjectLayer, *uplink.Project)) {
	runTestWithPathCipher(t, storj.EncNull, true, false, test)
}

func runTestWithPathCipher(t *testing.T, pathCipher storj.CipherSuite, versioning bool, objectLock bool, test func(*testing.T, context.Context, minio.ObjectLayer, *uplink.Project)) {
	testplanet.Run(t, testplanet.Config{
		SatelliteCount:   1,
		StorageNodeCount: 4,
		UplinkCount:      1,
		NonParallel:      true, // we control parallelism ourselves
		Reconfigure: testplanet.Reconfigure{
			Satellite: func(log *zap.Logger, index int, config *satellite.Config) {
				config.Metainfo.MaxSegmentSize = segmentSize
				config.Metainfo.DeleteObjectsEnabled = false
				// The tests create many uploads in quick succession.
				config.Metainfo.RateLimiter.Enabled = false
				config.Metainfo.UploadLimiter.Enabled = false
			},
			Uplink: func(log *zap.Logger, index int, config *testplanet.UplinkConfig) {
				config.DefaultPathCipher = pathCipher
				if objectLock {
					config.APIKeyVersion = macaroon.APIKeyVersionObjectLock
				}
			},
		},
	}, func(t *testing.T, ctx *testcontext.Context, planet *testplanet.Planet) {
		project, err := planet.Uplinks[0].OpenProject(ctx, planet.Satellites[0])
		require.NoError(t, err)
		defer ctx.Check(project.Close)

		// Establish new context with *uplink.Project for the gateway to pick up.
		ctxWithProject := miniogw.WithCredentials(ctx, project, miniogw.CredentialsInfo{
			Access: planet.Uplinks[0].Access[planet.Satellites[0].ID()],
		})

		layer, err := miniogw.NewStorjGateway(defaultS3CompatibilityConfig).NewGatewayLayer(auth.Credentials{})
		require.NoError(t, err)

		defer func() { require.NoError(t, layer.Shutdown(ctxWithProject)) }()

		test(t, ctxWithProject, layer, project)
	})
}

func createFile(ctx context.Context, project *uplink.Project, bucket, key string, data []byte, metadata map[string]string) (*uplink.Object, error) {
	upload, err := project.UploadObject(ctx, bucket, key, nil)
	if err != nil {
		return nil, err
	}

	_, err = sync2.Copy(ctx, upload, bytes.NewBuffer(data))
	if err != nil {
		return nil, err
	}

	err = upload.SetCustomMetadata(ctx, metadata)
	if err != nil {
		return nil, err
	}

	err = upload.Commit()
	if err != nil {
		return nil, err
	}

	return upload.Info(), nil
}

func createVersionedFile(ctx context.Context, project *uplink.Project, bucket, key string, data []byte, retention metaclient.Retention) (*versioned.VersionedObject, error) {
	upload, err := versioned.UploadObject(ctx, project, bucket, key, &metaclient.UploadOptions{
		Retention: retention,
	})
	if err != nil {
		return nil, err
	}

	_, err = sync2.Copy(ctx, upload, bytes.NewBuffer(data))
	if err != nil {
		return nil, err
	}

	err = upload.Commit()
	if err != nil {
		return nil, err
	}

	return upload.Info(), nil
}

// truncatedBodyError stands for the error of a request body that ends early.
type truncatedBodyError struct{ error }

func (e truncatedBodyError) Unwrap() error { return e.error }

func TestPutObjectTruncatedBody(t *testing.T) {
	t.Parallel()

	runTest(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		_, err := project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		truncated := func() *minio.PutObjReader {
			body := io.MultiReader(strings.NewReader("te"), iotest.ErrReader(truncatedBodyError{io.ErrUnexpectedEOF}))
			hashReader, err := hash.NewDefaultReader(body, int64(len("test")), "", "", int64(len("test")))
			require.NoError(t, err)
			return minio.NewPutObjReader(hashReader)
		}

		// The error keeps its cause, so that the handler can tell a truncated body from an
		// io.ErrUnexpectedEOF of the backend.
		requireTruncatedBody := func(err error) {
			var incomplete minio.IncompleteBody
			require.ErrorAs(t, err, &incomplete)
			require.ErrorAs(t, incomplete.Err, new(truncatedBodyError))
		}

		_, err = layer.PutObject(ctx, testBucket, testFile, truncated(), minio.ObjectOptions{})
		requireTruncatedBody(err)

		upload, err := layer.NewMultipartUpload(ctx, testBucket, testFile, minio.ObjectOptions{})
		require.NoError(t, err)
		_, err = layer.PutObjectPart(ctx, testBucket, testFile, upload, 1, truncated(), minio.ObjectOptions{})
		requireTruncatedBody(err)
	})
}

func newMinioPutObjReader(t *testing.T) *minio.PutObjReader {
	hashReader, err := hash.NewDefaultReader(
		bytes.NewReader([]byte("test")),
		int64(len("test")),
		"098f6bcd4621d373cade4e832627b4f6",
		"9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
		int64(len("test")))
	require.NoError(t, err)

	return minio.NewPutObjReader(hashReader)
}

func TestGetSetBucketVersioning(t *testing.T) {
	t.Parallel()

	runTestWithVersioning(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		_, err := layer.GetBucketVersioning(ctx, "")
		require.Equal(t, minio.BucketNameInvalid{}, err)

		_, err = layer.GetBucketVersioning(ctx, testBucket)
		require.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)

		err = layer.SetBucketVersioning(ctx, "", &versioning.Versioning{
			Status: versioning.Enabled,
		})
		require.Equal(t, minio.BucketNameInvalid{}, err)

		err = layer.SetBucketVersioning(ctx, testBucket, &versioning.Versioning{
			Status: versioning.Enabled,
		})
		require.Equal(t, minio.BucketNotFound{Bucket: testBucket}, err)

		_, err = project.CreateBucket(ctx, testBucket)
		require.NoError(t, err)

		v, err := layer.GetBucketVersioning(ctx, testBucket)
		require.NoError(t, err)
		assert.Empty(t, v)

		err = layer.SetBucketVersioning(ctx, testBucket, &versioning.Versioning{
			Status: versioning.Enabled,
		})
		require.NoError(t, err)

		v, err = layer.GetBucketVersioning(ctx, testBucket)
		require.NoError(t, err)
		assert.Equal(t, versioning.Enabled, v.Status)

		err = layer.SetBucketVersioning(ctx, testBucket, &versioning.Versioning{
			Status: versioning.Suspended,
		})
		require.NoError(t, err)

		v, err = layer.GetBucketVersioning(ctx, testBucket)
		require.NoError(t, err)
		assert.Equal(t, versioning.Suspended, v.Status)
	})

	runTestWithObjectLock(t, func(t *testing.T, ctx context.Context, layer minio.ObjectLayer, project *uplink.Project) {
		require.NoError(t, layer.MakeBucketWithLocation(ctx, testBucket, minio.BucketOptions{
			LockEnabled: true,
		}))

		require.ErrorIs(t, layer.SetBucketVersioning(ctx, testBucket, &versioning.Versioning{
			Status: versioning.Suspended,
		}), minioErr(miniogw.ErrBucketInvalidStateObjectLock))
	})
}
