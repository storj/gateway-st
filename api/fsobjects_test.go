// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package api_test

import (
	"bytes"
	"encoding/xml"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"storj.io/gateway/api/internal/fsobjects"
)

// TestCommonRequestsWithFSObjects sends common requests over HTTP to the api package backed by
// fsobjects, like an S3 client does.
func TestCommonRequestsWithFSObjects(t *testing.T) {
	objectAPI := fsobjects.New(t.TempDir())
	send := func(method, target string, header http.Header, body []byte) response {
		t.Helper()
		return serveHTTP(t, objectAPI, method, target, header, body)
	}
	requireCode := func(resp response, status int, code string) {
		t.Helper()
		require.Equal(t, status, resp.StatusCode, resp.Body)
		require.Contains(t, resp.Body, "<Code>"+code+"</Code>")
	}

	require.Equal(t, http.StatusOK, send(http.MethodPut, "/bucket", nil, nil).StatusCode)
	requireCode(send(http.MethodPut, "/bucket", nil, nil), http.StatusConflict, "BucketAlreadyExists")

	put := func(key, data string) {
		t.Helper()
		resp := send(http.MethodPut, "/bucket/"+key, http.Header{
			"Content-Type":   {"text/plain"},
			"X-Amz-Meta-Foo": {"bar"},
			"X-Amz-Tagging":  {"tag=value"},
		}, []byte(data))
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	}
	for _, key := range []string{"a", "b/1", "b/2", "c"} {
		put(key, "data of "+key)
	}
	put("a", "new data of a")

	// Reading, with and without a range.
	resp := send(http.MethodGet, "/bucket/a", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, "new data of a", resp.Body)
	require.Equal(t, "text/plain", resp.Header.Get("Content-Type"))
	require.Equal(t, "bar", resp.Header.Get("X-Amz-Meta-Foo"))

	resp = send(http.MethodGet, "/bucket/a", http.Header{"Range": {"bytes=4-7"}}, nil)
	require.Equal(t, http.StatusPartialContent, resp.StatusCode, resp.Body)
	require.Equal(t, "data", resp.Body)

	resp = send(http.MethodGet, "/bucket/a?tagging", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	var tagging struct {
		Tags []struct{ Key, Value string } `xml:"TagSet>Tag"`
	}
	require.NoError(t, xml.Unmarshal([]byte(resp.Body), &tagging))
	require.Equal(t, []struct{ Key, Value string }{{"tag", "value"}}, tagging.Tags)

	// Listing with a delimiter, one entry per page.
	var listed []string
	token := ""
	for {
		target := "/bucket?list-type=2&delimiter=%2F&max-keys=1"
		if token != "" {
			target += "&continuation-token=" + url.QueryEscape(token)
		}
		resp = send(http.MethodGet, target, nil, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		var page struct {
			Keys                  []string `xml:"Contents>Key"`
			Prefixes              []string `xml:"CommonPrefixes>Prefix"`
			IsTruncated           bool
			NextContinuationToken string
		}
		require.NoError(t, xml.Unmarshal([]byte(resp.Body), &page))
		listed = append(append(listed, page.Keys...), page.Prefixes...)
		if !page.IsTruncated {
			break
		}
		token = page.NextContinuationToken
	}
	require.Equal(t, []string{"a", "b/", "c"}, listed)

	// Copying.
	resp = send(http.MethodPut, "/bucket/copy", http.Header{"X-Amz-Copy-Source": {"bucket/b/1"}}, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	require.Equal(t, "data of b/1", send(http.MethodGet, "/bucket/copy", nil, nil).Body)

	// A multipart upload with two parts, the first of the minimum part size.
	big := bytes.Repeat([]byte("0123456789"), 600_000)
	resp = send(http.MethodPost, "/bucket/big?uploads", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	var upload struct {
		UploadID string `xml:"UploadId"`
	}
	require.NoError(t, xml.Unmarshal([]byte(resp.Body), &upload))
	require.NotEmpty(t, upload.UploadID)

	var complete strings.Builder
	complete.WriteString("<CompleteMultipartUpload>")
	for i, part := range [][]byte{big[:5<<20], big[5<<20:]} {
		number := strconv.Itoa(i + 1)
		resp = send(http.MethodPut, "/bucket/big?partNumber="+number+"&uploadId="+url.QueryEscape(upload.UploadID), nil, part)
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		complete.WriteString("<Part><PartNumber>" + number + "</PartNumber><ETag>" + resp.Header.Get("ETag") + "</ETag></Part>")
	}
	complete.WriteString("</CompleteMultipartUpload>")
	resp = send(http.MethodPost, "/bucket/big?uploadId="+url.QueryEscape(upload.UploadID), nil, []byte(complete.String()))
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)

	resp = send(http.MethodGet, "/bucket/big", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, string(big), resp.Body)
	require.True(t, strings.HasSuffix(strings.Trim(resp.Header.Get("ETag"), `"`), "-2"), resp.Header.Get("ETag"))

	// Deleting.
	require.Equal(t, http.StatusNoContent, send(http.MethodDelete, "/bucket/a", nil, nil).StatusCode)
	requireCode(send(http.MethodGet, "/bucket/a", nil, nil), http.StatusNotFound, "NoSuchKey")
	requireCode(send(http.MethodDelete, "/bucket", nil, nil), http.StatusConflict, "BucketNotEmpty")
}
