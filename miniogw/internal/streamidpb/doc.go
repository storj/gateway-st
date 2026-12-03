// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

// Package streamidpb decodes the satellite's stream IDs.
package streamidpb

//go:generate sh -c "protoc -I$(go list -m -f '{{.Dir}}' storj.io/common)/pb --pico_out=paths=source_relative:. streamid.proto"
