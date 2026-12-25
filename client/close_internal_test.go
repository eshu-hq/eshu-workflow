// SPDX-License-Identifier: MIT
// Copyright (c) 2025-2026 eshu-hq

package client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	workflowv1 "github.com/eshu-hq/eshu-workflow/workflowv1"
)

// closeErrBody serves a readable body whose close always fails, so the
// test can prove the client checks the close error instead of
// discarding it the way a bare deferred Close would.
type closeErrBody struct {
	io.Reader
	err error
}

func (b closeErrBody) Close() error { return b.err }

// closeErrTransport answers every request with a valid ack carried on a
// closeErrBody.
type closeErrTransport struct {
	err error
}

func (tr closeErrTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       closeErrBody{Reader: strings.NewReader(`{"ok":true}`), err: tr.err},
		Request:    req,
	}, nil
}

// TestCallSurfacesResponseCloseError requires a response body that
// decodes cleanly but fails to close to surface the close error: the
// ack the caller acts on must never hide a failed close.
func TestCallSurfacesResponseCloseError(t *testing.T) {
	sentinel := errors.New("close boom")
	plane, err := New("http://claim-plane.test")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	plane.http = &http.Client{Transport: closeErrTransport{err: sentinel}}

	err = plane.Heartbeat(context.Background(), workflowv1.ClaimMutation{
		WorkItemID: "item-1", ClaimID: "c-1", FencingToken: 7,
		OwnerID: "o-1", ObservedAt: time.Now().UTC(),
		LeaseDuration: time.Minute,
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("Heartbeat error = %v, want it to wrap the close error %v", err, sentinel)
	}
}
