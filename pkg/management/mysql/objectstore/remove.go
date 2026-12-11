/*
Copyright 2026 The CNMSQL - CloudNative for MySQL Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package objectstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/minio/minio-go/v7"
	"golang.org/x/sync/errgroup"
)

// singleDeleteConcurrency is how many single-key deletes RemoveKeys keeps in
// flight on a store that does not implement the multi-object delete API.
const singleDeleteConcurrency = 16

// errBulkDeleteUnsupported reports that the endpoint rejected a multi-object
// delete request as a whole in a way that means it does not implement the API.
var errBulkDeleteUnsupported = errors.New("multi-object delete is not supported by the endpoint")

// Remove deletes a single object. A not-found object is treated as success.
func (c *Client) Remove(ctx context.Context, bucket, key string) error {
	err := c.mc.RemoveObject(ctx, bucket, key, minio.RemoveObjectOptions{})
	if err != nil && !IsNotFound(err) {
		return fmt.Errorf("removing s3://%s/%s: %w", bucket, key, err)
	}
	return nil
}

// RemovePrefix deletes every object under bucket/prefix. It is used to drop an
// expired or deleted base backup directory (archive + metadata), and a deleted
// cluster's whole archive, wholesale.
//
// No provider lets us delete a prefix in a single call, so it is a listing
// followed by RemoveKeys.
func (c *Client) RemovePrefix(ctx context.Context, bucket, prefix string) error {
	objects, err := c.ListObjects(ctx, bucket, prefix, true)
	if err != nil {
		return err
	}
	keys := make([]string, len(objects))
	for i, object := range objects {
		keys[i] = object.Key
	}
	return c.RemoveKeys(ctx, bucket, keys)
}

// RemoveKeys deletes the given keys from bucket, in no particular order. A
// not-found key is treated as success.
//
// Keys go through the multi-object delete API (POST ?delete), 1000 per
// request. That API is the one S3-compatible stores most often omit, so the
// first time an endpoint rejects it as a whole, the client latches onto
// single-key deletes, singleDeleteConcurrency at a time, for the rest of its
// life: the fallback costs one wasted request per client rather than one per
// call. A rejection that is not about the API being unsupported, such as a 403,
// is returned rather than retried one key at a time.
func (c *Client) RemoveKeys(ctx context.Context, bucket string, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	if !c.singleDelete.Load() {
		err := c.removeBulk(ctx, bucket, keys)
		if !errors.Is(err, errBulkDeleteUnsupported) {
			return err
		}
		c.singleDelete.Store(true)
	}
	return c.removeEach(ctx, bucket, keys)
}

// removeBulk deletes keys through the multi-object delete API. It returns
// errBulkDeleteUnsupported when the endpoint does not implement it.
func (c *Client) removeBulk(ctx context.Context, bucket string, keys []string) error {
	// Cancelling stops the SDK from sending further batches once the outcome
	// is known; the results are still drained so its goroutine ends.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	objects := make(chan minio.ObjectInfo)
	go func() {
		defer close(objects)
		for _, key := range keys {
			select {
			case objects <- minio.ObjectInfo{Key: key}:
			case <-ctx.Done():
				return
			}
		}
	}()

	var failure error
	for result := range c.mc.RemoveObjectsWithResult(ctx, bucket, objects, minio.RemoveObjectsOptions{}) {
		if result.Err == nil || failure != nil {
			continue
		}
		switch {
		case isUnsupportedBulkDelete(result.Err):
			failure = fmt.Errorf("%w: %w", errBulkDeleteUnsupported, result.Err)
			cancel()
		case IsNotFound(result.Err):
		default:
			failure = fmt.Errorf("removing s3://%s/%s: %w", bucket, result.ObjectName, result.Err)
			cancel()
		}
	}
	if failure == nil {
		// A cancelled caller can leave keys unsent without any result for them.
		return context.Cause(ctx)
	}
	return failure
}

// removeEach deletes keys one request each, singleDeleteConcurrency at a time.
func (c *Client) removeEach(ctx context.Context, bucket string, keys []string) error {
	deletes, deleteCtx := errgroup.WithContext(ctx)
	deletes.SetLimit(singleDeleteConcurrency)
	for _, key := range keys {
		deletes.Go(func() error {
			return c.Remove(deleteCtx, bucket, key)
		})
	}
	return deletes.Wait()
}
