package lock

import (
	"context"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"

	"github.com/Scalingo/go-utils/errors/v3"
	"github.com/Scalingo/go-utils/retry"
)

func retryTooManyRequests(ctx context.Context, retrier retry.Retryer, operation retry.Retryable) error {
	return retrier.Do(ctx, func(ctx context.Context) error {
		err := operation(ctx)
		if err != nil && !errors.Is(err, rpctypes.ErrTooManyRequests) {
			return retry.NewRetryCancelError(err)
		}
		return err
	})
}
