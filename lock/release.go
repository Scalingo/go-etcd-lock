package lock

import (
	"context"
	"time"

	"github.com/Scalingo/go-utils/errors/v3"
	"github.com/Scalingo/go-utils/retry"
)

func scheduleRelease(lock Lock, ttl int) {
	time.AfterFunc(time.Duration(ttl)*time.Second, func() {
		_ = lock.Release()
	})
}

func (l *EtcdLock) Release() error {
	ctx := context.Background()
	if l == nil {
		return errors.New(ctx, "nil lock")
	}
	l.Lock()
	defer l.Unlock()

	unlockErr := retryRelease(ctx, l.mutex.Unlock)
	if unlockErr != nil {
		unlockErr = errors.Wrap(ctx, unlockErr, "unlock lock")
	} else {
		l.metrics.recordRelease(ctx, writeLock)
	}

	var intentErr error
	if l.intentKey != "" {
		err := retryRelease(ctx, func(ctx context.Context) error {
			_, err := l.client.Delete(ctx, l.intentKey)
			return err
		})
		if err != nil {
			intentErr = errors.Wrap(ctx, err, "delete writer intent")
		}
	}

	var closeErr error
	err := retryRelease(ctx, func(context.Context) error {
		return l.session.Close()
	})
	if err != nil {
		closeErr = errors.Wrap(ctx, err, "close lock session")
	}

	return errors.Join(unlockErr, intentErr, closeErr)
}

func retryRelease(ctx context.Context, operation retry.Retryable) error {
	retrier := retry.New(retry.WithMaxAttempts(3), retry.WithWaitDuration(100*time.Millisecond))
	return retryTooManyRequests(ctx, retrier, operation)
}
