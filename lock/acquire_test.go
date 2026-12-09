package lock

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	etcdv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"

	"github.com/Scalingo/go-utils/errors/v3"
)

func TestAcquire(t *testing.T) {
	t.Run("A lock shouldn't be acquired twice", func(t *testing.T) {
		locker := NewEtcdLocker(client(), WithTryLockTimeout(500*time.Millisecond))
		firstLock, err := locker.Acquire("/lock", 10)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, firstLock.Release())
		})

		assert.NotNil(t, firstLock)
		lock, err := locker.Acquire("/lock", 10)
		require.Error(t, err)
		var lockErr *ErrAlreadyLocked
		assert.True(t, errors.As(err, &lockErr))
		assert.Nil(t, lock)
	})

	t.Run("After expiration, a lock should be acquirable again", func(t *testing.T) {
		locker := NewEtcdLocker(client(), WithTryLockTimeout(500*time.Millisecond))
		_, err := locker.Acquire("/lock-expire", 1)
		require.NoError(t, err)

		time.Sleep(2 * time.Second)

		locker = NewEtcdLocker(client(), WithTryLockTimeout(500*time.Millisecond))
		lock, err := locker.Acquire("/lock-expire", 1)
		require.NoError(t, err)
		require.NoError(t, lock.Release())
	})

	t.Run("AcquireWithContext should acquire a free lock", func(t *testing.T) {
		locker := NewEtcdLocker(client(), WithTryLockTimeout(500*time.Millisecond))

		lock, err := locker.AcquireWithContext(t.Context(), "/lock-acquire-context-free", 10)

		require.NoError(t, err)
		require.NotNil(t, lock)
		require.NoError(t, lock.Release())
	})

	t.Run("AcquireWithContext should fail immediately when the context is canceled", func(t *testing.T) {
		locker := NewEtcdLocker(client(), WithTryLockTimeout(time.Second))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		t1 := time.Now()
		lock, err := locker.AcquireWithContext(ctx, "/lock-acquire-context-canceled", 10)
		t2 := time.Now()

		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
		assert.Nil(t, lock)
		assert.Less(t, t2.Sub(t1), 100*time.Millisecond)
	})

	t.Run("AcquireWithContext should stop when the context deadline is exceeded", func(t *testing.T) {
		locker := NewEtcdLocker(client(), WithTryLockTimeout(time.Second))
		firstLock, err := locker.Acquire("/lock-acquire-context-timeout", 10)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, firstLock.Release())
		})

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()

		t1 := time.Now()
		lock, err := locker.AcquireWithContext(ctx, "/lock-acquire-context-timeout", 10)
		t2 := time.Now()

		require.Error(t, err)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Nil(t, lock)
		assert.Less(t, t2.Sub(t1), 500*time.Millisecond)
	})
}

func TestWaitAcquireRetriesRejectedLeaseGrant(t *testing.T) {
	t.Run("Acquire after a transient rejection", func(t *testing.T) {
		client, grants := leaseGrantTestClient(t, func(attempt int32) error {
			if attempt == 1 {
				return rpctypes.ErrGRPCRequestTooManyRequests
			}
			return nil
		})
		locker := NewEtcdLocker(client, WithCooldownTryLockDuration(0))

		lock, err := locker.WaitAcquireWithContext(t.Context(), "/lock-retry-lease-grant", 10)

		require.NoError(t, err)
		require.NoError(t, lock.Release())
		require.EqualValues(t, 2, grants.Load())
	})

	t.Run("Stop retrying at the acquisition deadline", func(t *testing.T) {
		client, _ := leaseGrantTestClient(t, func(int32) error {
			return rpctypes.ErrGRPCRequestTooManyRequests
		})
		locker := NewEtcdLocker(client, WithMaxTryLockTimeout(100*time.Millisecond), WithCooldownTryLockDuration(time.Hour))
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		lock, err := locker.WaitAcquireWithContext(ctx, "/lock-retry-lease-grant", 10)

		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NoError(t, ctx.Err())
		require.Nil(t, lock)
	})

	t.Run("Stop retrying when the caller cancels", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		client, grants := leaseGrantTestClient(t, func(int32) error {
			cancel()
			return rpctypes.ErrGRPCRequestTooManyRequests
		})
		locker := NewEtcdLocker(client)

		lock, err := locker.WaitAcquireWithContext(ctx, "/lock-retry-lease-grant", 10)

		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, lock)
		require.EqualValues(t, 1, grants.Load())
	})
}

func leaseGrantTestClient(t *testing.T, reject func(int32) error) (*etcdv3.Client, *atomic.Int32) {
	t.Helper()

	grants := new(atomic.Int32)
	client, err := etcdv3.New(etcdv3.Config{
		Endpoints: []string{"http://localhost:2379"},
		DialOptions: []grpc.DialOption{
			grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				if method == "/etcdserverpb.Lease/LeaseGrant" {
					err := reject(grants.Add(1))
					if err != nil {
						return err
					}
				}
				return invoke(ctx, method, req, reply, conn, opts...)
			}),
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, client.Close())
	})
	return client, grants
}

func TestWaitAcquire(t *testing.T) {
	t.Run("WaitLock should lock a key when the key is free", func(t *testing.T) {
		t.Run("It should wait when a key is locked", func(t *testing.T) {
			locker := NewEtcdLocker(
				client(),
				WithTryLockTimeout(500*time.Millisecond),
				WithCooldownTryLockDuration(0),
			)
			initialLock, err := locker.Acquire("/lock-wait-acquire", 2)
			require.NoError(t, err)
			assert.NotNil(t, initialLock)

			t1 := time.Now()
			lock, err := locker.WaitAcquire("/lock-wait-acquire", 2)
			t2 := time.Now()

			require.NoError(t, err)
			assert.NotNil(t, lock)
			assert.Equal(t, 2, int(t2.Sub(t1).Seconds()))

			require.NoError(t, lock.Release())
		})

		t.Run("It should not wait if key is free", func(t *testing.T) {
			locker := NewEtcdLocker(client(), WithTryLockTimeout(500*time.Millisecond))
			t1 := time.Now()
			lock, err := locker.WaitAcquire("/lock-wait-acquire-free", 2)
			t2 := time.Now()

			require.NoError(t, err)
			assert.NotNil(t, lock)
			assert.Equal(t, 0, int(t2.Sub(t1).Seconds()))
			require.NoError(t, lock.Release())
		})

		t.Run("it should not wait more than the maxTryLockTimeout", func(t *testing.T) {
			locker := NewEtcdLocker(
				client(),
				WithTryLockTimeout(500*time.Millisecond),
				WithMaxTryLockTimeout(time.Second),
			)
			initialLock, err := locker.Acquire("/lock-wait-acquire-timeout", 2)
			require.NoError(t, err)
			assert.NotNil(t, initialLock)

			t1 := time.Now()
			lock, err := locker.WaitAcquire("/lock-wait-acquire-timeout", 2)
			t2 := time.Now()

			var lockErr *ErrAlreadyLocked
			assert.True(t, errors.As(err, &lockErr))
			assert.Nil(t, lock)
			assert.Equal(t, 1, int(t2.Sub(t1).Seconds()))
		})
	})

	t.Run("When two instances are waiting for a 2 seconds lock", func(t *testing.T) {
		locker := NewEtcdLocker(
			client(),
			WithTryLockTimeout(500*time.Millisecond),
			WithCooldownTryLockDuration(0),
		)
		_, err := locker.Acquire("/lock-double-wait", 2)
		require.NoError(t, err)
		t1 := time.Now()
		ends := make(chan time.Time)
		locks := make(chan Lock)
		errs := make(chan error)

		t.Run("The first request should wait 2 and the 2nd, 4 seconds", func(t *testing.T) {
			go func() {
				lock, err := locker.WaitAcquire("/lock-double-wait", 2)
				errs <- err
				locks <- lock
				ends <- time.Now()
			}()
			go func() {
				lock, err := locker.WaitAcquire("/lock-double-wait", 2)
				errs <- err
				locks <- lock
				ends <- time.Now()
			}()

			err := <-errs
			lock := <-locks
			require.NoError(t, err)
			assert.NotNil(t, lock)
			t2 := <-ends
			assert.Equal(t, 2, int(t2.Sub(t1).Seconds()))

			err = <-errs
			lock = <-locks
			require.NoError(t, err)
			assert.NotNil(t, lock)
			t2 = <-ends
			assert.Equal(t, 4, int(t2.Sub(t1).Seconds()))
			require.NoError(t, lock.Release())
		})
	})

	t.Run("WaitAcquireWithContext should fail immediately when the context is canceled", func(t *testing.T) {
		locker := NewEtcdLocker(client(), WithTryLockTimeout(time.Second))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		t1 := time.Now()
		lock, err := locker.WaitAcquireWithContext(ctx, "/lock-wait-acquire-context-canceled", 10)
		t2 := time.Now()

		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
		assert.Nil(t, lock)
		assert.Less(t, t2.Sub(t1), 100*time.Millisecond)
	})

	t.Run("WaitAcquireWithContext should stop when the context deadline is exceeded", func(t *testing.T) {
		locker := NewEtcdLocker(
			client(),
			WithTryLockTimeout(time.Second),
			WithMaxTryLockTimeout(5*time.Second),
			WithCooldownTryLockDuration(10*time.Millisecond),
		)
		firstLock, err := locker.Acquire("/lock-wait-acquire-context-timeout", 10)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, firstLock.Release())
		})

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()

		t1 := time.Now()
		lock, err := locker.WaitAcquireWithContext(ctx, "/lock-wait-acquire-context-timeout", 10)
		t2 := time.Now()

		require.Error(t, err)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Nil(t, lock)
		assert.Less(t, t2.Sub(t1), 500*time.Millisecond)
	})
}
