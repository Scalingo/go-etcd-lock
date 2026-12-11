package lock

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
)

func TestRelease(t *testing.T) {
	locker := NewEtcdLocker(client())
	t.Run("After release a key should be lockable immediately", func(t *testing.T) {
		lock, err := locker.Acquire("/lock-release", 10)
		assert.NotNil(t, lock)
		require.NoError(t, err)

		err = lock.Release()
		require.NoError(t, err)

		lock, err = locker.Acquire("/lock-release", 10)
		assert.NotNil(t, lock)
		require.NoError(t, err)

		err = lock.Release()
		require.NoError(t, err)
	})

	t.Run("After expiration, release a lock shouldn't produce an error", func(t *testing.T) {
		lock, _ := locker.Acquire("/lock-release-exp", 1)
		time.Sleep(2 * time.Millisecond)
		err := lock.Release()
		require.NoError(t, err)
	})

	t.Run("Release a nil lock should not panic", func(t *testing.T) {
		var lock *EtcdLock
		err := lock.Release()
		require.Error(t, err)
	})
}

func TestReleaseRetriesRejectedRPCs(t *testing.T) {
	tests := []struct {
		name         string
		method       string
		acquire      func(RWLocker, string, int) (Lock, error)
		wantAttempts int32
	}{
		{
			name:         "Retry unlocking a writer",
			method:       "/etcdserverpb.KV/DeleteRange",
			acquire:      RWLocker.WaitAcquireWrite,
			wantAttempts: 3, // Unlock twice, then delete the writer intent.
		},
		{
			name:         "Retry deleting a reader key",
			method:       "/etcdserverpb.KV/DeleteRange",
			acquire:      RWLocker.AcquireRead,
			wantAttempts: 2,
		},
		{
			name:         "Retry revoking the lease",
			method:       "/etcdserverpb.Lease/LeaseRevoke",
			acquire:      RWLocker.AcquireWrite,
			wantAttempts: 2,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client, attempts := clientWithRPCRejections(t, test.method, func(attempt int32) error {
				if attempt == 1 {
					return rpctypes.ErrGRPCRequestTooManyRequests
				}
				return nil
			})
			locker := NewEtcdRWLocker(client)
			const key = "/lock-release-retry"
			lock, err := test.acquire(locker, key, 10)
			require.NoError(t, err)

			require.NoError(t, lock.Release())
			require.Equal(t, test.wantAttempts, attempts.Load())

			lock, err = locker.AcquireWrite(key, 10)
			require.NoError(t, err)
			require.NoError(t, lock.Release())
		})
	}
}
