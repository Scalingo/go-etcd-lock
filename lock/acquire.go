package lock

import (
	"context"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	etcdv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"

	"github.com/Scalingo/go-utils/errors/v3"
	"github.com/Scalingo/go-utils/retry"
)

type ErrAlreadyLocked struct{}

func (e *ErrAlreadyLocked) Error() string {
	return "key is already locked"
}

type Locker interface {
	Acquire(key string, ttl int) (Lock, error)
	AcquireWithContext(ctx context.Context, key string, ttl int) (Lock, error)
	WaitAcquire(key string, ttl int) (Lock, error)
	WaitAcquireWithContext(ctx context.Context, key string, ttl int) (Lock, error)
	Wait(key string) error
	WaitWithContext(ctx context.Context, key string) error
}

type EtcdLocker struct {
	client *etcdv3.Client
	// tryLockTimeout is the timeout duration for one attempt to create the lock
	// When executing Acquire(), it will return a failed to lock error after this
	// duration
	tryLockTimeout time.Duration
	// maxTryLockTimeout is the maximal timeout duration that WaitAcquire can wait
	// to avoid it from waiting indefinitely.
	maxTryLockTimeout time.Duration
	// cooldownTryLockDuration is the duration between attempt to take the lock when
	// waiting to take the lock
	cooldownTryLockDuration time.Duration
	metrics                 *lockMetrics
}

type EtcdLockerOpt func(locker *EtcdLocker)

func NewEtcdLocker(client *etcdv3.Client, opts ...EtcdLockerOpt) Locker {
	locker := &EtcdLocker{
		client:                  client,
		tryLockTimeout:          30 * time.Second,
		maxTryLockTimeout:       2 * time.Minute,
		cooldownTryLockDuration: time.Second,
	}
	for _, opt := range opts {
		opt(locker)
	}
	return locker
}

func WithTryLockTimeout(timeout time.Duration) EtcdLockerOpt {
	return EtcdLockerOpt(func(locker *EtcdLocker) {
		locker.tryLockTimeout = timeout
	})
}

func WithMaxTryLockTimeout(timeout time.Duration) EtcdLockerOpt {
	return EtcdLockerOpt(func(locker *EtcdLocker) {
		locker.maxTryLockTimeout = timeout
	})
}

func WithCooldownTryLockDuration(timeout time.Duration) EtcdLockerOpt {
	return EtcdLockerOpt(func(locker *EtcdLocker) {
		locker.cooldownTryLockDuration = timeout
	})
}

type Lock interface {
	Release() error
}

type EtcdLock struct {
	*sync.Mutex

	client    *etcdv3.Client
	mutex     *concurrency.Mutex
	session   *concurrency.Session
	intentKey string
	metrics   *lockMetrics
}

func (locker *EtcdLocker) Acquire(key string, ttl int) (Lock, error) {
	return locker.acquire(context.Background(), key, ttl, false)
}

func (locker *EtcdLocker) AcquireWithContext(ctx context.Context, key string, ttl int) (Lock, error) {
	return locker.acquire(ctx, key, ttl, false)
}

func (locker *EtcdLocker) WaitAcquire(key string, ttl int) (Lock, error) {
	return locker.acquire(context.Background(), key, ttl, true)
}

func (locker *EtcdLocker) WaitAcquireWithContext(ctx context.Context, key string, ttl int) (Lock, error) {
	return locker.acquire(ctx, key, ttl, true)
}

// acquire keeps the legacy writer path compatible with RW readers.
//
// In waiting mode, a writer first publishes a private intent key and keeps that
// same identity for the full wait window. RW readers consult that intent before
// admitting new readers, so a waiting writer does not lose its place every time
// mutex.Lock retries. Once the legacy mutex is acquired, the writer still waits
// for already-active readers to drain before the lock is considered acquired.
func (locker *EtcdLocker) acquire(ctx context.Context, key string, ttl int, wait bool) (Lock, error) {
	started := time.Now()
	err := ctx.Err()
	if err != nil {
		return nil, errors.Wrap(ctx, err, "acquire lock")
	}

	// A Session is a GRPC connection to ETCD API v3, the connection should be
	// closed to release resources.
	session, err := locker.createSession(ctx, ttl, wait)
	if err != nil {
		return nil, errors.Wrap(ctx, err, "create lock session")
	}

	key = addPrefix(key)
	mutex := concurrency.NewMutex(session, key)

	timeout := time.NewTimer(locker.maxTryLockTimeout)
	defer timeout.Stop()
	deadline := time.Now().Add(locker.maxTryLockTimeout)

	var tryLockErr error
	intentCreated := !wait
	intentKey := rwWriterIntentKey(key, session.Lease())
	for {
		// If we've wait more than the maxTryLockTimeout, we stop waiting and
		// consider the lock already taken.
		select {
		case <-timeout.C:
			_ = session.Close()
			err = ctx.Err()
			if err != nil {
				return nil, errors.Wrap(ctx, err, "acquire lock")
			}
			if tryLockErr == context.DeadlineExceeded {
				return nil, &ErrAlreadyLocked{}
			}
			return nil, errors.Wrap(ctx, tryLockErr, "acquire lock")
		default:
		}

		if !intentCreated {
			tryLockErr = locker.createWriterIntent(ctx, intentKey, session.Lease())
			if tryLockErr == nil {
				intentCreated = true
			} else {
				err = locker.waitForRetry(ctx)
				if err != nil {
					_ = session.Close()
					return nil, errors.Wrap(ctx, err, "acquire lock")
				}
				continue
			}
		}

		// Otherwise we try locking:
		// * If the attempt fails and we're still waiting, we retry the operation after a short cooldown
		// * if the attempt fails and we're not waiting, the lock is already taken
		// * if the attempt succeeded, keep on
		tryLockErr = locker.tryLock(ctx, mutex)

		shouldWait := wait && tryLockErr == context.DeadlineExceeded
		shouldRetry := shouldWait || (tryLockErr != nil && tryLockErr != context.DeadlineExceeded)
		if shouldRetry {
			err = locker.waitForRetry(ctx)
			if err != nil {
				_ = session.Close()
				return nil, errors.Wrap(ctx, err, "acquire lock")
			}
			continue
		}

		if !shouldRetry && tryLockErr == context.DeadlineExceeded {
			_ = session.Close()
			err = ctx.Err()
			if err != nil {
				return nil, errors.Wrap(ctx, err, "acquire lock")
			}
			return nil, &ErrAlreadyLocked{}
		}

		if !shouldRetry {
			break
		}
	}

	lock := &EtcdLock{
		Mutex:   &sync.Mutex{},
		client:  locker.client,
		mutex:   mutex,
		session: session,
	}
	if intentCreated {
		lock.intentKey = intentKey
	}
	err = locker.waitForReaders(ctx, key, wait, deadline)
	if err != nil {
		//nolint:contextcheck // Lock cleanup uses the existing non-context Release API.
		releaseErr := lock.Release()
		var alreadyLocked *ErrAlreadyLocked
		if errors.As(err, &alreadyLocked) {
			if releaseErr != nil {
				return nil, errors.Wrapf(ctx, &ErrAlreadyLocked{}, "acquire lock (cleanup: %v)", releaseErr)
			}
			return nil, errors.Wrap(ctx, err, "acquire lock")
		}
		if releaseErr != nil {
			return nil, errors.Wrapf(ctx, err, "acquire lock (cleanup: %v)", releaseErr)
		}
		return nil, errors.Wrap(ctx, err, "acquire lock")
	}

	lock.metrics = locker.metrics
	locker.metrics.recordAcquire(ctx, writeLock, time.Since(started))
	scheduleRelease(lock, ttl)

	return lock, nil
}

func (locker *EtcdLocker) createSession(ctx context.Context, ttl int, wait bool) (*concurrency.Session, error) {
	if !wait {
		return concurrency.NewSession(locker.client, concurrency.WithTTL(ttl))
	}

	retryCtx, cancel := context.WithTimeout(ctx, locker.maxTryLockTimeout)
	defer cancel()
	retrier := retry.New(retry.WithWaitDuration(locker.cooldownTryLockDuration), retry.WithoutMaxAttempts())

	var session *concurrency.Session
	err := retrier.Do(retryCtx, func(context.Context) error {
		// NewSession uses the etcd client's context to keep a successful lease alive.
		var err error
		session, err = concurrency.NewSession(locker.client, concurrency.WithTTL(ttl))
		if err != nil && !errors.Is(err, rpctypes.ErrTooManyRequests) {
			return retry.NewRetryCancelError(err)
		}
		return err
	})
	return session, err
}

func (locker *EtcdLocker) tryLock(ctx context.Context, mutex *concurrency.Mutex) error {
	ctx, cancel := context.WithTimeout(ctx, locker.tryLockTimeout)
	defer cancel()
	return mutex.Lock(ctx)
}

// waitForReaders is intentionally read-only: it only observes RW reader state.
// The caller owns the provisional writer lock and is responsible for cleanup if
// this wait fails or times out.
func (locker *EtcdLocker) waitForReaders(ctx context.Context, resourceKey string, wait bool, deadline time.Time) error {
	for {
		err := ctx.Err()
		if err != nil {
			return errors.Wrap(ctx, err, "wait for readers")
		}
		readersPresent, err := locker.hasAnyReader(ctx, resourceKey)
		if err != nil {
			return errors.Wrap(ctx, err, "check current readers")
		}
		if !readersPresent {
			return nil
		}
		if !wait || time.Now().After(deadline) {
			return &ErrAlreadyLocked{}
		}
		err = locker.waitForRetry(ctx)
		if err != nil {
			return errors.Wrap(ctx, err, "wait for readers")
		}
	}
}

func (locker *EtcdLocker) waitForRetry(ctx context.Context) error {
	if locker.cooldownTryLockDuration == 0 {
		return ctx.Err()
	}

	timer := time.NewTimer(locker.cooldownTryLockDuration)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// createWriterIntent publishes "a writer is waiting" in the private RW metadata
// tree. Readers check it before admitting new read locks, which prevents them
// from bypassing a writer that is still waiting on the legacy mutex queue.
func (locker *EtcdLocker) createWriterIntent(ctx context.Context, intentKey string, leaseID etcdv3.LeaseID) error {
	ctx, cancel := context.WithTimeout(ctx, locker.tryLockTimeout)
	defer cancel()

	resp, err := locker.client.Txn(ctx).
		If(etcdv3.Compare(etcdv3.CreateRevision(intentKey), "=", 0)).
		Then(etcdv3.OpPut(intentKey, "", etcdv3.WithLease(leaseID))).
		Else(etcdv3.OpGet(intentKey)).
		Commit()
	if err != nil {
		return errors.Wrap(ctx, err, "create writer intent")
	}
	if !resp.Succeeded && len(resp.Responses[0].GetResponseRange().Kvs) == 0 {
		return errors.Newf(ctx, "writer intent key %q already exists", intentKey)
	}

	return nil
}
