package lock

import (
	"context"
	"log"
	"net"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	etcdv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
)

func init() {
	s, err := net.Dial("tcp", "127.0.0.1:2379")
	if err != nil {
		log.Fatalln("etcd is not running on localhost", err)
	}
	_ = s.Close()
}

func client() *etcdv3.Client {
	client, err := etcdv3.New(etcdv3.Config{Endpoints: []string{"http://localhost:2379"}})
	if err != nil {
		panic(err)
	}
	return client
}

func clientWithRPCRejections(t *testing.T, rejectedMethod string, reject func(int32) error) (*etcdv3.Client, *atomic.Int32) {
	t.Helper()

	attempts := new(atomic.Int32)
	client, err := etcdv3.New(etcdv3.Config{
		Endpoints: []string{"http://localhost:2379"},
		DialOptions: []grpc.DialOption{
			grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				if method == rejectedMethod {
					err := reject(attempts.Add(1))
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
	return client, attempts
}
