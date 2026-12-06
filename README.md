# mökv

A distributed key-value store written in Go, built with [Raft](https://github.com/hashicorp/raft) for consensus, [Serf](https://github.com/hashicorp/serf) for service discovery, and [gRPC](https://github.com/grpc/grpc-go) for communication.

Built following [Distributed Services with Go](https://pragprog.com/titles/tjgo/distributed-services-with-go/) by Travis Jeffery.

## Architecture

- **Raft Consensus**: Leader-based write replication across nodes with durable logs and snapshots.
- **Serf Discovery**: Automatic node discovery and cluster membership via gossip protocol. Nodes joining via Serf are added as Raft voters.
- **Client-Side Load Balancing**: Custom gRPC resolver and picker route writes (`Set`, `Delete`) to the leader and reads (`Get`, `List`) to followers, trading linearizable reads for read throughput.
- **In-Memory Storage**: Fast read/write operations backed by persistent Raft snapshots.
- **Kubernetes Deployment**:
  - **StatefulSet**: Stable network identities (`mokv-0`, `mokv-1`, `mokv-2`).
  - **Headless Service**: Direct pod-to-pod communication via FQDNs.
  - **PersistentVolumeClaims**: Durable storage for Raft logs and snapshots.
  - **Init Container**: Auto-configures each pod (bootstrap vs. join).

## Client example

```go
package main

import (
	"context"
	"time"

	"github.com/dynamic-calm/mokv/client"
)

func main() {
	c, _ := client.New("addr")
	defer c.Close()

	ctx := context.Background()

	key := `59°19'14.7"N`
	val := []byte(`18°03'39.0"E`)

	c.Set(ctx, key, val, time.Hour)
	c.Get(ctx, key)
	c.Delete(ctx, key)
	c.Servers(ctx)
}
```

## API

`mökv` exposes a gRPC API defined in `api/kv.proto`:

```proto
service KV {
    rpc Get(GetRequest) returns (GetResponse);
    rpc Set(SetRequest) returns (SetResponse);
    rpc Delete(DeleteRequest) returns (DeleteResponse);
    rpc List(google.protobuf.Empty) returns (stream GetResponse);
    rpc GetServers(google.protobuf.Empty) returns (GetServersResponse);
}
```

## Quick Start

### Prerequisites

- [Docker](https://www.docker.com/)
- [kind](https://kind.sigs.k8s.io/) (for local Kubernetes)
- [kubectl](https://kubernetes.io/docs/tasks/tools/)
- [Helm](https://helm.sh/)

### Run it locally

```bash
make
```

This will:

1. Create a `kind` cluster
2. Build the Docker image
3. Load it into `kind`
4. Deploy with Helm
5. Wait for all pods to be ready

Then test it:

```bash
kubectl port-forward pod/mokv-0 8400:8400

# In another terminal:
go run cmd/test_kv.go -addr localhost:8400
```

Expected output:

```text
Getting servers:
- mokv-0.mokv.default.svc.cluster.local:8400 -> is leader: true
- mokv-1.mokv.default.svc.cluster.local:8400 -> is leader: false
- mokv-2.mokv.default.svc.cluster.local:8400 -> is leader: false

Setting key 'hello' = 'world'
Set OK: true

Getting key 'hello'
Got: hello = world
```

Scale the cluster:

```bash
kubectl scale statefulset mokv --replicas=5
```

### Configuration

Customize via `deploy/mokv/values.yaml` or override during installation:

```bash
helm install mokv deploy/mokv --set replicas=5 --set storage=2Gi
```

Default values:

```yaml
replicas: 3    # Number of nodes
storage: 1Gi   # Persistent volume size per node
rpcPort: 8400  # gRPC port
serfPort: 8401 # Serf discovery port
```

## Management

Update deployment:

```bash
make docker-build
make kind-load
kubectl rollout restart statefulset mokv
```

Scale via Helm:

```bash
helm upgrade mokv deploy/mokv --set replicas=5
```

Uninstall:

```bash
make clean
```

## Local Development

For local testing without Kubernetes, see [`example/start_nodes.sh`](example/start_nodes.sh).
