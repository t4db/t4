---
title: Operations Guide
description: Deploy T4 in production — multi-node clusters, TLS, auth, observability, branching, and disaster recovery.
---

# Operations Guide

## Single-node with S3

The simplest durable deployment. A single node writes WAL segments and checkpoints to S3. If the node is replaced or its
disk is lost, it recovers automatically on the next start.

```bash
t4 run \
  --data-dir  /var/lib/t4 \
  --listen    0.0.0.0:3379  \
  --s3-bucket my-bucket     \
  --s3-prefix t4/
```

AWS credentials are resolved from the standard chain: `AWS_*` environment variables, `~/.aws/credentials`, instance
profile (EC2/ECS), workload identity (EKS).

### S3-compatible stores (RustFS, Ceph, Garage, …)

```bash
t4 run \
  --data-dir    /var/lib/t4 \
  --listen      0.0.0.0:3379   \
  --s3-bucket   my-bucket      \
  --s3-prefix   t4/        \
  --s3-endpoint http://s3.internal:9000
```

The store must support conditional PUTs. `If-None-Match: *` is required in every mode: WAL segment uploads use it so a
segment already in the store is never overwritten. Multi-node clusters also require `If-Match`, for leader election and
for `manifest/latest`. A single node is the only writer of its manifest, so it does not use `If-Match` and runs on
stores without it, such as older radosgw releases.

**Supporting the headers is not the same as enforcing them.** T4 checks at startup, with a short write test against a
scratch object under `.t4-conditional-probe/`, because nothing about a store's endpoint or client type predicts the
answer:

| The store | T4 |
|---|---|
| Enforces both | starts normally |
| Offers no conditional writes at all | starts; leader election uses its unconditional fallback, and a cluster is warned that the fallback narrows the split-brain window rather than closing it |
| Rejects `If-Match` and keeps `If-None-Match` (older radosgw) | starts a single node; refuses a cluster |
| Accepts a precondition and ignores it | starts a single node with a warning; **refuses a cluster** |
| Cannot be probed (store unreachable, prefix not writable) | starts, and logs what it could not determine |

Only the fourth row is refused. The others T4 can already see for itself — a store with no conditional methods, or one that
returns an error — and it has long-standing behaviour for them. A store that takes a precondition and returns success is the
one nothing else can detect.

A store that accepts `If-None-Match` or `If-Match` and ignores it is the dangerous case, because the write returns
success and T4 reads that as having won the race. Two nodes could then serve as leader at once. **Google Cloud Storage
reached through its S3-compatible XML API does this**: both headers are accepted and neither is honored. Use
`--gcs-bucket` instead of `--s3-endpoint https://storage.googleapis.com` — see [Google Cloud Storage](#google-cloud-storage)
below, which speaks the GCS API, where the preconditions are enforced. Verify any other store you are unsure of the way
T4 does:

```bash
# The second PUT must fail with 412. If it returns an ETag, the store is unsafe
# for a multi-node cluster.
aws s3api put-object --bucket my-bucket --key probe --body /dev/null --if-none-match '*'
aws s3api put-object --bucket my-bucket --key probe --body /dev/null --if-none-match '*'
```

### Google Cloud Storage

```bash
t4 run \
  --data-dir   /var/lib/t4 \
  --listen     0.0.0.0:3379 \
  --gcs-bucket my-bucket \
  --gcs-prefix t4/
```

`--gcs-bucket` speaks the GCS API rather than the S3-compatible one, which matters: the S3 endpoint accepts the
conditional writes leader election depends on and ignores them, while GCS's own generation preconditions are enforced.
A cluster is therefore supported on `--gcs-bucket` and refused on `--s3-endpoint https://storage.googleapis.com`.

`--gcs-bucket` and `--s3-bucket` are mutually exclusive; name one store.

**Credentials** come from [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials)
unless `--gcs-credentials-file` points at a service account key. On GKE that means workload identity needs no
configuration here. This differs from `--s3-profile`, which has to be set before T4 will consult an ambient chain at
all: on GCP the ambient chain is how a workload is given an identity in the first place.

The bucket needs `storage.objects.{get,list,create,delete}` — the `roles/storage.objectAdmin` role covers it. Enable
**object versioning** on the bucket only if you use [point-in-time restore](/backup-restore/), as with S3.

`--gcs-endpoint` overrides the endpoint for an emulator. Requests to an overridden endpoint are unauthenticated unless
`--gcs-credentials-file` is also set, since an emulator has nothing to present a token to.

### Object-store encryption at rest

Enable client-side encryption for all T4 object-store data with a 32-byte AES-256 key:

```bash
openssl rand -base64 32 > /etc/t4/object-key.b64
chmod 0400 /etc/t4/object-key.b64

t4 run \
  --data-dir /var/lib/t4 \
  --listen 0.0.0.0:3379 \
  --s3-bucket my-bucket \
  --s3-prefix t4/ \
  --object-store-encryption-key-file /etc/t4/object-key.b64
```

The key file may contain raw 32-byte material, 64 hex characters, or base64. To keep the key out of the process
argument list, store the key material in an environment variable and pass the variable name:

```bash
export T4_OBJECT_KEY="$(openssl rand -base64 32)"

t4 run \
  --data-dir /var/lib/t4 \
  --s3-bucket my-bucket \
  --s3-prefix t4/ \
  --object-store-encryption-key-env T4_OBJECT_KEY
```

Every node that uses the same S3 prefix must use the same key. The same key is also required for `t4 restore`,
`t4 branch`, `t4 gc`, and `t4 status` when those commands read an encrypted prefix.

Object-store encryption is not an online migration for an existing plaintext prefix. Start with a fresh S3 prefix, or
restore the plaintext data and write it to a new encrypted prefix. Do not mix encrypted and plaintext objects under the
same prefix.

This protects S3 object bodies only. Object keys remain visible, and local Pebble/WAL file contents remain plaintext
unless the host filesystem or volume encrypts them.

---

## Multi-node cluster

Multi-node mode requires:

1. A shared S3 bucket (leader election lock + WAL archive).
2. Each node has a unique `--node-id` and a `--peer-listen` address reachable by all other nodes.

All nodes run the same command. At startup they race to acquire the S3 leader lock; the winner becomes the leader, the
rest become followers.

### Three-node example

```bash
# Node A
t4 run \
  --data-dir       /var/lib/t4     \
  --listen         0.0.0.0:3379        \
  --s3-bucket      my-bucket           \
  --s3-prefix      t4/             \
  --node-id        node-a              \
  --peer-listen    0.0.0.0:3380        \
  --advertise-peer node-a.internal:3380

# Node B
t4 run \
  --data-dir       /var/lib/t4     \
  --listen         0.0.0.0:3379        \
  --s3-bucket      my-bucket           \
  --s3-prefix      t4/             \
  --node-id        node-b              \
  --peer-listen    0.0.0.0:3380        \
  --advertise-peer node-b.internal:3380

# Node C — same as B, different --node-id and --advertise-peer
```

### Leader election and failover

- On startup each node reads the S3 lock. If absent, it issues an **atomic conditional PUT** (`If-None-Match: *`); only
  one concurrent writer wins. The winner becomes the leader and stamps the lock as renewed now so followers
  see it as immediately alive.
- The leader streams WAL entries to all followers over the peer port (default 3380). Followers apply entries and serve
  local reads.
- Leader and followers exchange heartbeats on the WAL stream every 250 ms; either side drops a stream it has not heard
  from for 2 s. With each answer a follower promises the leader not to take over for 1 s.
- The lock lists the followers in sync: connected, promising and caught up with the fence. The leader removes one that
  goes silent for 750 ms. With `--follower-wait-mode none` nobody is listed.
- A follower whose stream fails checks the lock once it has not heard the leader for 1.5 s, or after
  `--follower-max-retries` consecutive stream failures if it never heard it. If the lock lists it, it may take over
  once its last promise has run out. If it is not listed but heard the leader until recently, it may take over once it
  has not heard it for 7 s and the lock has not been renewed for 6 s; any other node waits until the lock's validity
  has passed. The takeover uses `If-Match: <etag>` — only the candidate
  that read the same ETag wins the race, and the check is made on that same record.
- The leader renews the lock by reading it **with its ETag** and — if still the owner — rewriting it with
  `If-Match: <etag>`. If the renewal is rejected (`ErrPreconditionFailed`), a new leader has taken over: the old leader
  steps down immediately. While it hears every follower it renews every 20 s (valid 60 s); as soon as a follower goes
  silent or leaves, every 2 s (valid 6 s), until 60 s after the follower is back or gone.
- The leader holds a **lease**: it acknowledges writes and serves linearizable reads only while its lease holds (see
  [Consistency](/consistency/#split-brain-prevention)). A leader cut off from S3 and from its followers therefore
  stops serving before any follower may take over; one cut off from S3 only keeps serving, for up to about a minute,
  since its followers still hear it. This relies on node clocks differing by less than 2 s; keep NTP running on all
  nodes.
- Before acknowledging a write the leader makes sure no node lacking it can win an election: every connected follower
  has it, or the committed revision recorded in the lock covers it (one extra lock write when a follower leaves or
  falls more than 1 s behind).
- Writes sent to a follower are automatically forwarded to the current leader and the result is returned to the caller.

Leader election uses atomic conditional PUT (`If-None-Match`/`If-Match` on the `leader-lock` object). A healthy cluster
renews the lock every 20 s (≈ 4,300 GETs and conditional PUTs per day); 2 s renewals happen only while a follower is
silent. In cluster mode, writes additionally require ACKs from followers per `--follower-wait-mode` before returning
to the caller.

### S3 operation budget

The default settings are useful for estimating monthly S3 request volume:

| Setting | Default | Monthly count over 30 days |
|---------|---------|----------------------------|
| Month length | 30 days | 2,592,000 seconds |
| `SegmentMaxAge` | 10 s | Up to 259,200 age-based WAL rotations/uploads with continuous writes |
| `SegmentMaxSize` | 50 MB | Adds more WAL uploads if the workload writes 50 MB before 10 s elapses |
| `CheckpointInterval` | 15 min | 2,880 checkpoint cycles |
| Slow lock renewal | 20 s | 129,600 leader lock renewals (cluster mode, all followers heard) |

In a healthy cluster, ordinary writes do not wait for S3. The steady-state S3 cost is mostly asynchronous WAL upload:

| Source | Approximate monthly S3 operations |
|--------|-----------------------------------|
| WAL archive | ~259,200 PUTs for continuous low/medium write traffic, plus size-based rotations if WAL reaches 50 MB before 10 s |
| Leader lock renewal (cluster mode) | ~129,600 GETs + ~129,600 conditional PUTs in a healthy cluster |
| Checkpoints | 2,880 checkpoint cycles; each writes several small objects plus any new SST files for changed data |

In cluster mode the leader renews its lock every 20 seconds while it hears every follower, one GET plus one
conditional PUT per renewal. While a follower is silent, and for 60 seconds after, it renews every 2 seconds, so that
the follower finds it alive (see [Consistency](/consistency/#split-brain-prevention)). A follower that leaves or falls
behind costs one extra lock write to move the election fence. Single-node mode does not renew a lock.

Single-node synchronous S3 durability has a different cost profile. With `WALSyncUpload=true`, each acknowledged
`AppendBatch` is uploaded before returning, so the cost is close to one WAL PUT per write batch:

| Write rate, no meaningful batching | Approximate WAL PUTs/month |
|------------------------------------|----------------------------|
| 1 write/s | 2,592,000 |
| 10 writes/s | 25,920,000 |
| 100 writes/s | 259,200,000 |

If the local disk is durable and you can accept an upload window, `WALSyncUpload=false` moves single-node uploads to the
segment rotation cadence: roughly the same ~259,200 WAL PUTs/month for continuous low/medium writes, plus extra PUTs
when size-based rotation triggers sooner than 10 seconds.

### Adding a node to a running cluster

Start a new node with a fresh `--data-dir` and the same S3 bucket. It will:

1. Read the S3 manifest and restore the latest checkpoint.
2. Replay any WAL segments uploaded since the checkpoint.
3. Lose the election (leader already holds the lock) and become a follower.
4. Receive the live WAL stream from the leader to catch up to the current revision.

No manual registration or cluster membership changes are required.

### Scaling down

Close the nodes you want to remove. The remaining nodes continue without any configuration change. If the leader is
among the removed nodes, a follower will take over.

### Raft mode (experimental)

With `--consensus raft` a majority of the nodes elects the leader and commits each write, using etcd's Raft library;
object storage is off the write path ([design](https://github.com/t4db/t4/blob/main/docs/design/raft-mode.md)). The command is the multi-node one above plus
that flag, on every node. What changes:

- **Object storage down:** writes and linearizable reads go on. The leader uploads the WAL and checkpoints once it is
  back. In lock mode the leader stops serving once its lock runs out.
- **Failover:** about one election timeout (1 s) after the leader is lost, with no clock assumption.
- **Availability:** a majority of the nodes must be up and connected: two of three, three of five. A cluster of one
  works but tolerates nothing.
- **Membership:** automatic. A new node joins as a learner and becomes a voter once caught up, up to five voters; a
  node silent for 5 minutes is removed, never below three voters. A node that comes back without its data directory
  joins as a new member. `t4_raft_members{role}` shows voters and learners.
- **Not yet supported:** point-in-time restore and branching from a Raft mode cluster's object storage.

A store belongs to one mode: lock mode nodes refuse a Raft mode store and the other way round.

#### Converting a lock mode cluster

Conversion is offline:

1. Stop every node, the leader last, with SIGTERM. The leader uploads its whole WAL and releases the lock on the way
   out.
2. Run `t4 convert-to-raft` with the cluster's object store flags (`--s3-*`, encryption flags included). It rebuilds
   the state from the latest checkpoint and the WAL after it, writes it as a Raft mode checkpoint, and deletes the
   lock mode WAL and the lock. It refuses a lock still held, and a WAL that ends before what the last leader
   committed; start that cluster and stop it cleanly, then run it again. `--tmp-dir` needs room for a copy of the
   database.
3. Start the nodes with `--consensus raft`. Each one starts from the converted checkpoint, replacing what its data
   directory held.

---

## mTLS between peers

Provide a shared CA and a per-node certificate/key pair (all PEM format):

```bash
t4 run \
  ... \
  --peer-tls-ca   /etc/t4/tls/ca.crt  \
  --peer-tls-cert /etc/t4/tls/node.crt \
  --peer-tls-key  /etc/t4/tls/node.key
```

Both the leader's gRPC server and the follower's gRPC client use these files. The same CA must be used on all nodes. TLS
1.3 is required; mutual authentication is enforced.

### Embedded library

Pass `credentials.TransportCredentials` directly:

```go
serverCreds, clientCreds, err := buildTLS(caFile, certFile, keyFile)

node, err := t4.Open(t4.Config{
...
PeerServerTLS: serverCreds,
PeerClientTLS: clientCreds,
})
```

---

## Client TLS

By default the etcd gRPC port (3379) is plaintext. Enable TLS to encrypt traffic between clients and the server.

### Server-only TLS (encryption, no client cert required)

```bash
t4 run \
  ... \
  --client-tls-cert /etc/t4/tls/server.crt \
  --client-tls-key  /etc/t4/tls/server.key
```

Clients connect with TLS but are not required to present a certificate. Use this when clients are etcd-compatible tools
or libraries that support TLS but not mTLS.

```bash
etcdctl --endpoints=https://localhost:3379 \
        --cacert /etc/t4/tls/ca.crt \
        put /hello world
```

### Mutual TLS (mTLS, client cert required)

Add `--client-tls-ca` to require clients to present a certificate signed by the given CA:

```bash
t4 run \
  ... \
  --client-tls-cert /etc/t4/tls/server.crt \
  --client-tls-key  /etc/t4/tls/server.key \
  --client-tls-ca   /etc/t4/tls/ca.crt
```

```bash
etcdctl --endpoints=https://localhost:3379 \
        --cacert  /etc/t4/tls/ca.crt  \
        --cert    /etc/t4/tls/client.crt \
        --key     /etc/t4/tls/client.key \
        put /hello world
```

Client TLS and peer mTLS are independent — each uses its own cert/key/CA and can be enabled or disabled separately.

---

## Authentication and RBAC

T4 implements the etcd v3 Auth API: username/password authentication with bearer tokens, and role-based access control
scoped to key prefixes. Auth state (users, roles, enabled flag) is stored in Pebble and flows through the WAL, so it is
replicated to followers and included in S3 checkpoints. Bearer tokens are persisted to Pebble and survive node
restarts — clients do not need to re-authenticate after a restart. Only a SHA-256 hash of each token is stored, so
the WAL, checkpoints and backups do not contain usable tokens; passwords are stored as bcrypt hashes.

Enable auth with `--auth-enabled`:

```bash
t4 run \
  ... \
  --auth-enabled \
  --token-ttl 300   # bearer token lifetime in seconds (default: 300)
```

### Initial setup

Auth cannot be enabled unless a `root` user exists. Bootstrap with `etcdctl`:

```bash
ETCDCTL_API=3 etcdctl --endpoints=localhost:3379 user add root
# Enter password at prompt

ETCDCTL_API=3 etcdctl --endpoints=localhost:3379 auth enable
```

Once enabled, all KV and Watch requests require a valid bearer token. The `root` user has unconditional access to all
keys via the built-in `root` role.

> **Note:** The `root` user and `root` role cannot be deleted while auth is enabled.

### Authenticating

```bash
ETCDCTL_API=3 etcdctl --endpoints=localhost:3379 \
  --user root:yourpassword \
  put /hello world
```

The etcd client library handles token acquisition and refresh automatically when `--user` is provided. Tokens expire
after `--token-ttl` seconds; the client re-authenticates transparently.

### Managing users

```bash
# Create a user
etcdctl --endpoints=localhost:3379 --user root:pass user add alice

# List users
etcdctl --endpoints=localhost:3379 --user root:pass user list

# Delete a user
etcdctl --endpoints=localhost:3379 --user root:pass user delete alice

# Change password
etcdctl --endpoints=localhost:3379 --user root:pass user passwd alice
```

### Managing roles

```bash
# Create a role
etcdctl --endpoints=localhost:3379 --user root:pass role add reader

# Grant read access to a key prefix
etcdctl --endpoints=localhost:3379 --user root:pass \
  role grant-permission reader read /data/ --prefix

# Grant write access to a specific key
etcdctl --endpoints=localhost:3379 --user root:pass \
  role grant-permission reader write /config/app

# Grant read+write access to a prefix
etcdctl --endpoints=localhost:3379 --user root:pass \
  role grant-permission writer readwrite /app/ --prefix

# Revoke a permission
etcdctl --endpoints=localhost:3379 --user root:pass \
  role revoke-permission reader /data/ --prefix

# List roles
etcdctl --endpoints=localhost:3379 --user root:pass role list

# Inspect a role's permissions
etcdctl --endpoints=localhost:3379 --user root:pass role get reader

# Delete a role
etcdctl --endpoints=localhost:3379 --user root:pass role delete reader
```

### Assigning roles to users

```bash
# Grant a role
etcdctl --endpoints=localhost:3379 --user root:pass \
  user grant-role alice reader

# Revoke a role
etcdctl --endpoints=localhost:3379 --user root:pass \
  user revoke-role alice reader

# List a user's roles
etcdctl --endpoints=localhost:3379 --user root:pass user get alice
```

### RBAC rule evaluation

A request is permitted when the authenticated user has at least one role whose permissions cover the requested key and
operation type:

| Operation            | Required permission |
|----------------------|---------------------|
| `Range` (Get / List) | `read`              |
| `Put`                | `write`             |
| `DeleteRange`        | `write`             |
| `Txn`                | `write`             |
| `Watch`              | `read`              |

A permission entry covers a key when:

- **Exact key** (`--prefix` omitted): the key matches exactly.
- **Prefix range** (`--prefix`): the key starts with the permission's key prefix (computed as
  `rangeEnd = prefix[:-1] + chr(ord(prefix[-1])+1)`).
- **Open-ended range** (`rangeEnd = "\x00"`): all keys ≥ the permission key.

The `root` role always passes all checks regardless of the key.

### Auth namespace protection

Keys under the `\x00auth/` prefix are reserved for internal auth storage (users, roles and tokens). The KV and Watch
services never expose or change them, for any user, including `root`: requests addressed to them return
`PermissionDenied`, and ranges, watches and deletes that span the prefix skip them.

### Rate limiting

To protect against brute-force attacks, T4 enforces a per-username rate limit on failed authentication attempts:

- **5 consecutive failures** within a **5-minute window** triggers a **15-minute lockout** for that username.
- Subsequent `Authenticate` calls during the lockout period return an error without checking the password.
- The lockout state is in-memory only and resets on node restart (intentional: a restart is already a privileged
  operation).
- All authentication outcomes are recorded in the `t4_auth_attempts_total` metric with a `result` label (`success`,
  `fail`, `locked`).

### Disabling auth

```bash
etcdctl --endpoints=localhost:3379 --user root:pass auth disable
```

Or restart the node without `--auth-enabled`. Auth state (users, roles) is preserved in Pebble — re-enabling auth later
restores the same configuration.

### Full example: read-only service account

```bash
# 1. Create the role with read access to /config/
etcdctl --user root:pass role add config-reader
etcdctl --user root:pass role grant-permission config-reader read /config/ --prefix

# 2. Create the user and assign the role
etcdctl --user root:pass user add svc-account
etcdctl --user root:pass user grant-role svc-account config-reader

# 3. The service account can read /config/ but not write
etcdctl --user svc-account:pass get /config/timeout   # OK
etcdctl --user svc-account:pass put /config/timeout 60s  # PermissionDenied
etcdctl --user svc-account:pass get /secrets/key         # PermissionDenied
```

---

## Observability

```bash
t4 run --metrics-addr 0.0.0.0:9090 ...
```

### Endpoints

| Path           | Description                                                                  |
|----------------|------------------------------------------------------------------------------|
| `GET /metrics` | Prometheus metrics                                                           |
| `GET /healthz` | 200 once the node has started; 503 once it has stopped and must be restarted |
| `GET /readyz`  | 200 when the node can complete a linearizable read within 2 s; `?exclude=linearizable_read` skips that check |

A node stops on its own when it cannot go on without a restart: a leader whose
lock another node took over, or a follower that cannot catch up with its
leader. `t4 run` then exits with status 1 and logs why; restarted, the node
rejoins as a follower. Run it under a supervisor that restarts it, such as
Kubernetes or systemd with `Restart=on-failure`.

### Inspecting S3 storage state

`t4 status` reads directly from S3 (no running node required) and prints the current checkpoint, object counts, and any
registered branch forks:

```bash
t4 status \
  --s3-bucket my-bucket \
  --s3-prefix t4/
```

For encrypted prefixes, include the same encryption key flags used by the node:

```bash
t4 status \
  --s3-bucket my-bucket \
  --s3-prefix t4/ \
  --object-store-encryption-key-file /etc/t4/object-key.b64
```

```
S3 status  s3://my-bucket/t4/

Latest checkpoint
  key:       checkpoint/0000000001/00000000000000000100/manifest.json
  revision:  100
  term:      1

Storage objects
  checkpoints: 7
  WAL segments: 43

Branch forks
  (none)
```

Use this to confirm a node is checkpointing regularly and to estimate how much storage GC will reclaim.

### Grafana dashboard

A pre-built Grafana dashboard is available for [download](/grafana-dashboard.json).

To import it:

1. In Grafana, go to **Dashboards → Import**.
2. Upload the JSON file or paste its contents.
3. Select your Prometheus datasource when prompted.
4. Set the **job** variable to match the scrape job name for your T4 instances (default: `t4`).

The dashboard contains eight sections:

| Section               | Panels                                                                                                         |
|-----------------------|----------------------------------------------------------------------------------------------------------------|
| **Cluster Health**    | Leader count (split-brain indicator), current revision, node roles, max follower lag, elections/hr, resyncs/hr |
| **Write Performance** | Throughput by op type, error rate, p50/p95/p99 write latency                                                   |
| **Read Performance**  | Throughput by op type, error rate, p50/p95/p99 read latency                                                    |
| **Watch Performance** | Active watches/prefixes, p50/p95/p99 watch scan latency, revision span, scanned vs matched log entries         |
| **Replication**       | Per-follower lag over time, forwarded write rate, forward round-trip latency                                   |
| **WAL & Checkpoints** | Upload rate, upload errors, upload duration, checkpoint frequency                                              |
| **Object Store (S3)** | Op rate by type, error rate, p50/p95/p99 latency                                                               |
| **Transactions**      | Rate by kind and result, sub-operation rate, p50/p95/p99 lock wait and prepare duration                        |

### Prometheus metrics

| Metric                           | Type      | Labels    | Description                                                                                           |
|----------------------------------|-----------|-----------|-------------------------------------------------------------------------------------------------------|
| `t4_writes_total`                | counter   | `op`      | Completed write operations                                                                            |
| `t4_write_errors_total`          | counter   | `op`      | Write operations that returned an error                                                               |
| `t4_write_duration_seconds`      | histogram | `op`      | Write latency (WAL + apply)                                                                           |
| `t4_reads_total`                 | counter   | `op`        | Completed client read operations (T4's own bookkeeping reads, such as lease expiry, are excluded)     |
| `t4_read_errors_total`           | counter   | `op`        | Client read operations that returned an error                                                         |
| `t4_read_duration_seconds`       | histogram | `op`        | Client read latency up to 10 s (local store execution, excluding follower sync)                       |
| `t4_forwarded_writes_total`      | counter   | `op`      | Writes forwarded from follower to leader                                                              |
| `t4_forward_duration_seconds`    | histogram | `op`      | Forwarded write round-trip latency                                                                    |
| `t4_current_revision`            | gauge     | —         | Latest applied revision                                                                               |
| `t4_compact_revision`            | gauge     | —         | Compaction watermark                                                                                  |
| `t4_db_size_bytes`               | gauge     | —         | On-disk size of the local Pebble database                                                             |
| `t4_role`                        | gauge     | `role`    | 1 for the active role (`leader`/`follower`/`single`)                                                  |
| `t4_replication_degraded`        | gauge     | —         | 1 while the leader flushes each batch to S3 for lack of follower ACKs                                 |
| `t4_wal_uploads_total`           | counter   | —         | WAL segments successfully uploaded                                                                    |
| `t4_wal_upload_errors_total`     | counter   | —         | Failed WAL segment uploads                                                                            |
| `t4_wal_upload_conflicts_total`  | counter   | —         | WAL segment uploads skipped because the object already existed                                        |
| `t4_wal_upload_duration_seconds` | histogram | —         | WAL segment upload latency                                                                            |
| `t4_wal_gc_segments_total`       | counter   | —         | WAL segments deleted from S3 after checkpointing                                                      |
| `t4_checkpoints_total`           | counter   | —         | Checkpoints written to S3                                                                             |
| `t4_elections_total`             | counter   | `outcome` | Election attempts (`won`/`lost`)                                                                      |
| `t4_failover_duration_seconds`   | histogram |           | Time from a follower last hearing the old leader to taking over                                       |
| `t4_follower_resyncs_total`      | counter   | `reason`  | Full resync events triggered on followers (`behind_leader_start` / `ring_buffer_miss` / `stream_gap`) |
| `t4_auth_attempts_total`         | counter   | `result`  | Authentication attempts (`success` / `fail` / `locked`)                                               |
| `t4_watch_active`                | gauge     | —         | Currently active watch subscriptions                                                                  |
| `t4_watch_active_prefixes`       | gauge     | —         | Distinct prefixes with active watch subscriptions                                                     |
| `t4_watch_scan_duration_seconds` | histogram | —         | Time spent scanning revision logs for watch delivery                                                  |
| `t4_watch_scan_revision_span`    | histogram | —         | Revision span covered by each watch scan                                                              |
| `t4_watch_scan_entries_total`    | counter   | `result`  | Watch scan entries by result (`scanned` / `matched`)                                                  |

`op` label values: `put`, `create`, `update`, `delete`, `compact` for write metrics; `get`, `exists`, `list`, `count` for read metrics.

---

### Distributed tracing

T4 emits [OpenTelemetry](https://opentelemetry.io/) spans for the write path and
for linearizable reads. Metrics tell you that p99 moved; spans tell you *which
phase* of a specific write was slow — which matters here because group commit
means a write's latency depends partly on the batch it landed in.

#### Enabling it

The `t4` binary turns tracing on when an OTLP endpoint is configured, using the
standard environment variables — there are no T4-specific tracing flags:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector.monitoring:4317 \
OTEL_SERVICE_NAME=t4 \
t4 run --data-dir /var/lib/t4
```

With no endpoint set, no provider is created and the span machinery is never
entered.

Traces are exported over **OTLP/gRPC**, which is port `4317` on a default
collector. `OTEL_EXPORTER_OTLP_PROTOCOL` is not consulted, so pointing the
endpoint at an OTLP/HTTP port such as `4318` will not work.

Sampling follows `OTEL_TRACES_SAMPLER` and `OTEL_TRACES_SAMPLER_ARG`
(`always_on`, `always_off`, `traceidratio`, and the `parentbased_*` variants),
defaulting to `parentbased_always_on`. Sample a busy cluster: at full rate every
write produces a trace. The Helm chart defaults to `parentbased_traceidratio`
at 1%.

#### Embedded usage

```go
node, err := t4.Open(t4.Config{
    // ...
    TracerProvider: tp, // nil turns tracing off
})
```

To propagate trace context from etcd clients into T4's spans, add
`TracingOptions` to the gRPC server:

```go
grpcOpts := t4etcd.NewServerOptions(authStore, tokens)
grpcOpts = append(grpcOpts, t4etcd.TracingOptions(tp)...)
srv := grpc.NewServer(grpcOpts...)
```

#### Spans

| Span | Emitted by |
|---|---|
| `t4.put`, `t4.create`, `t4.update`, `t4.delete`, `t4.delete_if_revision`, `t4.txn`, `t4.compact` | The write entry points |
| `t4.get`, `t4.exists`, `t4.list`, `t4.count` | Linearizable reads (the span covers the leader round trip) |
| `t4.wal.append` | Child of a write span: the group-commit WAL append, with `t4.batch_size` |
| `t4.peer.wait_quorum` | Child of a write span: waiting for follower ACKs; absent in single-node mode |

Only the `Linearizable*` read methods are traced. A plain `Get`, `List`,
`Exists`, or `Count` is served from the local store without a leader round trip
and produces no span.

On a follower, a write also produces a client span for the forward to the
leader, which links to the leader's spans — so one trace covers the whole path.

#### Key names are never recorded

Span attributes are exported to a collector, indexed, and retained, often in a
different trust domain than the cluster. T4 therefore never records a key in a
span. Instead the `t4.key_scope` attribute carries the first two path segments:

| Key | `t4.key_scope` |
|---|---|
| `/registry/secrets/prod/db-password` | `/registry/secrets` |
| `/registry/pods/default/nginx-abc123` | `/registry/pods` |

That is enough to attribute latency to a resource type, which is what these
questions are actually about, without exporting secret names, namespace names,
or a workload inventory, and without unbounded attribute cardinality.

#### Overhead when tracing is off

With no OTLP endpoint configured T4 installs no OpenTelemetry gRPC stats handler
at all, so a request allocates exactly what it would if the tracing code were
absent — a small `Range` measures an identical allocation count either way.

Turning tracing on costs roughly 25% more allocations per request. That cost is
the per-RPC tagging, which happens before the sampler is consulted, so
`OTEL_TRACES_SAMPLER=always_off` does not avoid it. To switch tracing off, unset
the endpoint rather than sampling it away.


## Performance

Numbers are from `go test -bench=. -benchtime=5s` on an Apple M4 Pro (12 cores, NVMe SSD). All tests use in-process
loopback — no real network or S3.

### Single-node (no peers, no S3)

Write latency is dominated by a single WAL fsync (~8 ms on NVMe). Concurrent writers are automatically batched by the
`commitLoop` into a single fsync per drain cycle (group commit).

| Operation                          | Throughput         | Latency    |
|------------------------------------|--------------------|------------|
| `Put` (serial)                     | ~123 writes/s      | 8.1 ms     |
| `Put` (12 concurrent writers)      | ~750 writes/s      | 1.3 ms avg |
| `Put` (192 concurrent writers)     | ~11,600 writes/s   | 86 µs avg  |
| `Get` / `LinearizableGet` (leader) | ~2,300,000 reads/s | 0.43 µs    |
| `List` (100 keys)                  | ~27,900 ops/s      | 36 µs      |

### 3-node cluster (localhost loopback)

Write latency = leader WAL fsync + quorum ACK round-trip (follower WAL fsync + network). On loopback, both nodes share
the same SSD so each write costs roughly two sequential fsyncs (~16 ms).

| Operation                     | Throughput      | Latency    |
|-------------------------------|-----------------|------------|
| `Put` (serial)                | ~43 writes/s    | 23 ms      |
| `Put` (12 concurrent writers) | ~224 writes/s   | 4.5 ms avg |
| `LinearizableGet` (follower)  | ~18,100 reads/s | 55 µs      |

With group commit, the per-write overhead of the quorum ACK round-trip disappears almost entirely under load — 12
concurrent writers improve from 43 to 224 writes/s by batching many writes into one ACK round.

### Impact of real-world latency

Write latency scales with inter-node RTT and S3 latency (single-node only):

| Scenario                          | Additional latency | Notes                                                          |
|-----------------------------------|--------------------|----------------------------------------------------------------|
| Cluster, same-host loopback       | +15 ms             | loopback gRPC + follower fsync                                 |
| Cluster, LAN (1 ms RTT)           | +9 ms              | ≈ follower fsync + 2× 0.5 ms network                           |
| Cluster, cross-AZ (5 ms RTT)      | +18 ms             | ≈ follower fsync + 2× 5 ms network                             |
| Cluster, cross-region (50 ms RTT) | +108 ms            | high-latency links hurt serial throughput most                 |
| Single-node, S3 upload            | +100–500 ms        | sync upload per WAL segment — use cluster mode for low latency |

In cluster mode, **S3 uploads are async** (disaster-recovery only) and add zero latency to the write path. Single-node
mode uploads each WAL segment to S3 synchronously; write latency is dominated by S3 round-trip, not local fsync. For
low-latency single-node deployments without S3, latency is entirely local disk (~8 ms NVMe).

Read latency on a follower includes one `ForwardGetRevision` gRPC call to the leader to obtain the current revision,
then a local Pebble lookup. On localhost this costs ~55 µs; on LAN expect ~1–2 ms; on cross-AZ ~10 ms.

---

## Durability and recovery

### What is durable

A write is durable when it has been:

- fsynced to the leader's WAL **and** ACKed by all connected followers (cluster mode) — the entry exists on at least two
  nodes' WALs before the caller sees success, **or**
- fsynced to the local WAL **and** the WAL segment has been uploaded to S3 (single-node mode).

In cluster mode S3 is disaster-recovery only (both nodes fail simultaneously). WAL uploads are fully async and do not
affect write latency. In single-node mode without S3, durability depends entirely on local disk.

### Recovery procedure

On startup, T4 always performs:

1. Read `manifest/latest` from S3 → get the latest checkpoint key and revision.
2. If the local Pebble database is absent, restore the checkpoint from S3.
3. Open the local Pebble database.
4. Replay all local WAL segments (`.wal` files in `<data-dir>/wal/`) that are newer than the checkpoint.
5. Replay any WAL segments uploaded to S3 that are newer than the checkpoint and not already replayed locally.
6. Run leader election (cluster mode) or become single-node.

Steps 4–5 ensure that no committed write is lost even if the node is killed between WAL writes and checkpoint creation.

### S3 unavailability

In cluster mode, S3 uploads are fully async — WAL segments and checkpoints are uploaded in the background without
blocking writes. In single-node mode, each WAL segment is uploaded to S3 synchronously before the write is acknowledged.
In both modes, on restart local WAL segments are replayed first, so no data written to the local WAL is lost even if it
was never uploaded to S3.

---

## Storage management

### Local database size

As a sizing reference, a local Pebble database with 1,000,000 live keys and 256-byte varied values measured about **317
MiB on disk after compaction** (roughly **332 bytes per key**). This includes T4's live key index and revision log
entries. The test used keys like `/size/000000001`, so longer keys add directly to the total.

For the same 256-byte value size:

|   Live keys | Local DB size | Basis        |
|------------:|--------------:|--------------|
|   1 million |      ~317 MiB | measured     |
|  10 million |      ~3.0 GiB | measured     |
| 100 million |       ~30 GiB | extrapolated |
|   1 billion |      ~300 GiB | extrapolated |

For 1,000,000 live keys:

| Value size | Local DB size | Bytes per key |
|-----------:|--------------:|--------------:|
|       64 B |       ~95 MiB |        ~100 B |
|      128 B |      ~159 MiB |        ~167 B |
|      256 B |      ~317 MiB |        ~332 B |
|      1 KiB |     ~1.04 GiB |      ~1,118 B |
|      4 KiB |      ~4.0 GiB |      ~4,279 B |

Actual size varies with key length, value compressibility, update/delete history, and Pebble compaction state. S3 stores
the same logical database as checkpoint SSTs plus retained WAL segments; a single latest checkpoint is usually in the
same range as the compacted local DB, while total S3 usage depends on checkpoint retention, WAL retention, and
branch-pinned SSTs.

### History compaction

History compaction bounds the local revision history kept in Pebble. It removes old overwritten/deleted versions while
preserving the current value of every live key. This is separate from checkpoints and S3 garbage collection:

- Compaction changes what historical reads and watch replays are available.
- Checkpoints preserve a restorable current database snapshot.
- `t4 gc` removes old checkpoint/WAL/SST objects from S3 after they are no longer needed.

After compaction, reads below the compact revision return `ErrCompacted`, and watches starting at or below the compact
revision receive an etcd-compatible `mvcc: required revision has been compacted` cancellation. Kubernetes-style clients
recover by relisting and starting a new watch from the fresh list revision.

Automatic compaction is disabled by default. You can enable one of two strategies.

#### Time-window strategy

Use `time` when the operational policy is "keep roughly the last N hours/days of change history":

```bash
t4 run \
  --auto-compact-mode time \
  --auto-compact-retention 168h \
  --auto-compact-sample-interval 24h
```

T4 samples the current revision over time, then compacts to the newest sample at or before `now - retention`. With the
example above, T4 keeps at least one week of history and up to roughly one extra day because samples are daily. If
`--auto-compact-sample-interval` is omitted, it defaults to `clamp(retention/7, 1m, 24h)`, so a one-week retention
defaults to daily sampling.

Use a smaller sample interval when the cutoff needs to be tighter; use a larger interval when a little extra retained
history is acceptable and you want fewer metadata samples.

#### Revision-window strategy

Use `revision` when the operational policy is "keep the last N revisions" regardless of wall-clock time:

```bash
t4 run \
  --auto-compact-mode revision \
  --auto-compact-retain-revisions 100000 \
  --auto-compact-interval 1m
```

On each check, T4 compacts to approximately `CurrentRevision - retainRevisions`. This strategy has no timestamp sampling
and reacts directly to write volume: a busy cluster reaches the compaction horizon quickly, while an idle cluster keeps
the same history longer in wall-clock time.

#### Choosing a strategy

| Goal                                                           | Recommended mode |
|----------------------------------------------------------------|------------------|
| Keep a human retention window such as 24 hours or 7 days       | `time`           |
| Keep replay capacity proportional to write volume              | `revision`       |
| Preserve all history until explicit operator/client compaction | `off`            |

For Kubernetes/control-plane workloads, avoid compacting too close to HEAD. A wider window reduces relist churn for
clients that fall behind. A common starting point is `time` mode with at least several hours of retention, or a revision
window large enough to cover the largest expected watch outage.

You can still call `Node.Compact(ctx, revision)` or the etcd Compact API directly for exact operator-controlled
compaction.

### Garbage collection

The leader garbage-collects S3 automatically after each checkpoint: it keeps the two most recent checkpoints (plus the
one `manifest/latest` names and any pinned by a branch), deletes the SSTs only the dropped checkpoints referenced,
deletes WAL segments that the new checkpoint covers and every connected follower has applied, and sweeps `sst/` for SSTs
no checkpoint references and that are not live on the leader — tables Pebble compacted away between checkpoints, and
ones followers uploaded. A swept SST is deleted only once two consecutive sweeps found it unreferenced, so it takes two
checkpoint intervals to go. GC runs only while the leader's lease is valid.

`t4 gc` runs the same passes, except the `sst/` sweep, from outside the cluster, with its own retention:

```bash
t4 gc \
  --s3-bucket my-bucket \
  --s3-prefix t4/ \
  --keep 3
```

For encrypted prefixes, run GC with the same encryption key flags so branch registry entries, manifests, and checkpoint
indexes can be decrypted before deletion decisions are made.

`--keep` (default: 3) sets how many of the most recent checkpoints to retain. The command performs three passes in
order:

1. **Checkpoint GC** — deletes old checkpoint archives beyond the `--keep` window.
2. **Orphan SST GC** — deletes SST files exclusively referenced by the deleted checkpoints.
3. **WAL segment GC** — deletes WAL segments whose entire revision range is covered by the latest surviving checkpoint.

Output:

```
GC complete
  checkpoints deleted: 4
  orphan SSTs deleted: 31
  WAL segments deleted: 18
```

#### Branch safety

Before deleting any checkpoint, `t4 gc` reads all active branch registrations. Any checkpoint pinned by an active branch
is skipped unconditionally — even if it falls outside the `--keep` window. The SSTs it references are also excluded from
orphan deletion.

- Call `t4 branch fork` **before** running GC on the source.
- Call `t4 branch unfork` only after the branch node is fully decommissioned.

---

## Branching

Branches let you fork a database at any checkpoint with zero S3 data copies. SST files are content-addressed and shared
between the source and all branches — no data is duplicated.

### Requirements

- S3 versioning is **not** required.
- The source database must have at least one checkpoint.

### Creating a branch (CLI)

```bash
# 1. Register the branch against the source store.
#    Prints the checkpoint key — save it.
t4 branch fork \
  --s3-bucket my-bucket \
  --s3-prefix t4/ \
  --branch-id my-branch

# Output: checkpoint/0000000001/00000000000000000100/manifest.json

# 2. Start the branch node, pointing it at the source.
t4 run \
  --data-dir          /var/lib/t4-branch \
  --listen            0.0.0.0:3379 \
  --s3-bucket         my-bucket \
  --s3-prefix         t4-branch/ \
  --branch-prefix     t4/ \
  --branch-checkpoint checkpoint/0000000001/00000000000000000100/manifest.json
```

On first boot the branch node downloads SSTs and Pebble metadata from the source prefix. On subsequent restarts
`--branch-checkpoint` is ignored (the local data directory already exists).

For encrypted source prefixes, pass the source key to `t4 branch fork` and to the branch node. Source and branch prefixes
must use the same key when the branch inherits SSTs from the source.

### Creating a branch (Go library)

```go
import "github.com/t4db/t4"
import "github.com/t4db/t4/pkg/object"

sourceStore := object.NewS3Store(object.S3Config{Bucket: "my-bucket", Prefix: "t4/"})
branchStore := object.NewS3Store(object.S3Config{Bucket: "my-bucket", Prefix: "t4-branch/"})

// Register and get the checkpoint key.
cpKey, err := t4.Fork(ctx, sourceStore, "my-branch")
if err != nil {
    log.Fatal(err)
}

// Start the branch node.
node, err := t4.Open(t4.Config{
    DataDir:       "/var/lib/t4-branch",
    ObjectStore:   branchStore,
    AncestorStore: sourceStore,
    BranchPoint: &t4.BranchPoint{
        SourceStore:   sourceStore,
        CheckpointKey: cpKey,
    },
})
```

### Forking from a specific checkpoint

By default `Fork` uses the latest checkpoint. To fork from an earlier revision, call `checkpoint.RegisterBranch`
directly with the specific key:

```bash
# CLI
t4 branch fork \
  --s3-bucket my-bucket --s3-prefix t4/ \
  --branch-id my-branch \
  --checkpoint checkpoint/0000000001/00000000000000000050/manifest.json
```

```go
// Go — use the internal package directly for a specific key
import "github.com/t4db/t4/internal/checkpoint"

cpKey := "checkpoint/0000000001/00000000000000000050/manifest.json"
if err := checkpoint.RegisterBranch(ctx, sourceStore, "my-branch", cpKey); err != nil {
    log.Fatal(err)
}
```

### Removing a branch

When the branch is no longer needed, unregister it so the source's GC can reclaim unused SSTs:

```bash
t4 branch unfork \
  --s3-bucket my-bucket \
  --s3-prefix t4/ \
  --branch-id my-branch
```

```go
if err := t4.Unfork(ctx, sourceStore, "my-branch"); err != nil {
    log.Fatal(err)
}
```

### Use cases

**Point-in-time recovery** — fork from a checkpoint taken before a bad write, validate, then promote.

**Blue/green migrations** — run a schema migration against a branch with production data, test it, then cut over.

**DR drills** — spin up a replica in a different region from a fork, verify integrity, then shut it down.

**Parallel testing** — fork the same production snapshot for multiple independent test runs.

---

## Point-in-time restore (S3 versioning)

> **Note**: this mechanism requires S3 versioning to be enabled on the bucket. For most use
> cases, [Branching](#branching) is simpler and does not require versioning.

`RestorePoint` bootstraps a new node from a specific set of S3 object version IDs captured at a past moment.
See [API reference — Point-in-time restore](/api/#point-in-time-restore-s3-versioning) for the Go API.

### Requirements

- S3 versioning must be enabled on the bucket **before** the first write.

### Capturing a restore point

```bash
# Find the current checkpoint key.
aws s3 cp s3://my-bucket/source-prefix/manifest/latest - | jq .

# Download that checkpoint index and record version IDs for the index,
# every listed sst_files object, and every checkpoint-local pebble_meta file.
aws s3api list-object-versions \
  --bucket my-bucket \
  --prefix source-prefix/checkpoint/ \
  --query 'Versions[?IsLatest==`true`].[Key,VersionId]' \
  --output json

aws s3api list-object-versions \
  --bucket my-bucket \
  --prefix source-prefix/sst/ \
  --query 'Versions[?IsLatest==`true`].[Key,VersionId]' \
  --output json

# List WAL segments and their version IDs.
aws s3api list-object-versions \
  --bucket my-bucket \
  --prefix source-prefix/wal/ \
  --query 'Versions[?IsLatest==`true`].[Key,VersionId]' \
  --output json
```

The checkpoint index alone is not a complete restore point. Include the versions for all SST and Pebble metadata objects
referenced by the index, otherwise source checkpoint GC can delete live metadata before the restore runs.
