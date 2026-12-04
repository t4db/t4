package robustness

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

// s3Config points the cluster at an S3-compatible object store. Multi-node
// clusters need one: nodes elect a leader and find each other through it.
type s3Config struct {
	endpoint, region, bucket, access, secret string
	// raft runs the cluster in Raft mode (T4_ROBUSTNESS_CONSENSUS=raft).
	raft bool
}

// s3FromEnv returns the object store configured by the environment, or false
// when T4_ROBUSTNESS_S3 is unset.
func s3FromEnv() (s3Config, bool) {
	if os.Getenv("T4_ROBUSTNESS_S3") == "" {
		return s3Config{}, false
	}
	return s3Config{
		endpoint: envOr("S3_ENDPOINT", "http://127.0.0.1:9000"),
		region:   envOr("S3_REGION", "us-east-1"),
		bucket:   envOr("S3_BUCKET", "t4-robustness"),
		access:   envOr("S3_ACCESS_KEY", "t4testadmin"),
		secret:   envOr("S3_SECRET_KEY", "t4testadmin"),
		raft:     os.Getenv("T4_ROBUSTNESS_CONSENSUS") == "raft",
	}, true
}

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

// ensureBucket creates the bucket unless it exists, retrying while the
// server comes up.
func ensureBucket(ctx context.Context, cfg s3Config) error {
	endpoint := strings.TrimPrefix(strings.TrimPrefix(cfg.endpoint, "http://"), "https://")
	client, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.access, cfg.secret, ""),
		Secure: strings.HasPrefix(cfg.endpoint, "https://"),
		Region: cfg.region,
	})
	if err != nil {
		return err
	}
	var lastErr error
	for range 30 {
		exists, err := client.BucketExists(ctx, cfg.bucket)
		if err == nil && exists {
			return nil
		}
		if err == nil {
			err = client.MakeBucket(ctx, cfg.bucket, minio.MakeBucketOptions{Region: cfg.region})
			if err == nil {
				return nil
			}
		}
		lastErr = err
		time.Sleep(time.Second)
	}
	return fmt.Errorf("ensure bucket %q: %w", cfg.bucket, lastErr)
}

// cluster is a set of `t4 run` processes sharing one S3 prefix, or a single
// node without S3.
type cluster struct {
	t     *testing.T
	nodes []*node
	raft  bool // Raft mode
}

type node struct {
	name        string
	dataDir     string
	clientAddr  string
	metricsAddr string
	args        []string
	logPath     string
	// peerProxy fronts the node's peer listener: peers reach the node
	// through it. s3Proxy is the node's only way to the object store.
	peerProxy, s3Proxy *proxy

	mu     sync.Mutex
	cmd    *exec.Cmd
	exited chan struct{}
	// down is set once the test stops the node for good, so that it is not
	// restarted.
	down bool
	// restarts counts the times the node exited on its own and was
	// restarted.
	restarts int
}

func newCluster(t *testing.T, bin string, size int, s3 *s3Config) *cluster {
	t.Helper()
	c := &cluster{t: t, raft: s3 != nil && s3.raft}
	dir := t.TempDir()
	prefix := fmt.Sprintf("%s-%d", strings.ReplaceAll(t.Name(), "/", "_"), time.Now().UnixNano())
	for i := range size {
		n := &node{
			name:        fmt.Sprintf("n%d", i+1),
			dataDir:     filepath.Join(dir, fmt.Sprintf("n%d", i+1), "data"),
			clientAddr:  freeAddr(t),
			metricsAddr: freeAddr(t),
		}
		n.logPath = filepath.Join(dir, n.name, "t4.log")
		n.args = []string{"run",
			"--node-id", n.name,
			"--data-dir", n.dataDir,
			"--listen", n.clientAddr,
			"--metrics-addr", n.metricsAddr,
			"--log-level", "info",
		}
		if s3 != nil {
			peer := freeAddr(t)
			n.peerProxy = newProxy(t, peer)
			scheme, host, _ := strings.Cut(s3.endpoint, "://")
			n.s3Proxy = newProxy(t, host)
			n.args = append(n.args,
				"--peer-listen", peer,
				"--advertise-peer", n.peerProxy.addr(),
				"--s3-endpoint", scheme+"://"+n.s3Proxy.addr(),
				"--s3-region", s3.region,
				"--s3-bucket", s3.bucket,
				"--s3-prefix", prefix,
				"--s3-access-key-id", s3.access,
				"--s3-secret-access-key", s3.secret,
				// Fail over quickly after the leader is killed.
				"--follower-max-retries", "2",
				"--leader-watch-interval-sec", "2",
			)
			if s3.raft {
				n.args = append(n.args, "--consensus", "raft")
			}
		}
		if err := os.MkdirAll(filepath.Dir(n.logPath), 0o755); err != nil {
			t.Fatal(err)
		}
		c.nodes = append(c.nodes, n)
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			n.mu.Lock()
			n.down = true
			n.mu.Unlock()
			n.kill()
		}
		if t.Failed() {
			for _, n := range c.nodes {
				t.Logf("%s log: %s", n.name, n.logPath)
			}
		}
	})
	return c
}

func (c *cluster) start(ctx context.Context, bin string) error {
	for _, n := range c.nodes {
		if err := n.start(bin); err != nil {
			return err
		}
	}
	return c.waitReady(ctx)
}

// waitReady waits until every node serves linearizable reads, which in a
// cluster also means a leader has been elected, and then until the leader has
// a follower replicating from it.
func (c *cluster) waitReady(ctx context.Context) error {
	for _, n := range c.nodes {
		if err := n.waitReady(ctx); err != nil {
			return err
		}
	}
	return c.waitReplicated(ctx)
}

// waitReplicated waits until the leader has at least one follower connected.
//
// Serving a linearizable read does not imply that one has. A leader with no
// follower cannot make a write durable by replication, so it uploads every
// batch to object storage before acknowledging it — one synchronous PUT per
// batch, which the leader announces as "replication below ACK target". That is
// correct behavior and far slower than the replicated path, slow enough that
// traffic started inside that window loses about half its requests to the
// profile's 200 ms timeout. The run is then discarded for not reaching
// MinimalQPS before the failpoint, which says nothing about T4.
//
// A single node has no peers to wait for, and never enters that mode. A Raft
// mode leader never does either, as its writes wait for a majority: it
// waits instead until every node votes, so a failpoint meets the whole
// cluster rather than a leader with learners.
func (c *cluster) waitReplicated(ctx context.Context) error {
	if len(c.nodes) == 1 {
		return nil
	}
	var lastErr error
	for {
		if lastErr = c.replicated(ctx); lastErr == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("replication not ready: %w", lastErr)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// replicated reports the reason the leader is not yet replicating, or nil once
// it is.
func (c *cluster) replicated(ctx context.Context) error {
	l, err := c.leader(ctx)
	if err != nil {
		return err
	}
	if c.raft {
		voters, err := l.metric(ctx, raftVotersMetric)
		if err != nil {
			return fmt.Errorf("%s voters: %w", l.name, err)
		}
		if voters != len(c.nodes) {
			return fmt.Errorf("leader %s has %d voters, want %d", l.name, voters, len(c.nodes))
		}
		return nil
	}
	followers, err := l.connectedFollowers(ctx)
	if err != nil {
		return fmt.Errorf("%s followers: %w", l.name, err)
	}
	if followers == 0 {
		return fmt.Errorf("leader %s has no follower connected", l.name)
	}
	return nil
}

func (c *cluster) endpoints() []string {
	eps := make([]string, 0, len(c.nodes))
	for _, n := range c.nodes {
		eps = append(eps, n.clientAddr)
	}
	return eps
}

// dataDirs maps node names to the directories a failure report keeps: each
// node's data and its log.
func (c *cluster) dataDirs() map[string]string {
	dirs := make(map[string]string, len(c.nodes))
	for _, n := range c.nodes {
		dirs[n.name] = filepath.Dir(n.logPath)
	}
	return dirs
}

// leader returns the node that reports itself leader.
func (c *cluster) leader(ctx context.Context) (*node, error) {
	for _, n := range c.nodes {
		resp, err := n.status(ctx)
		if err == nil && resp.Leader != 0 {
			return n, nil
		}
	}
	return nil, errors.New("no node reports itself leader")
}

func (n *node) start(bin string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	logFile, err := os.OpenFile(n.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	cmd := exec.Command(bin, n.args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = dieWithParent()
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return fmt.Errorf("start %s: %w", n.name, err)
	}
	exited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		_ = logFile.Close()
		close(exited)
		n.restartIfExited(bin, cmd)
	}()
	n.cmd, n.exited = cmd, exited
	return nil
}

// restartIfExited restarts the node if cmd exited without the test stopping
// it, as a supervisor such as systemd or Kubernetes would: t4 exits when the
// node stops on its own, for example a leader that steps down, and rejoins as
// a follower once restarted.
func (n *node) restartIfExited(bin string, cmd *exec.Cmd) {
	n.mu.Lock()
	stopped := n.down || n.cmd != cmd
	if !stopped {
		n.cmd = nil
		n.restarts++
	}
	n.mu.Unlock()
	if stopped {
		return
	}
	time.Sleep(time.Second)
	n.mu.Lock()
	down := n.down || n.cmd != nil
	n.mu.Unlock()
	if !down {
		_ = n.start(bin)
	}
}

// kill stops the node with SIGKILL and waits for it to exit.
func (n *node) kill() {
	n.signal(syscall.SIGKILL)
}

// stop stops the node with SIGTERM, letting it shut down gracefully.
func (n *node) stop() {
	n.signal(syscall.SIGTERM)
}

func (n *node) signal(sig syscall.Signal) {
	n.mu.Lock()
	cmd, exited := n.cmd, n.exited
	n.cmd = nil
	n.mu.Unlock()
	if cmd == nil {
		return
	}
	_ = cmd.Process.Signal(sig)
	select {
	case <-exited:
	case <-time.After(30 * time.Second):
		_ = cmd.Process.Kill()
		<-exited
	}
}

func (n *node) client() (*clientv3.Client, error) {
	return clientv3.New(clientv3.Config{
		Endpoints:   []string{n.clientAddr},
		DialTimeout: time.Second,
		Logger:      zap.NewNop(),
	})
}

func (n *node) status(ctx context.Context) (*clientv3.StatusResponse, error) {
	c, err := n.client()
	if err != nil {
		return nil, err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return c.Status(ctx, n.clientAddr)
}

// followerLagMetric is the leader's per-follower lag gauge. The leader
// publishes one series per follower once it has acknowledged an entry, and
// deletes the series when that follower disconnects, so the number of series
// is the number of followers replicating from this node right now.
const followerLagMetric = "t4_follower_lag_revisions{"

// raftVotersMetric is a Raft mode node's count of voters.
const raftVotersMetric = `t4_raft_members{role="voter"} `

// connectedFollowers counts the followers replicating from this node. It is
// read over the metrics endpoint because nothing on the client API reports it,
// and it is zero on a node that is not the leader.
func (n *node) connectedFollowers(ctx context.Context) (int, error) {
	lines, err := n.metrics(ctx)
	followers := 0
	for _, l := range lines {
		if strings.HasPrefix(l, followerLagMetric) {
			followers++
		}
	}
	return followers, err
}

// metric returns the value of the series whose line starts with prefix,
// or 0 if the node has none.
func (n *node) metric(ctx context.Context, prefix string) (int, error) {
	lines, err := n.metrics(ctx)
	for _, l := range lines {
		if v, ok := strings.CutPrefix(l, prefix); ok {
			f, err := strconv.ParseFloat(v, 64)
			return int(f), err
		}
	}
	return 0, err
}

// metrics returns the lines of the node's /metrics.
func (n *node) metrics(ctx context.Context) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+n.metricsAddr+"/metrics", nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET /metrics: %s", resp.Status)
	}
	var lines []string
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	return lines, sc.Err()
}

func (n *node) waitReady(ctx context.Context) error {
	c, err := n.client()
	if err != nil {
		return err
	}
	defer c.Close()
	var lastErr error
	for {
		rctx, cancel := context.WithTimeout(ctx, time.Second)
		_, lastErr = c.Get(rctx, "health")
		cancel()
		if lastErr == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s not ready: %w (log: %s)", n.name, lastErr, n.logPath)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

var (
	portMu   sync.Mutex
	usedPort = map[int]bool{}
)

// freeAddr returns a 127.0.0.1 address with a free port below the kernels'
// ephemeral ranges, never the same one twice, as tests/etcddiff does.
func freeAddr(t *testing.T) string {
	t.Helper()
	portMu.Lock()
	defer portMu.Unlock()
	for range 1000 {
		port := 20000 + rand.Intn(12000)
		if usedPort[port] {
			continue
		}
		l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			continue
		}
		addr := l.Addr().String()
		_ = l.Close()
		usedPort[port] = true
		return addr
	}
	t.Fatal("no free port")
	return ""
}

func TestConnectedFollowers(t *testing.T) {
	// A leader with two followers, as promhttp renders it, surrounded by the
	// metrics that share its prefix: only the per-follower series count.
	const body = `# HELP t4_follower_lag_revisions Number of revisions the follower is behind the leader (0 = fully caught up).
# TYPE t4_follower_lag_revisions gauge
t4_follower_lag_revisions{follower_id="n2"} 0
t4_follower_lag_revisions{follower_id="n3"} 4
# HELP t4_follower_resyncs_total Total follower resyncs.
# TYPE t4_follower_resyncs_total counter
t4_follower_resyncs_total 1
# HELP t4_replication_degraded 1 when the leader cannot meet its follower ACK target.
# TYPE t4_replication_degraded gauge
t4_replication_degraded 0
`
	for _, tc := range []struct {
		name    string
		code    int
		body    string
		want    int
		wantErr bool
	}{
		{name: "two followers", code: 200, body: body, want: 2},
		// A node that is not the leader, or a leader no follower has reached
		// yet, publishes no series at all: promhttp omits an empty family.
		{name: "no followers", code: 200, body: "t4_replication_degraded 1\n", want: 0},
		{name: "unavailable", code: 503, body: "", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.code)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			n := &node{metricsAddr: strings.TrimPrefix(srv.URL, "http://")}
			got, err := n.connectedFollowers(t.Context())
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, want error: %v", err, tc.wantErr)
			}
			if !tc.wantErr && got != tc.want {
				t.Errorf("connectedFollowers = %d, want %d", got, tc.want)
			}
		})
	}
}
