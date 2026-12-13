package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dcpConfig "github.com/Trendyol/go-dcp/config"
	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/couchbase/gocbcore/v10"

	"github.com/Trendyol/go-dcp-cassandra/config"
)

const (
	travelSampleExpectedDocs = 31591
	integrationKeyspace      = "dcp_integration"
)

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func cbHost() string        { return envOrDefault("CB_HOST", "localhost:8091") }
func cbUser() string        { return envOrDefault("CB_USERNAME", "user") }
func cbPass() string        { return envOrDefault("CB_PASSWORD", "password") }
func cassandraHost() string { return envOrDefault("CASSANDRA_HOST", "localhost:9042") }

func waitForCassandra(t *testing.T) *gocql.Session {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	var lastErr error
	for time.Now().Before(deadline) {
		cluster := gocql.NewCluster(cassandraHost())
		cluster.ConnectTimeout = 5 * time.Second
		cluster.Timeout = 15 * time.Second
		cluster.Consistency = gocql.LocalOne
		cluster.DisableInitialHostLookup = true
		sess, err := cluster.CreateSession()
		if err == nil {
			if err = sess.Query("SELECT now() FROM system.local").Exec(); err == nil {
				return sess
			}
			sess.Close()
		}
		lastErr = err
		time.Sleep(2 * time.Second)
	}
	t.Fatalf("Cassandra %s did not become ready: %v", cassandraHost(), lastErr)
	return nil
}

func ensureKeyspace(t *testing.T, sess *gocql.Session, keyspace string) {
	t.Helper()
	cql := fmt.Sprintf(
		"CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
		keyspace,
	)
	if err := sess.Query(cql).Exec(); err != nil {
		t.Fatalf("create keyspace %s: %v", keyspace, err)
	}
}

func recreateTable(t *testing.T, sess *gocql.Session, keyspace, table, schema string) {
	t.Helper()
	if err := sess.Query(fmt.Sprintf("DROP TABLE IF EXISTS %s.%s", keyspace, table)).Exec(); err != nil {
		t.Fatalf("drop table %s.%s: %v", keyspace, table, err)
	}
	if err := sess.Query(fmt.Sprintf("CREATE TABLE %s.%s (%s)", keyspace, table, schema)).Exec(); err != nil {
		t.Fatalf("create table %s.%s: %v", keyspace, table, err)
	}
}

func countRows(t *testing.T, sess *gocql.Session, keyspace, table string) int {
	t.Helper()
	iter := sess.Query(fmt.Sprintf("SELECT id FROM %s.%s", keyspace, table)).PageSize(5000).Iter()
	var id string
	n := 0
	for iter.Scan(&id) {
		n++
	}
	if err := iter.Close(); err != nil {
		t.Fatalf("scan %s.%s failed: %v", keyspace, table, err)
	}
	return n
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, desc)
}

func flushBucket(t *testing.T, bucket string) {
	t.Helper()
	url := fmt.Sprintf("http://%s/pools/default/buckets/%s/controller/doFlush", cbHost(), bucket)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, nil)
	if err != nil {
		t.Fatalf("build flush request: %v", err)
	}
	req.SetBasicAuth(cbUser(), cbPass())
	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("flush bucket %s: %v", bucket, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("flush bucket %s returned %d: %s", bucket, resp.StatusCode, string(body))
	}

	// Wait until bucket reports healthy and empty.
	waitForCondition(t, 45*time.Second, "bucket "+bucket+" flushed & healthy", func() bool {
		statURL := fmt.Sprintf("http://%s/pools/default/buckets/%s", cbHost(), bucket)
		r, err := http.NewRequestWithContext(context.Background(), http.MethodGet, statURL, nil)
		if err != nil {
			return false
		}
		r.SetBasicAuth(cbUser(), cbPass())
		res, err := client.Do(r)
		if err != nil {
			return false
		}
		defer res.Body.Close()
		var parsed struct {
			BasicStats struct {
				ItemCount int `json:"itemCount"`
			} `json:"basicStats"`
			Nodes []struct {
				Status string `json:"status"`
			} `json:"nodes"`
		}
		if err := json.NewDecoder(res.Body).Decode(&parsed); err != nil {
			return false
		}
		return parsed.BasicStats.ItemCount == 0 && len(parsed.Nodes) > 0 && parsed.Nodes[0].Status == "healthy"
	})
}

func openKVAgent(t *testing.T, bucket string) *gocbcore.Agent {
	t.Helper()
	agent, err := gocbcore.CreateAgent(&gocbcore.AgentConfig{
		SeedConfig: gocbcore.SeedConfig{
			HTTPAddrs: []string{cbHost()},
		},
		BucketName: bucket,
		SecurityConfig: gocbcore.SecurityConfig{
			Auth: gocbcore.PasswordAuthProvider{
				Username: cbUser(),
				Password: cbPass(),
			},
		},
		IoConfig: gocbcore.IoConfig{
			UseCollections: true,
		},
	})
	if err != nil {
		t.Fatalf("create gocbcore agent for %s: %v", bucket, err)
	}
	waitCh := make(chan error, 1)
	_, err = agent.WaitUntilReady(time.Now().Add(30*time.Second), gocbcore.WaitUntilReadyOptions{}, func(_ *gocbcore.WaitUntilReadyResult, e error) {
		waitCh <- e
	})
	if err != nil {
		_ = agent.Close()
		t.Fatalf("WaitUntilReady submit for %s: %v", bucket, err)
	}
	if err := <-waitCh; err != nil {
		_ = agent.Close()
		t.Fatalf("WaitUntilReady %s: %v", bucket, err)
	}
	t.Cleanup(func() { _ = agent.Close() })
	return agent
}

func kvUpsert(t *testing.T, agent *gocbcore.Agent, scope, collection, key string, val []byte, expiry uint32) {
	t.Helper()
	done := make(chan error, 1)
	_, err := agent.Set(gocbcore.SetOptions{
		Key:            []byte(key),
		Value:          val,
		ScopeName:      scope,
		CollectionName: collection,
		Expiry:         expiry,
		Deadline:       time.Now().Add(15 * time.Second),
	}, func(_ *gocbcore.StoreResult, e error) {
		done <- e
	})
	if err != nil {
		t.Fatalf("kvUpsert submit %s: %v", key, err)
	}
	if err := <-done; err != nil {
		t.Fatalf("kvUpsert %s.%s/%s: %v", scope, collection, key, err)
	}
}

func kvDelete(t *testing.T, agent *gocbcore.Agent, scope, collection, key string) {
	t.Helper()
	done := make(chan error, 1)
	_, err := agent.Delete(gocbcore.DeleteOptions{
		Key:            []byte(key),
		ScopeName:      scope,
		CollectionName: collection,
		Deadline:       time.Now().Add(15 * time.Second),
	}, func(_ *gocbcore.DeleteResult, e error) {
		done <- e
	})
	if err != nil {
		t.Fatalf("kvDelete submit %s: %v", key, err)
	}
	if err := <-done; err != nil {
		t.Fatalf("kvDelete %s.%s/%s: %v", scope, collection, key, err)
	}
}

// kvTouchRead triggers Couchbase lazy expiration check on a key so DcpExpiration is emitted promptly.
func kvTouchRead(t *testing.T, agent *gocbcore.Agent, scope, collection, key string) {
	t.Helper()
	done := make(chan struct{}, 1)
	_, err := agent.Get(gocbcore.GetOptions{
		Key:            []byte(key),
		ScopeName:      scope,
		CollectionName: collection,
		Deadline:       time.Now().Add(5 * time.Second),
	}, func(_ *gocbcore.GetResult, _ error) {
		done <- struct{}{}
	})
	if err == nil {
		<-done
	}
}

func baseConnectorConfig(bucket, groupName, keyspace string, readOnlyMeta bool) config.Connector {
	return config.Connector{
		Dcp: dcpConfig.Dcp{
			Hosts:      []string{cbHost()},
			Username:   cbUser(),
			Password:   cbPass(),
			BucketName: bucket,
			RollbackMitigation: dcpConfig.RollbackMitigation{
				Disabled: true,
			},
			API: dcpConfig.API{
				Disabled: true,
			},
			Dcp: dcpConfig.ExternalDcp{
				Group: dcpConfig.DCPGroup{
					Name: groupName,
				},
			},
			Metadata: dcpConfig.Metadata{
				Type:     dcpConfig.MetadataTypeCouchbase,
				ReadOnly: readOnlyMeta,
				Config: map[string]string{
					"bucket":     "checkpoint-bucket-name",
					"scope":      "_default",
					"collection": "_default",
				},
			},
		},
		Cassandra: config.Cassandra{
			Hosts:                    []string{cassandraHost()},
			Keyspace:                 keyspace,
			Consistency:              "LOCAL_ONE",
			Timeout:                  15 * time.Second,
			ConnectTimeout:           10 * time.Second,
			BatchSizeLimit:           1000,
			BatchByteSizeLimit:       10 * 1024 * 1024,
			BatchTickerDuration:      300 * time.Millisecond,
			ConcurrentRequest:        4,
			MaxInFlightRequests:      100,
			DisableInitialHostLookup: true,
		},
	}
}

// stallableTCPProxy forwards TCP traffic to upstream until stall() freezes all active and new connections.
type stallableTCPProxy struct {
	ln       net.Listener
	upstream string
	stalled  atomic.Bool
	unblock  chan struct{}
	closed   atomic.Bool
	mu       sync.Mutex
	conns    []net.Conn
}

func newStallableTCPProxy(t *testing.T, upstream string) *stallableTCPProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen proxy: %v", err)
	}
	p := &stallableTCPProxy{
		ln:       ln,
		upstream: upstream,
		unblock:  make(chan struct{}),
	}
	go p.serve()
	t.Cleanup(p.close)
	return p
}

func (p *stallableTCPProxy) addr() string { return p.ln.Addr().String() }
func (p *stallableTCPProxy) stall()       { p.stalled.Store(true) }

func (p *stallableTCPProxy) close() {
	if !p.closed.CompareAndSwap(false, true) {
		return
	}
	close(p.unblock)
	_ = p.ln.Close()
	p.mu.Lock()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
	p.mu.Unlock()
}

func (p *stallableTCPProxy) track(c net.Conn) {
	p.mu.Lock()
	p.conns = append(p.conns, c)
	p.mu.Unlock()
}

func (p *stallableTCPProxy) serve() {
	for {
		clientConn, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.track(clientConn)
		go p.handleConn(clientConn)
	}
}

func (p *stallableTCPProxy) handleConn(clientConn net.Conn) {
	defer clientConn.Close()
	upConn, err := net.DialTimeout("tcp", p.upstream, 5*time.Second)
	if err != nil {
		return
	}
	p.track(upConn)
	defer upConn.Close()

	var wg sync.WaitGroup
	wg.Add(2)
	pipe := func(dst, src net.Conn) {
		defer wg.Done()
		buf := make([]byte, 16*1024)
		for {
			n, rErr := src.Read(buf)
			if n > 0 {
				if p.stalled.Load() {
					<-p.unblock
					return
				}
				if _, wErr := dst.Write(buf[:n]); wErr != nil {
					return
				}
			}
			if rErr != nil {
				return
			}
		}
	}
	go pipe(upConn, clientConn)
	go pipe(clientConn, upConn)
	wg.Wait()
}
