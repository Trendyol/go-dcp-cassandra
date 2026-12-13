package cassandra

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/Trendyol/go-dcp/logger"
	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/apache/cassandra-gocql-driver/v2/lz4"
	"github.com/apache/cassandra-gocql-driver/v2/snappy"

	"github.com/Trendyol/go-dcp-cassandra/config"
)

func parseConsistency(raw string) gocql.Consistency {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "ANY":
		return gocql.Any
	case "ONE":
		return gocql.One
	case "TWO":
		return gocql.Two
	case "THREE":
		return gocql.Three
	case "QUORUM":
		return gocql.Quorum
	case "ALL":
		return gocql.All
	case "LOCAL_QUORUM":
		return gocql.LocalQuorum
	case "EACH_QUORUM":
		return gocql.EachQuorum
	case "LOCAL_ONE":
		return gocql.LocalOne
	default:
		return gocql.Quorum
	}
}

func parseSerialConsistency(raw string) (gocql.SerialConsistency, bool) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "":
		return 0, false
	case "LOCAL_SERIAL":
		return gocql.LocalSerial, true
	case "SERIAL":
		return gocql.Serial, true
	default:
		return gocql.Serial, true
	}
}

func buildTLSConfig(ssl config.SSLConfig) (*tls.Config, error) {
	if !ssl.Enable && ssl.CaPath == "" && ssl.CertPath == "" && ssl.KeyPath == "" && !ssl.InsecureSkipVerify {
		return nil, nil
	}
	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: ssl.InsecureSkipVerify, //nolint:gosec // explicit opt-in for self-signed dev/test clusters
		ServerName:         ssl.ServerName,
	}
	if ssl.CaPath != "" {
		pemBytes, err := os.ReadFile(ssl.CaPath)
		if err != nil {
			return nil, fmt.Errorf("read Cassandra root CA %q: %w", ssl.CaPath, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("parse Cassandra root CA %q: no valid PEM certificates found", ssl.CaPath)
		}
		tlsCfg.RootCAs = pool
	}
	if ssl.CertPath != "" || ssl.KeyPath != "" {
		if ssl.CertPath == "" || ssl.KeyPath == "" {
			return nil, errors.New("both certPath and keyPath must be set for Cassandra mTLS")
		}
		cert, err := tls.LoadX509KeyPair(ssl.CertPath, ssl.KeyPath)
		if err != nil {
			return nil, fmt.Errorf("load Cassandra client keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return tlsCfg, nil
}

func buildClusterConfig(cfg config.Cassandra) (*gocql.ClusterConfig, error) {
	cluster := gocql.NewCluster(cfg.Hosts...)
	cluster.Keyspace = cfg.Keyspace
	cluster.Consistency = parseConsistency(cfg.Consistency)

	if sc, ok := parseSerialConsistency(cfg.SerialConsistency); ok {
		cluster.SerialConsistency = sc
	}
	if cfg.Port > 0 {
		cluster.Port = cfg.Port
	}
	if cfg.ProtoVersion > 0 {
		cluster.ProtoVersion = cfg.ProtoVersion
	}
	cluster.DisableInitialHostLookup = cfg.DisableInitialHostLookup

	if cfg.Username != "" || cfg.Password != "" {
		cluster.Authenticator = gocql.PasswordAuthenticator{
			Username: cfg.Username,
			Password: cfg.Password,
		}
	}

	if cfg.Timeout > 0 {
		cluster.Timeout = cfg.Timeout
	}
	if cfg.ConnectTimeout > 0 {
		cluster.ConnectTimeout = cfg.ConnectTimeout
	}
	if cfg.KeepAlive > 0 {
		cluster.SocketKeepalive = cfg.KeepAlive
	}
	if cfg.NumConns > 0 {
		cluster.NumConns = cfg.NumConns
	}
	if cfg.MaxPreparedStmts > 0 {
		cluster.MaxPreparedStmts = cfg.MaxPreparedStmts
	}
	if cfg.MaxRoutingKeyInfo > 0 {
		cluster.MaxRoutingKeyInfo = cfg.MaxRoutingKeyInfo
	}
	if cfg.PageSize > 0 {
		cluster.PageSize = cfg.PageSize
	}

	if cfg.RetryPolicy.NumRetries > 0 {
		cluster.RetryPolicy = &gocql.ExponentialBackoffRetryPolicy{
			NumRetries: cfg.RetryPolicy.NumRetries,
			Min:        cfg.RetryPolicy.MinRetryDelay,
			Max:        cfg.RetryPolicy.MaxRetryDelay,
		}
	}

	switch strings.ToLower(strings.TrimSpace(cfg.Compressor)) {
	case "snappy":
		cluster.Compressor = &snappy.SnappyCompressor{}
	case "lz4":
		cluster.Compressor = &lz4.LZ4Compressor{}
	}

	tlsCfg, err := buildTLSConfig(cfg.SSL)
	if err != nil {
		return nil, err
	}
	if tlsCfg != nil {
		cluster.SslOpts = &gocql.SslOptions{
			Config:                 tlsCfg,
			EnableHostVerification: !cfg.SSL.InsecureSkipVerify,
		}
	}

	var fallback gocql.HostSelectionPolicy
	if cfg.LocalDC != "" {
		fallback = gocql.DCAwareRoundRobinPolicy(cfg.LocalDC)
	} else {
		fallback = gocql.RoundRobinHostPolicy()
	}
	switch strings.ToLower(strings.TrimSpace(cfg.HostSelectionPolicy)) {
	case "round_robin":
		cluster.PoolConfig.HostSelectionPolicy = fallback
	default:
		cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(fallback, gocql.ShuffleReplicas())
	}

	return cluster, nil
}

// NewCassandraSession creates and verifies a gocql Session using the given Cassandra configuration.
func NewCassandraSession(cfg config.Cassandra) (Session, error) {
	cluster, err := buildClusterConfig(cfg)
	if err != nil {
		return nil, err
	}
	session, err := cluster.CreateSession()
	if err != nil {
		sanitized := config.SanitizeCredentialsInText(err.Error())
		logger.Log.Error("failed to create Cassandra session", "error", sanitized)
		return nil, fmt.Errorf("failed to create Cassandra session: %s", sanitized)
	}
	return NewGocqlSessionAdapter(session), nil
}
