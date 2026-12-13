package cassandra

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Trendyol/go-dcp-cassandra/config"
)

func generateTestCertFiles(t *testing.T) (caPath, certPath, keyPath string) {
	t.Helper()
	dir := t.TempDir()

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "cassandra-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	require.NoError(t, err)

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(priv)
	require.NoError(t, err)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	caPath = filepath.Join(dir, "ca.pem")
	certPath = filepath.Join(dir, "client.crt")
	keyPath = filepath.Join(dir, "client.key")
	require.NoError(t, os.WriteFile(caPath, certPEM, 0o600))
	require.NoError(t, os.WriteFile(certPath, certPEM, 0o600))
	require.NoError(t, os.WriteFile(keyPath, keyPEM, 0o600))
	return caPath, certPath, keyPath
}

func TestBuildClusterConfig_ConsistencyLevels(t *testing.T) {
	tests := []struct {
		consistency   string
		expectedLevel gocql.Consistency
	}{
		{"ANY", gocql.Any},
		{"ONE", gocql.One},
		{"TWO", gocql.Two},
		{"THREE", gocql.Three},
		{"QUORUM", gocql.Quorum},
		{"ALL", gocql.All},
		{"LOCAL_QUORUM", gocql.LocalQuorum},
		{"EACH_QUORUM", gocql.EachQuorum},
		{"LOCAL_ONE", gocql.LocalOne},
		{"", gocql.Quorum},
		{"INVALID", gocql.Quorum},
	}

	for _, tt := range tests {
		t.Run(tt.consistency, func(t *testing.T) {
			cluster, err := buildClusterConfig(config.Cassandra{
				Hosts:       []string{"127.0.0.1:9042"},
				Keyspace:    "test_ks",
				Consistency: tt.consistency,
			})
			require.NoError(t, err)
			assert.Equal(t, tt.expectedLevel, cluster.Consistency)
			assert.Nil(t, cluster.Authenticator)
		})
	}
}

func TestBuildClusterConfig_AllOptionsAndTLS(t *testing.T) {
	caPath, certPath, keyPath := generateTestCertFiles(t)

	cfg := config.Cassandra{
		Hosts:                    []string{"127.0.0.1:9042"},
		Keyspace:                 "prod_ks",
		Username:                 "cass_user",
		Password:                 "cass_secret",
		Consistency:              "LOCAL_QUORUM",
		SerialConsistency:        "LOCAL_SERIAL",
		Compressor:               "lz4",
		LocalDC:                  "dc1",
		HostSelectionPolicy:      "token_aware",
		Port:                     9142,
		ProtoVersion:             4,
		DisableInitialHostLookup: true,
		Timeout:                  12 * time.Second,
		ConnectTimeout:           6 * time.Second,
		KeepAlive:                45 * time.Second,
		NumConns:                 4,
		MaxPreparedStmts:         2000,
		MaxRoutingKeyInfo:        500,
		PageSize:                 2500,
		RetryPolicy: config.RetryPolicy{
			NumRetries:    5,
			MinRetryDelay: 50 * time.Millisecond,
			MaxRetryDelay: 2 * time.Second,
		},
		SSL: config.SSLConfig{
			Enable:             true,
			CaPath:             caPath,
			CertPath:           certPath,
			KeyPath:            keyPath,
			ServerName:         "cass.internal",
			InsecureSkipVerify: false,
		},
	}

	cluster, err := buildClusterConfig(cfg)
	require.NoError(t, err)
	assert.Equal(t, "prod_ks", cluster.Keyspace)
	assert.Equal(t, gocql.LocalQuorum, cluster.Consistency)
	assert.Equal(t, gocql.LocalSerial, cluster.SerialConsistency)
	assert.Equal(t, 9142, cluster.Port)
	assert.Equal(t, 4, cluster.ProtoVersion)
	assert.True(t, cluster.DisableInitialHostLookup)
	assert.NotNil(t, cluster.Authenticator)
	assert.NotNil(t, cluster.Compressor)
	assert.NotNil(t, cluster.RetryPolicy)
	require.NotNil(t, cluster.SslOpts)
	require.NotNil(t, cluster.SslOpts.Config)
	assert.Equal(t, uint16(tls.VersionTLS12), cluster.SslOpts.MinVersion)
	assert.Equal(t, "cass.internal", cluster.SslOpts.ServerName)
	assert.NotNil(t, cluster.SslOpts.RootCAs)
	assert.Len(t, cluster.SslOpts.Certificates, 1)
	assert.True(t, cluster.SslOpts.EnableHostVerification)

	// Snappy + round_robin + SERIAL variant.
	cfg.Compressor = "snappy"
	cfg.HostSelectionPolicy = "round_robin"
	cfg.SerialConsistency = "SERIAL"
	cfg.SSL = config.SSLConfig{}
	cluster2, err := buildClusterConfig(cfg)
	require.NoError(t, err)
	assert.Equal(t, gocql.Serial, cluster2.SerialConsistency)
	assert.NotNil(t, cluster2.Compressor)
	assert.Nil(t, cluster2.SslOpts)
}

func TestBuildTLSConfig_Errors(t *testing.T) {
	_, err := buildTLSConfig(config.SSLConfig{Enable: true, CaPath: "/nonexistent/ca.pem"})
	require.Error(t, err)

	badCA := filepath.Join(t.TempDir(), "bad.pem")
	require.NoError(t, os.WriteFile(badCA, []byte("not-pem"), 0o600))
	_, err = buildTLSConfig(config.SSLConfig{Enable: true, CaPath: badCA})
	require.Error(t, err)

	_, err = buildTLSConfig(config.SSLConfig{Enable: true, CertPath: badCA})
	require.Error(t, err)

	_, err = buildTLSConfig(config.SSLConfig{Enable: true, CertPath: badCA, KeyPath: badCA})
	require.Error(t, err)
}

func TestNewCassandraSession_SanitizedError(t *testing.T) {
	_, err := NewCassandraSession(config.Cassandra{
		Hosts:          []string{"127.0.0.1:1"},
		Keyspace:       "ks",
		ConnectTimeout: 50 * time.Millisecond,
		Timeout:        50 * time.Millisecond,
	})
	require.Error(t, err)
}
