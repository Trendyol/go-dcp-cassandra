package cassandra

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"math/big"
	"net"
	"strings"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
)

const (
	errClassTimeout     = "timeout"
	errClassUnavailable = "unavailable"
	errClassOverloaded  = "overloaded"
	errClassConnection  = "connection"
	errClassInvalid     = "invalid"
	errClassOther       = "other"

	cqlErrCodeUnavailable     = 0x1000
	cqlErrCodeOverloaded      = 0x1001
	cqlErrCodeIsBootstrapping = 0x1002
	cqlErrCodeWriteTimeout    = 0x1100
	cqlErrCodeReadTimeout     = 0x1200
	cqlErrCodeSyntax          = 0x2000
	cqlErrCodeUnauthorized    = 0x2100
	cqlErrCodeInvalid         = 0x2200
	cqlErrCodeConfig          = 0x2300
	cqlErrCodeAlreadyExists   = 0x2400
	cqlErrCodeUnprepared      = 0x2500
)

func isUnambiguousPreExecError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, gocql.ErrSessionClosed) {
		return false
	}
	if errors.Is(err, gocql.ErrNoConnections) {
		return true
	}
	var reqErr gocql.RequestError
	if errors.As(err, &reqErr) {
		switch reqErr.Code() {
		case cqlErrCodeUnavailable,
			cqlErrCodeOverloaded,
			cqlErrCodeIsBootstrapping,
			cqlErrCodeUnprepared:
			return true
		default:
			return false
		}
	}
	return false
}

func isRetryableForStatement(err error, idempotent bool) bool {
	if !idempotent {
		return isUnambiguousPreExecError(err)
	}
	return isRetryableCassandraError(err)
}

func isRetryableCassandraError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, gocql.ErrTimeoutNoResponse) ||
		errors.Is(err, gocql.ErrNoConnections) ||
		errors.Is(err, gocql.ErrConnectionClosed) ||
		errors.Is(err, gocql.ErrSessionClosed) {
		return !errors.Is(err, gocql.ErrSessionClosed)
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var reqErr gocql.RequestError
	if errors.As(err, &reqErr) {
		switch reqErr.Code() {
		case cqlErrCodeUnavailable,
			cqlErrCodeOverloaded,
			cqlErrCodeIsBootstrapping,
			cqlErrCodeWriteTimeout,
			cqlErrCodeReadTimeout,
			cqlErrCodeUnprepared:
			return true
		default:
			return false
		}
	}
	return false
}

func classifyCassandraError(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, gocql.ErrTimeoutNoResponse) {
		return errClassTimeout
	}
	var reqErr gocql.RequestError
	if errors.As(err, &reqErr) {
		switch reqErr.Code() {
		case cqlErrCodeWriteTimeout, cqlErrCodeReadTimeout:
			return errClassTimeout
		case cqlErrCodeUnavailable, cqlErrCodeIsBootstrapping:
			return errClassUnavailable
		case cqlErrCodeOverloaded:
			return errClassOverloaded
		case cqlErrCodeSyntax, cqlErrCodeUnauthorized, cqlErrCodeInvalid, cqlErrCodeConfig, cqlErrCodeAlreadyExists:
			return errClassInvalid
		}
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, gocql.ErrNoConnections) || errors.Is(err, gocql.ErrConnectionClosed) ||
		errors.Is(err, gocql.ErrSessionClosed) {
		return errClassConnection
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return errClassTimeout
		}
		return errClassConnection
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, errClassInvalid) || strings.Contains(msg, "syntax") || strings.Contains(msg, "unconfigured") {
		return errClassInvalid
	}
	return errClassOther
}

func jitteredBackoff(base time.Duration) time.Duration {
	if base <= time.Millisecond {
		return base
	}
	span := base / 5
	if span <= 0 {
		return base
	}
	n, err := rand.Int(rand.Reader, big.NewInt(int64(span*2)+1))
	if err != nil {
		return base
	}
	return (base - span) + time.Duration(n.Int64())
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
