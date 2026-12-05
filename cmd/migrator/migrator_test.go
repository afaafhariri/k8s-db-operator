package migrator

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/afaafhariri/k8s-db-operator/internal/sqllint"
)

type fakeTx struct {
	session    *fakeSession
	stmts      []string
	committed  bool
	rolledBack bool
	failOn     string
}

func (t *fakeTx) Exec(_ context.Context, sql string, args ...any) error {
	if t.failOn != "" && sql == t.failOn {
		return errors.New("simulated sql error")
	}
	t.stmts = append(t.stmts, sql)
	if sql == insertVersionSQL && len(args) == 2 {
		t.session.pendingVersion = args[0].(string)
		t.session.pendingChecksum = args[1].(string)
	}
	return nil
}

func (t *fakeTx) Commit(_ context.Context) error {
	t.committed = true
	if t.session.pendingVersion != "" {
		t.session.applied[t.session.pendingVersion] = t.session.pendingChecksum
	}
	return nil
}

func (t *fakeTx) Rollback(_ context.Context) error {
	t.rolledBack = true
	t.session.pendingVersion = ""
	t.session.pendingChecksum = ""
	return nil
}

type fakeSession struct {
	applied         map[string]string
	execLog         []string
	lastTx          *fakeTx
	failOnStmt      string
	pendingVersion  string
	pendingChecksum string
}

func newFakeSession() *fakeSession {
	return &fakeSession{applied: map[string]string{}}
}

func (s *fakeSession) Exec(_ context.Context, sql string, args ...any) error {
	s.execLog = append(s.execLog, sql)
	if s.failOnStmt != "" && sql == s.failOnStmt {
		return errors.New("simulated exec error")
	}
	if sql == insertVersionSQL && len(args) == 2 {
		s.applied[args[0].(string)] = args[1].(string)
	}
	return nil
}

func (s *fakeSession) QueryChecksum(_ context.Context, version string) (string, error) {
	if sum, ok := s.applied[version]; ok {
		return sum, nil
	}
	return "", ErrRowNotFound
}

func (s *fakeSession) Begin(_ context.Context) (Tx, error) {
	s.lastTx = &fakeTx{session: s, failOn: s.failOnStmt}
	return s.lastTx, nil
}

func (s *fakeSession) Close(_ context.Context) error {
	return nil
}

func TestApplyTransactionalAndIdempotency(t *testing.T) {
	ctx := context.Background()
	sess := newFakeSession()
	sql := "CREATE TABLE users (id BIGSERIAL PRIMARY KEY);"
	cfg := Config{
		Version:          "001_init_users",
		SQL:              sql,
		LockTimeout:      "5s",
		StatementTimeout: "30s",
	}

	require.NoError(t, Apply(ctx, sess, cfg))
	require.NotNil(t, sess.lastTx)
	require.True(t, sess.lastTx.committed)
	require.Equal(t, sqllint.Checksum(sql), sess.applied["001_init_users"])
	require.Contains(t, sess.execLog, advisoryLockSQL)
	require.Contains(t, sess.execLog, advisoryUnlockSQL)
	require.Contains(t, sess.execLog, "SET lock_timeout = '5s'")
	require.Contains(t, sess.execLog, "SET statement_timeout = '30s'")

	// Re-running same version + same checksum is an idempotent no-op.
	sess.lastTx = nil
	require.NoError(t, Apply(ctx, sess, cfg))
	require.Nil(t, sess.lastTx)

	// Re-running same version with modified SQL fails with checksum mismatch.
	tampered := cfg
	tampered.SQL = "CREATE TABLE users (id INT);"
	err := Apply(ctx, sess, tampered)
	require.ErrorIs(t, err, ErrChecksumMismatch)
}

func TestApplyNonTransactionalConcurrently(t *testing.T) {
	ctx := context.Background()
	sess := newFakeSession()
	sql := "CREATE INDEX CONCURRENTLY idx_users_email ON users (email);"
	cfg := Config{
		Version: "002_add_index",
		SQL:     sql,
	}

	require.NoError(t, Apply(ctx, sess, cfg))
	require.Nil(t, sess.lastTx)
	require.Contains(t, sess.execLog, "CREATE INDEX CONCURRENTLY idx_users_email ON users (email)")
	require.Equal(t, sqllint.Checksum(sql), sess.applied["002_add_index"])
}

func TestApplyRollbackOnFailure(t *testing.T) {
	ctx := context.Background()
	sess := newFakeSession()
	sess.failOnStmt = "CREATE TABLE broken (id INT)"
	cfg := Config{
		Version: "003_broken",
		SQL:     "CREATE TABLE broken (id INT);",
	}

	require.Error(t, Apply(ctx, sess, cfg))
	require.NotNil(t, sess.lastTx)
	require.True(t, sess.lastTx.rolledBack)
	require.False(t, sess.lastTx.committed)
	require.Empty(t, sess.applied)
}

func TestApplyRejectsInvalidTimeouts(t *testing.T) {
	ctx := context.Background()
	sess := newFakeSession()

	err := Apply(ctx, sess, Config{
		Version:     "001_init",
		SQL:         "SELECT 1;",
		LockTimeout: "5s; DROP TABLE users;--",
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid lock_timeout")
}
