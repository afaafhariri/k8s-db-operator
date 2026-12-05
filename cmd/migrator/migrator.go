package migrator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/afaafhariri/k8s-db-operator/internal/sqllint"
)

const (
	advisoryLockSQL   = `SELECT pg_advisory_lock(hashtext('db_operator_migrations'))`
	advisoryUnlockSQL = `SELECT pg_advisory_unlock(hashtext('db_operator_migrations'))`
	createTableSQL    = `CREATE TABLE IF NOT EXISTS operator_schema_migrations (
		version TEXT PRIMARY KEY,
		checksum TEXT NOT NULL,
		applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`
	selectChecksumSQL = `SELECT checksum FROM operator_schema_migrations WHERE version = $1`
	insertVersionSQL  = `INSERT INTO operator_schema_migrations (version, checksum, applied_at) VALUES ($1, $2, NOW())`
)

var (
	rePGDuration        = regexp.MustCompile(`^[0-9]+(ms|s|min|h|d)?$`)
	ErrChecksumMismatch = errors.New("migration checksum mismatch")
	ErrRowNotFound      = errors.New("row not found")
)

type Config struct {
	DSN                string
	Version            string
	SQL                string
	SQLFile            string
	Checksum           string
	LockTimeout        string
	StatementTimeout   string
	TerminationLogPath string
}

type Tx interface {
	Exec(ctx context.Context, sql string, args ...any) error
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

type Session interface {
	Exec(ctx context.Context, sql string, args ...any) error
	QueryChecksum(ctx context.Context, version string) (string, error)
	Begin(ctx context.Context) (Tx, error)
	Close(ctx context.Context) error
}

type pgxTx struct {
	tx pgx.Tx
}

func (t *pgxTx) Exec(ctx context.Context, sql string, args ...any) error {
	_, err := t.tx.Exec(ctx, sql, args...)
	return err
}

func (t *pgxTx) Commit(ctx context.Context) error {
	return t.tx.Commit(ctx)
}

func (t *pgxTx) Rollback(ctx context.Context) error {
	return t.tx.Rollback(ctx)
}

type pgxSession struct {
	conn *pgx.Conn
}

func (s *pgxSession) Exec(ctx context.Context, sql string, args ...any) error {
	_, err := s.conn.Exec(ctx, sql, args...)
	return err
}

func (s *pgxSession) QueryChecksum(ctx context.Context, version string) (string, error) {
	var existing string
	err := s.conn.QueryRow(ctx, selectChecksumSQL, version).Scan(&existing)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrRowNotFound
	}
	return existing, err
}

func (s *pgxSession) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.conn.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &pgxTx{tx: tx}, nil
}

func (s *pgxSession) Close(ctx context.Context) error {
	return s.conn.Close(ctx)
}

func Run(ctx context.Context, cfg Config) error {
	if cfg.SQL == "" && cfg.SQLFile != "" {
		raw, err := os.ReadFile(cfg.SQLFile)
		if err != nil {
			err = fmt.Errorf("read sql file: %w", err)
			writeTerminationLog(cfg.TerminationLogPath, err)
			return err
		}
		cfg.SQL = string(raw)
	}
	if cfg.DSN == "" {
		err := errors.New("migration DSN is required")
		writeTerminationLog(cfg.TerminationLogPath, err)
		return err
	}

	conn, err := pgx.Connect(ctx, cfg.DSN)
	if err != nil {
		err = fmt.Errorf("connect postgres: %w", err)
		writeTerminationLog(cfg.TerminationLogPath, err)
		return err
	}
	session := &pgxSession{conn: conn}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = session.Close(closeCtx)
	}()

	if err := Apply(ctx, session, cfg); err != nil {
		writeTerminationLog(cfg.TerminationLogPath, err)
		return err
	}
	return nil
}

func Apply(ctx context.Context, session Session, cfg Config) error {
	if cfg.Version == "" {
		return errors.New("migration version is required")
	}
	if cfg.LockTimeout == "" {
		cfg.LockTimeout = "5s"
	}
	if cfg.StatementTimeout == "" {
		cfg.StatementTimeout = "60s"
	}
	if !rePGDuration.MatchString(cfg.LockTimeout) {
		return fmt.Errorf("invalid lock_timeout %q", cfg.LockTimeout)
	}
	if !rePGDuration.MatchString(cfg.StatementTimeout) {
		return fmt.Errorf("invalid statement_timeout %q", cfg.StatementTimeout)
	}

	checksum := cfg.Checksum
	if checksum == "" {
		checksum = sqllint.Checksum(cfg.SQL)
	}
	stmts := sqllint.SplitStatements(cfg.SQL)
	if len(stmts) == 0 {
		return errors.New("migration SQL contains no executable statements")
	}

	if err := session.Exec(ctx, advisoryLockSQL); err != nil {
		return fmt.Errorf("acquire advisory lock: %w", err)
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = session.Exec(unlockCtx, advisoryUnlockSQL)
	}()

	if err := session.Exec(ctx, createTableSQL); err != nil {
		return fmt.Errorf("ensure tracking table: %w", err)
	}

	existingChecksum, err := session.QueryChecksum(ctx, cfg.Version)
	if err == nil {
		if existingChecksum == checksum {
			return nil
		}
		return fmt.Errorf("%w for version %q: recorded=%s actual=%s",
			ErrChecksumMismatch, cfg.Version, existingChecksum, checksum)
	}
	if !errors.Is(err, ErrRowNotFound) {
		return fmt.Errorf("check existing migration %q: %w", cfg.Version, err)
	}

	if err := session.Exec(ctx, fmt.Sprintf("SET lock_timeout = '%s'", cfg.LockTimeout)); err != nil {
		return fmt.Errorf("set lock_timeout: %w", err)
	}
	if err := session.Exec(ctx, fmt.Sprintf("SET statement_timeout = '%s'", cfg.StatementTimeout)); err != nil {
		return fmt.Errorf("set statement_timeout: %w", err)
	}

	if sqllint.HasNonTransactionalStatements(cfg.SQL) {
		for i, stmt := range stmts {
			if err := session.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("execute statement %d: %w", i+1, err)
			}
		}
		if err := session.Exec(ctx, insertVersionSQL, cfg.Version, checksum); err != nil {
			return fmt.Errorf("record migration version %q: %w", cfg.Version, err)
		}
		return nil
	}

	tx, err := session.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	for i, stmt := range stmts {
		if err := tx.Exec(ctx, stmt); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("execute statement %d: %w", i+1, err)
		}
	}
	if err := tx.Exec(ctx, insertVersionSQL, cfg.Version, checksum); err != nil {
		_ = tx.Rollback(ctx)
		return fmt.Errorf("record migration version %q: %w", cfg.Version, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit migration transaction: %w", err)
	}
	return nil
}

func writeTerminationLog(path string, err error) {
	if path == "" || err == nil {
		return
	}
	msg := err.Error()
	if len(msg) > 2048 {
		msg = msg[:2048]
	}
	_ = os.WriteFile(path, []byte(msg), 0o600)
}
