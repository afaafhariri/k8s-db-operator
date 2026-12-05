package sqllint

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLintStrict(t *testing.T) {
	tests := []struct {
		name      string
		sql       string
		wantRules []string
	}{
		{
			name: "safe create table",
			sql:  `CREATE TABLE IF NOT EXISTS users (id BIGSERIAL PRIMARY KEY, email TEXT NOT NULL);`,
		},
		{
			name: "safe create index concurrently",
			sql:  `CREATE INDEX CONCURRENTLY idx_users_email ON users (email);`,
		},
		{
			name: "safe create unique index concurrently",
			sql:  `CREATE UNIQUE INDEX CONCURRENTLY idx_users_email ON users (email);`,
		},
		{
			name: "safe drop index concurrently",
			sql:  `DROP INDEX CONCURRENTLY IF EXISTS idx_users_email;`,
		},
		{
			name: "safe add column not null with constant default",
			sql:  `ALTER TABLE users ADD COLUMN status TEXT NOT NULL DEFAULT 'active';`,
		},
		{
			name: "safe add nullable column",
			sql:  `ALTER TABLE users ADD COLUMN bio TEXT;`,
		},
		{
			name:      "unsafe create index without concurrently",
			sql:       `CREATE INDEX idx_users_email ON users (email);`,
			wantRules: []string{"create-index-concurrently"},
		},
		{
			name:      "unsafe create unique index without concurrently",
			sql:       `CREATE UNIQUE INDEX idx_users_email ON users (email);`,
			wantRules: []string{"create-index-concurrently"},
		},
		{
			name:      "unsafe drop index without concurrently",
			sql:       `DROP INDEX idx_users_email;`,
			wantRules: []string{"drop-index-concurrently"},
		},
		{
			name:      "unsafe alter table add column not null without default",
			sql:       `ALTER TABLE users ADD COLUMN phone TEXT NOT NULL;`,
			wantRules: []string{"add-column-not-null"},
		},
		{
			name:      "unsafe alter table add column not null with volatile default",
			sql:       `ALTER TABLE users ADD COLUMN token UUID NOT NULL DEFAULT gen_random_uuid();`,
			wantRules: []string{"add-column-volatile-default"},
		},
		{
			name:      "unsafe drop table",
			sql:       `DROP TABLE users;`,
			wantRules: []string{"drop-table"},
		},
		{
			name:      "unsafe truncate",
			sql:       `TRUNCATE TABLE users;`,
			wantRules: []string{"truncate-table"},
		},
		{
			name:      "unsafe lock table",
			sql:       `LOCK TABLE users IN ACCESS EXCLUSIVE MODE;`,
			wantRules: []string{"lock-table"},
		},
		{
			name: "comments ignored",
			sql: `
-- DROP TABLE users;
/* CREATE INDEX idx_bad ON users(email); */
CREATE INDEX CONCURRENTLY idx_users_email ON users (email);
`,
		},
		{
			name: "keywords inside string literals ignored",
			sql:  `INSERT INTO audit_log (note) VALUES ('DROP TABLE users; CREATE INDEX bad ON t(a)');`,
		},
		{
			name: "multi-statement reports all violations",
			sql: `
CREATE TABLE orders (id BIGSERIAL PRIMARY KEY);
CREATE INDEX idx_orders_id ON orders (id);
DROP TABLE legacy_orders;
`,
			wantRules: []string{"create-index-concurrently", "drop-table"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := LintStrict(tc.sql)
			var rules []string
			for _, v := range got {
				rules = append(rules, v.Rule)
			}
			require.Equal(t, tc.wantRules, rules)
		})
	}
}

func TestSplitStatementsAndNonTransactional(t *testing.T) {
	sql := `
-- first statement
CREATE TABLE items (id INT);
INSERT INTO items VALUES (1); /* inline comment with ; semicolon */
CREATE INDEX CONCURRENTLY idx_items_id ON items (id);
`
	stmts := SplitStatements(sql)
	require.Len(t, stmts, 3)
	require.False(t, RequiresNonTransactional(stmts[0]))
	require.False(t, RequiresNonTransactional(stmts[1]))
	require.True(t, RequiresNonTransactional(stmts[2]))
	require.True(t, HasNonTransactionalStatements(sql))
	require.False(t, HasNonTransactionalStatements("CREATE TABLE a (id INT);"))
}

func TestChecksumNormalization(t *testing.T) {
	a := Checksum("CREATE TABLE t (id INT);\r\n")
	b := Checksum("  CREATE TABLE t (id INT);\n")
	require.Equal(t, a, b)
	require.Len(t, a, 64)
}
