package sqllint

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
)

type Violation struct {
	StatementIndex int
	Rule           string
	Message        string
}

func (v Violation) String() string {
	return fmt.Sprintf("statement %d [%s]: %s", v.StatementIndex, v.Rule, v.Message)
}

var (
	reCreateIndex          = regexp.MustCompile(`(?i)^\s*CREATE\s+(?:UNIQUE\s+)?INDEX\b`)
	reCreateIndexConcur    = regexp.MustCompile(`(?i)^\s*CREATE\s+(?:UNIQUE\s+)?INDEX\s+CONCURRENTLY\b`)
	reDropIndex            = regexp.MustCompile(`(?i)^\s*DROP\s+INDEX\b`)
	reDropIndexConcur      = regexp.MustCompile(`(?i)^\s*DROP\s+INDEX\s+CONCURRENTLY\b`)
	reDropTable            = regexp.MustCompile(`(?i)^\s*DROP\s+TABLE\b`)
	reTruncate             = regexp.MustCompile(`(?i)^\s*TRUNCATE\b`)
	reLockTable            = regexp.MustCompile(`(?i)^\s*LOCK\s+(?:TABLE\s+)?\S+`)
	reAlterTableAddCol     = regexp.MustCompile(`(?i)\bALTER\s+TABLE\b[\s\S]*\bADD\s+(?:COLUMN\s+)?`)
	reNotNull              = regexp.MustCompile(`(?i)\bNOT\s+NULL\b`)
	reDefault              = regexp.MustCompile(`(?i)\bDEFAULT\s+([^,;]+)`)
	reVolatileDefault      = regexp.MustCompile(`(?i)\b(NOW|CLOCK_TIMESTAMP|STATEMENT_TIMESTAMP|TIMEOFDAY|RANDOM|GEN_RANDOM_UUID|UUID_GENERATE_V[14])\s*\(`)
	reNonTransactionalStmt = regexp.MustCompile(`(?i)^\s*(?:CREATE\s+(?:UNIQUE\s+)?INDEX\s+CONCURRENTLY|DROP\s+INDEX\s+CONCURRENTLY|REINDEX\s+(?:INDEX|TABLE|SCHEMA|DATABASE|SYSTEM)\s+CONCURRENTLY|VACUUM)\b`)
)

func NormalizeSQL(sql string) string {
	s := strings.ReplaceAll(sql, "\r\n", "\n")
	return strings.TrimSpace(s)
}

func Checksum(sql string) string {
	sum := sha256.Sum256([]byte(NormalizeSQL(sql)))
	return hex.EncodeToString(sum[:])
}

func StripComments(sql string) string {
	var out strings.Builder
	out.Grow(len(sql))
	n := len(sql)
	i := 0
	for i < n {
		if sql[i] == '\'' {
			out.WriteByte(sql[i])
			i++
			for i < n {
				out.WriteByte(sql[i])
				if sql[i] == '\'' {
					i++
					if i < n && sql[i] == '\'' {
						out.WriteByte(sql[i])
						i++
						continue
					}
					break
				}
				i++
			}
			continue
		}
		if sql[i] == '$' {
			if tag, end, ok := matchDollarTag(sql, i); ok {
				out.WriteString(tag)
				i = end
				closeIdx := strings.Index(sql[i:], tag)
				if closeIdx == -1 {
					out.WriteString(sql[i:])
					return out.String()
				}
				out.WriteString(sql[i : i+closeIdx+len(tag)])
				i += closeIdx + len(tag)
				continue
			}
		}
		if i+1 < n && sql[i] == '-' && sql[i+1] == '-' {
			i += 2
			for i < n && sql[i] != '\n' {
				i++
			}
			if i < n {
				out.WriteByte('\n')
				i++
			}
			continue
		}
		if i+1 < n && sql[i] == '/' && sql[i+1] == '*' {
			i += 2
			depth := 1
			for i < n && depth > 0 {
				if i+1 < n && sql[i] == '/' && sql[i+1] == '*' {
					depth++
					i += 2
					continue
				}
				if i+1 < n && sql[i] == '*' && sql[i+1] == '/' {
					depth--
					i += 2
					continue
				}
				i++
			}
			out.WriteByte(' ')
			continue
		}
		out.WriteByte(sql[i])
		i++
	}
	return out.String()
}

func SplitStatements(sql string) []string {
	cleaned := StripComments(sql)
	var stmts []string
	var cur strings.Builder
	n := len(cleaned)
	i := 0
	for i < n {
		if cleaned[i] == '\'' {
			cur.WriteByte(cleaned[i])
			i++
			for i < n {
				cur.WriteByte(cleaned[i])
				if cleaned[i] == '\'' {
					i++
					if i < n && cleaned[i] == '\'' {
						cur.WriteByte(cleaned[i])
						i++
						continue
					}
					break
				}
				i++
			}
			continue
		}
		if cleaned[i] == '$' {
			if tag, end, ok := matchDollarTag(cleaned, i); ok {
				cur.WriteString(tag)
				i = end
				closeIdx := strings.Index(cleaned[i:], tag)
				if closeIdx == -1 {
					cur.WriteString(cleaned[i:])
					break
				}
				cur.WriteString(cleaned[i : i+closeIdx+len(tag)])
				i += closeIdx + len(tag)
				continue
			}
		}
		if cleaned[i] == ';' {
			if s := strings.TrimSpace(cur.String()); s != "" {
				stmts = append(stmts, s)
			}
			cur.Reset()
			i++
			continue
		}
		cur.WriteByte(cleaned[i])
		i++
	}
	if s := strings.TrimSpace(cur.String()); s != "" {
		stmts = append(stmts, s)
	}
	return stmts
}

func matchDollarTag(s string, start int) (string, int, bool) {
	if start >= len(s) || s[start] != '$' {
		return "", start, false
	}
	j := start + 1
	for j < len(s) && s[j] != '$' {
		if !isIdentChar(s[j]) {
			return "", start, false
		}
		j++
	}
	if j < len(s) && s[j] == '$' {
		return s[start : j+1], j + 1, true
	}
	return "", start, false
}

func isIdentChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'
}

func RequiresNonTransactional(stmt string) bool {
	return reNonTransactionalStmt.MatchString(stmt)
}

func HasNonTransactionalStatements(sql string) bool {
	for _, stmt := range SplitStatements(sql) {
		if RequiresNonTransactional(stmt) {
			return true
		}
	}
	return false
}

func LintStrict(sql string) []Violation {
	stmts := SplitStatements(sql)
	var violations []Violation

	for idx, stmt := range stmts {
		stmtNum := idx + 1

		if reCreateIndex.MatchString(stmt) && !reCreateIndexConcur.MatchString(stmt) {
			violations = append(violations, Violation{
				StatementIndex: stmtNum,
				Rule:           "create-index-concurrently",
				Message:        "CREATE INDEX blocks writes; use CREATE INDEX CONCURRENTLY",
			})
		}
		if reDropIndex.MatchString(stmt) && !reDropIndexConcur.MatchString(stmt) {
			violations = append(violations, Violation{
				StatementIndex: stmtNum,
				Rule:           "drop-index-concurrently",
				Message:        "DROP INDEX acquires ACCESS EXCLUSIVE lock; use DROP INDEX CONCURRENTLY",
			})
		}
		if reDropTable.MatchString(stmt) {
			violations = append(violations, Violation{
				StatementIndex: stmtNum,
				Rule:           "drop-table",
				Message:        "DROP TABLE is destructive and disallowed in Strict mode",
			})
		}
		if reTruncate.MatchString(stmt) {
			violations = append(violations, Violation{
				StatementIndex: stmtNum,
				Rule:           "truncate-table",
				Message:        "TRUNCATE acquires ACCESS EXCLUSIVE lock and destroys data; disallowed in Strict mode",
			})
		}
		if reLockTable.MatchString(stmt) {
			violations = append(violations, Violation{
				StatementIndex: stmtNum,
				Rule:           "lock-table",
				Message:        "explicit LOCK TABLE is disallowed in Strict mode",
			})
		}
		if reAlterTableAddCol.MatchString(stmt) && reNotNull.MatchString(stmt) {
			m := reDefault.FindStringSubmatch(stmt)
			if len(m) < 2 {
				violations = append(violations, Violation{
					StatementIndex: stmtNum,
					Rule:           "add-column-not-null",
					Message:        "ALTER TABLE ADD COLUMN NOT NULL without DEFAULT fails on non-empty tables or rewrites table",
				})
			} else if reVolatileDefault.MatchString(m[1]) {
				violations = append(violations, Violation{
					StatementIndex: stmtNum,
					Rule:           "add-column-volatile-default",
					Message:        "ALTER TABLE ADD COLUMN NOT NULL with volatile DEFAULT triggers full table rewrite",
				})
			}
		}
	}

	return violations
}

func FormatViolations(violations []Violation) string {
	parts := make([]string, len(violations))
	for i, v := range violations {
		parts[i] = v.String()
	}
	return strings.Join(parts, "; ")
}
