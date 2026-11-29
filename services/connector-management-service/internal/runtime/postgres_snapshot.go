package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/domain/http_runtime"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/models"
)

// PostgresEndpoint accepts a single operator-owned TCP destination. Client credentials,
// pgx options, alternate hosts and local sockets cannot be supplied through this URL.
func PostgresEndpoint(raw string, allowed []string, private bool) (*url.URL, error) {
	return databaseEndpoint(raw, "postgresql", allowed, private)
}

func MySQLEndpoint(raw string, allowed []string, private bool) (*url.URL, error) {
	return databaseEndpoint(raw, "mysql", allowed, private)
}

func databaseEndpoint(raw, scheme string, allowed []string, private bool) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, errors.New("invalid database endpoint")
	}
	database := strings.TrimPrefix(u.Path, "/")
	if u.Scheme != scheme || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.ContainsAny(u.Host, ",%/\\") || database == "" || strings.ContainsAny(database, "/\x00") || strings.HasSuffix(u.Host, ":") {
		return nil, fmt.Errorf("expected %s://host[:port]/database", scheme)
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return nil, errors.New("invalid database port")
		}
	}
	policy := http_runtime.EgressPolicy{AllowedHosts: allowed, AllowPrivateNetworks: private}
	if err := http_runtime.ValidateURL(u, &policy); err != nil {
		return nil, err
	}
	return u, nil
}

type TableSnapshotOptions struct {
	Endpoint             *url.URL
	Table                models.SnapshotTable
	User, Password       string
	AllowPrivateNetworks bool
	BeforeRead           func(context.Context) error
}

// pgx resolves a host into individual numeric addresses before calling DialFunc.
func databaseDialAddressAllowed(network, address string, allowPrivate bool) bool {
	if network != "tcp" {
		return false
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	ip = ip.Unmap()
	if ip.IsMulticast() || ip.IsUnspecified() {
		return false
	}
	return allowPrivate || (ip.IsGlobalUnicast() && !ip.IsPrivate() && !ip.IsLoopback() && !ip.IsLinkLocalUnicast())
}

const primaryKeyQuery = `
SELECT c.relkind::text, array_agg(a.attname::text ORDER BY k.ord)
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
JOIN pg_catalog.pg_index i ON i.indrelid=c.oid AND i.indisprimary AND i.indisvalid
CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid AND a.attnum=k.attnum
WHERE n.nspname=$1 AND c.relname=$2 AND c.relkind IN ('r','p') AND k.ord<=i.indnkeyatts
GROUP BY c.relkind, i.indexrelid`

// postgresClientConfig is the one way the service reaches a PostgreSQL source,
// for the full snapshot and the bounded registration query alike.
func postgresClientConfig(u *url.URL, user, password string, allowPrivate bool) (*pgx.ConnConfig, error) {
	// Start from pgx's required parser, then set the connection identity and TLS
	// explicitly. Credentials must never fall back to a service account or .pgpass.
	cfg, err := pgx.ParseConfig("host=localhost port=5432 dbname=postgres user=unused password=unused sslmode=disable")
	if err != nil {
		return nil, errors.New("could not initialize PostgreSQL client")
	}
	cfg.Host = u.Hostname()
	if port := u.Port(); port != "" {
		p, err := strconv.ParseUint(port, 10, 16)
		if err != nil {
			return nil, errors.New("invalid database port")
		}
		cfg.Port = uint16(p)
	}
	cfg.Database = strings.TrimPrefix(u.Path, "/")
	cfg.User, cfg.Password = user, password
	cfg.TLSConfig = &tls.Config{ServerName: cfg.Host, MinVersion: tls.VersionTLS12}
	cfg.Fallbacks = nil
	dial := cfg.DialFunc
	cfg.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		if !databaseDialAddressAllowed(network, address, allowPrivate) {
			return nil, errors.New("PostgreSQL address blocked by egress policy")
		}
		return dial(ctx, network, address)
	}
	cfg.RuntimeParams = map[string]string{"client_encoding": "UTF8", "search_path": "pg_catalog", "timezone": "UTC", "DateStyle": "ISO, YMD"}
	return cfg, nil
}

// errPostgresNoPrimaryKey reports a relation without a usable primary key, so
// there is no stable order to read it in. Each reader words it for its surface.
var errPostgresNoPrimaryKey = errors.New("PostgreSQL table has no primary key")

// postgresRead is a read-only repeatable-read transaction on one locked
// relation with its primary-key order resolved: what the full snapshot and the
// bounded registration query share before either reads a row.
type postgresRead struct {
	conn   *pgx.Conn
	tx     pgx.Tx
	ctx    context.Context
	cancel context.CancelFunc
	// from is the relation as a FROM target. A traditional inheritance child
	// is a separate source whose keys need not be unique in the parent.
	// Declarative partitions belong to the logical table.
	from string
	// order lists the quoted primary-key columns of alias src.
	order []string
}

// beginPostgresRead contacts the source only after BeforeRead accepted, and
// resolves credentials from nothing but opts.
func beginPostgresRead(ctx context.Context, opts TableSnapshotOptions) (*postgresRead, error) {
	if opts.Endpoint == nil || opts.User == "" || opts.Password == "" {
		return nil, errors.New("missing PostgreSQL endpoint or source credential")
	}
	cfg, err := postgresClientConfig(opts.Endpoint, opts.User, opts.Password, opts.AllowPrivateNetworks)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	if opts.BeforeRead != nil {
		if err := opts.BeforeRead(ctx); err != nil {
			cancel()
			return nil, err
		}
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		cancel()
		return nil, errors.New("PostgreSQL source connection failed")
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		_ = conn.Close(ctx)
		cancel()
		return nil, errors.New("could not start read-only PostgreSQL snapshot")
	}
	read := &postgresRead{conn: conn, tx: tx, ctx: ctx, cancel: cancel}
	table := pgx.Identifier{opts.Table.Schema, opts.Table.Name}.Sanitize()
	// Hold the relation identity across primary-key discovery and the ordered read.
	if _, err := tx.Exec(ctx, "LOCK TABLE ONLY "+table+" IN ACCESS SHARE MODE"); err != nil {
		read.close()
		return nil, errors.New("PostgreSQL source table is unavailable or unreadable")
	}
	var kind string
	var keys []string
	if err := tx.QueryRow(ctx, primaryKeyQuery, opts.Table.Schema, opts.Table.Name).Scan(&kind, &keys); err != nil || len(keys) == 0 {
		read.close()
		return nil, errPostgresNoPrimaryKey
	}
	read.order = make([]string, len(keys))
	for i, key := range keys {
		read.order[i] = pgx.Identifier{"src", key}.Sanitize()
	}
	read.from = table
	if kind == "r" {
		read.from = "ONLY " + table
	}
	return read, nil
}

// close rolls back what was not committed, then releases the connection. It
// is also safe to call after a committed read.
func (r *postgresRead) close() {
	_ = r.tx.Rollback(r.ctx)
	_ = r.conn.Close(r.ctx)
	r.cancel()
}

// postgresRowsQuery is the row read both surfaces share: each row as the JSON
// text PostgreSQL renders it, or NULL once it reaches maxRowBytes. The byte
// bound and the row limit are bind parameters; only the locked, sanitized
// relation and its quoted key columns are SQL text.
func postgresRowsQuery(from string, order []string) string {
	return fmt.Sprintf("SELECT CASE WHEN octet_length(row_to_json(src.*)::text) < $1 THEN row_to_json(src.*)::text END FROM %s AS src ORDER BY %s LIMIT $2", from, strings.Join(order, ", "))
}

func FetchPostgresSnapshot(ctx context.Context, opts TableSnapshotOptions) (*SnapshotResult, error) {
	read, err := beginPostgresRead(ctx, opts)
	if err != nil {
		if errors.Is(err, errPostgresNoPrimaryKey) {
			return nil, errors.New("PostgreSQL snapshot requires a table with a primary key")
		}
		return nil, err
	}
	defer read.close()
	// Bound both single-row transfer and total output. Read one extra row to
	// distinguish oversized tables from a complete snapshot at the limit.
	const maxRows = 10000
	const maxBytes = 8 << 20
	ctx = read.ctx
	tx := read.tx
	rows, err := tx.Query(ctx, postgresRowsQuery(read.from, read.order), maxBytes, maxRows+1)
	if err != nil {
		return nil, errors.New("PostgreSQL snapshot query failed")
	}
	defer rows.Close()
	var buf bytes.Buffer
	var count int64
	for rows.Next() {
		var row *string
		if err := rows.Scan(&row); err != nil {
			return nil, errors.New("could not read PostgreSQL snapshot row")
		}
		count++
		if count > maxRows || row == nil {
			return nil, errors.New("PostgreSQL snapshot exceeds row or byte limit")
		}
		if !utf8.ValidString(*row) {
			return nil, errors.New("invalid UTF-8 in PostgreSQL snapshot row")
		}
		if err := json.Compact(&buf, []byte(*row)); err != nil {
			return nil, errors.New("invalid PostgreSQL JSON row")
		}
		buf.WriteByte('\n')
		if buf.Len() > maxBytes {
			return nil, errors.New("PostgreSQL snapshot exceeds byte limit")
		}
	}
	if err := rows.Err(); err != nil {
		return nil, errors.New("PostgreSQL snapshot query failed")
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, errors.New("could not complete PostgreSQL snapshot")
	}
	return &SnapshotResult{NDJSON: buf.Bytes(), Rows: count, Bytes: int64(buf.Len()), Pages: 1, ContentHash: fmt.Sprintf("%x", sha256.Sum256(buf.Bytes()))}, nil
}

// TableQueryOptions bounds one registration query of a single table. Every
// source-side option is the full snapshot's; only the row limit differs.
type TableQueryOptions struct {
	TableSnapshotOptions
	Limit int
}

// QueryPostgresTable reads at most opts.Limit rows of one table in
// primary-key order and returns each one as the JSON PostgreSQL rendered for
// it, kept verbatim so that numeric and monetary precision survive.
func QueryPostgresTable(ctx context.Context, opts TableQueryOptions) ([]json.RawMessage, error) {
	if opts.Limit < 1 {
		return nil, errors.New("PostgreSQL query requires a row limit of at least 1")
	}
	read, err := beginPostgresRead(ctx, opts.TableSnapshotOptions)
	if err != nil {
		if errors.Is(err, errPostgresNoPrimaryKey) {
			return nil, errors.New("PostgreSQL query requires a table with a primary key")
		}
		return nil, err
	}
	defer read.close()
	// The snapshot's single-row bound and total output bound.
	const maxBytes = 8 << 20
	rows, err := read.tx.Query(read.ctx, postgresRowsQuery(read.from, read.order), maxBytes, opts.Limit)
	if err != nil {
		return nil, errors.New("PostgreSQL query failed")
	}
	defer rows.Close()
	out := []json.RawMessage{}
	total := 0
	for rows.Next() {
		var row *string
		if err := rows.Scan(&row); err != nil {
			return nil, errors.New("could not read PostgreSQL query row")
		}
		if row == nil {
			return nil, errors.New("PostgreSQL query exceeds byte limit")
		}
		if !utf8.ValidString(*row) {
			return nil, errors.New("invalid UTF-8 in PostgreSQL query row")
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, []byte(*row)); err != nil {
			return nil, errors.New("invalid PostgreSQL JSON row")
		}
		total += compact.Len()
		if total > maxBytes {
			return nil, errors.New("PostgreSQL query exceeds byte limit")
		}
		out = append(out, json.RawMessage(compact.Bytes()))
	}
	if err := rows.Err(); err != nil {
		return nil, errors.New("PostgreSQL query failed")
	}
	if err := read.tx.Commit(read.ctx); err != nil {
		return nil, errors.New("could not complete PostgreSQL query")
	}
	return out, nil
}
