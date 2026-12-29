package postgres

import (
	"context"
	"database/sql/driver"
	"fmt"
	"strings"

	"github.com/mbu-id/engine/common"
)

// Settings that Wrap installs on the connection for audit triggers to read, for
// example with current_setting('activity.actor_id', true). A value that is not
// known is an empty string. When no actor is known, all of them are empty except
// possibly SettingRequestID.
const (
	SettingActorType  = "activity.actor_type"
	SettingActorID    = "activity.actor_id"
	SettingActorName  = "activity.actor_name"
	SettingActorRole  = "activity.actor_role"
	SettingSource     = "activity.source"
	SettingRequestID  = "activity.request_id"
	SettingOriginID   = "activity.origin_id"
	SettingOriginName = "activity.origin_name"
)

const setActorQuery = "SELECT set_config('" + SettingActorType + "', $1, false)" +
	", set_config('" + SettingActorID + "', $2, false)" +
	", set_config('" + SettingActorName + "', $3, false)" +
	", set_config('" + SettingActorRole + "', $4, false)" +
	", set_config('" + SettingSource + "', $5, false)" +
	", set_config('" + SettingRequestID + "', $6, false)" +
	", set_config('" + SettingOriginID + "', $7, false)" +
	", set_config('" + SettingOriginName + "', $8, false)"

// Wrap makes every connection carry the actor of the statement it runs.
//
// Pooled connections move between users, so before each statement the actor in
// its context is compared with the one last installed on that connection, and
// installed when it differs. A statement without an actor clears the previous
// one. If installing fails, the statement does not run.
//
// Inside a transaction, a statement whose context has no actor uses the actor of
// the transaction: the one it began with, or else the first one it saw.
//
// Settings belong to the database session, so this does not work through a
// connection pooler in transaction or statement mode.
func Wrap(c driver.Connector) driver.Connector {
	return &actorConnector{c}
}

type actorConnector struct{ driver.Connector }

func (c *actorConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	inner, ok := conn.(innerConn)
	if !ok {
		_ = conn.Close()
		return nil, fmt.Errorf("postgres.Wrap: unsupported driver connection %T", conn)
	}
	return &actorConn{innerConn: inner}, nil
}

type innerConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.Pinger
	driver.SessionResetter
	driver.Validator
}

// actorConn needs no lock: database/sql uses a connection from one goroutine at
// a time.
type actorConn struct {
	innerConn

	installed common.Actor // what the server has, if known
	known     bool         // false on a new connection and after anything that may change it

	inTx    bool
	txActor common.Actor
	setInTx bool // a rollback would revert installed
}

// install makes the server's settings match the actor of ctx.
func (c *actorConn) install(ctx context.Context) error {
	want, ok := common.ActorFromContext(ctx)
	if !ok {
		want = common.Actor{RequestID: common.GetContextRequestID(ctx)}
	}
	if c.inTx {
		switch {
		case ok && c.txActor.Type == "":
			c.txActor = want
		case !ok && (c.txActor.Type != "" || want.RequestID == ""):
			want = c.txActor
		}
	}
	if c.known && c.installed == want {
		return nil
	}

	c.known = false
	values := []string{
		string(want.Type), want.ID, want.Name, want.Role, want.Source, want.RequestID, want.OriginID, want.OriginName,
	}
	args := make([]driver.NamedValue, len(values))
	for i, v := range values {
		args[i] = driver.NamedValue{Ordinal: i + 1, Value: cleanText(v)}
	}
	if _, err := c.innerConn.ExecContext(ctx, setActorQuery, args); err != nil {
		return err // unchanged, so database/sql still recognizes driver.ErrBadConn
	}
	c.installed, c.known = want, true
	c.setInTx = c.inTx
	return nil
}

// before prepares the connection for query. Session and transaction control
// writes no rows, and some of it must run in an aborted transaction or as the
// first statement, so it runs as is.
func (c *actorConn) before(ctx context.Context, query string) error {
	if isControl(query) {
		return nil
	}
	return c.install(ctx)
}

// after forgets the installed actor if query may have changed the settings, or
// ended a transaction or savepoint in which they were set.
func (c *actorConn) after(query string) {
	if isControl(query) || strings.IndexByte(query, ';') >= 0 ||
		strings.HasPrefix(strings.TrimSpace(query), "/*") || strings.HasPrefix(strings.TrimSpace(query), "--") ||
		strings.Contains(query, "set_config") {
		c.known = false
	}
}

func isControl(query string) bool {
	query = strings.TrimLeft(query, " \t\r\n")
	word := query
	if i := strings.IndexAny(query[:min(len(query), 16)], " \t\r\n;"); i >= 0 {
		word = query[:i]
	}
	switch strings.ToUpper(word[:min(len(word), 16)]) {
	case "BEGIN", "START", "COMMIT", "END", "ROLLBACK", "ABORT", "SET", "RESET", "DISCARD":
		// Several statements in one string may include writes.
		rest := strings.TrimRight(query, " \t\r\n;")
		return strings.IndexByte(rest, ';') < 0
	}
	return false
}

// cleanText drops what PostgreSQL text cannot hold.
func cleanText(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, ""), "\x00", "")
}

func (c *actorConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := c.before(ctx, query); err != nil {
		return nil, err
	}
	defer c.after(query)
	return c.innerConn.ExecContext(ctx, query, args)
}

func (c *actorConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if err := c.before(ctx, query); err != nil {
		return nil, err
	}
	defer c.after(query)
	return c.innerConn.QueryContext(ctx, query, args)
}

// BeginTx installs the actor before BEGIN, so a rollback does not revert it.
func (c *actorConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := c.install(ctx); err != nil {
		return nil, err
	}
	tx, err := c.innerConn.BeginTx(ctx, opts)
	if err != nil {
		c.known = false
		return nil, err
	}
	c.inTx, c.txActor, c.setInTx = true, c.installed, false
	return &actorTx{Tx: tx, conn: c}, nil
}

func (c *actorConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

type actorTx struct {
	driver.Tx
	conn *actorConn
}

// A commit can end as a rollback on the server without an error, so both ends
// are treated alike.
func (t *actorTx) end() {
	if t.conn.setInTx {
		t.conn.known = false
	}
	t.conn.inTx, t.conn.txActor, t.conn.setInTx = false, common.Actor{}, false
}

func (t *actorTx) Commit() error {
	defer t.end()
	return t.Tx.Commit()
}

func (t *actorTx) Rollback() error {
	defer t.end()
	return t.Tx.Rollback()
}

func (c *actorConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	stmt, err := c.innerConn.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	inner, ok := stmt.(innerStmt)
	if !ok {
		_ = stmt.Close()
		return nil, fmt.Errorf("postgres.Wrap: unsupported driver statement %T", stmt)
	}
	return &actorStmt{innerStmt: inner, conn: c, query: query}, nil
}

func (c *actorConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

type innerStmt interface {
	driver.Stmt
	driver.StmtExecContext
	driver.StmtQueryContext
}

type actorStmt struct {
	innerStmt
	conn  *actorConn
	query string
}

func (s *actorStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if err := s.conn.before(ctx, s.query); err != nil {
		return nil, err
	}
	defer s.conn.after(s.query)
	return s.innerStmt.ExecContext(ctx, args)
}

func (s *actorStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if err := s.conn.before(ctx, s.query); err != nil {
		return nil, err
	}
	defer s.conn.after(s.query)
	return s.innerStmt.QueryContext(ctx, args)
}
