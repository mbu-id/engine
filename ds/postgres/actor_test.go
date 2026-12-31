package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/mbu-id/engine/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"
	"github.com/uptrace/bun/driver/pgdriver"
	"go.uber.org/zap"
)

// These tests need a disposable PostgreSQL:
//
//	ENGINE_TEST_POSTGRES_DSN=postgres://... go test -race ./ds/postgres
func testDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("ENGINE_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("ENGINE_TEST_POSTGRES_DSN is not set")
	}
	return dsn
}

// testDB returns a pool and a log table that a trigger fills from the settings,
// the same way the audit trigger reads them.
func testDB(t *testing.T, maxConns int) *bun.DB {
	t.Helper()
	db := bun.NewDB(sql.OpenDB(Wrap(pgdriver.NewConnector(pgdriver.WithDSN(testDSN(t))))), pgdialect.New())
	db.SetMaxOpenConns(maxConns)
	db.SetMaxIdleConns(maxConns)

	schema := fmt.Sprintf("actor_%d", time.Now().UnixNano())
	_, err := db.Exec(fmt.Sprintf(`
		CREATE SCHEMA %[1]s;
		CREATE TABLE %[1]s.item (id text PRIMARY KEY);
		CREATE TABLE %[1]s.log (id text, actor text, request_id text);
		CREATE FUNCTION %[1]s.record() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			INSERT INTO %[1]s.log VALUES (NEW.id,
				coalesce(current_setting('activity.actor_id', true), ''),
				coalesce(current_setting('activity.request_id', true), ''));
			RETURN NEW;
		END $$;
		CREATE TRIGGER record AFTER INSERT ON %[1]s.item FOR EACH ROW EXECUTE FUNCTION %[1]s.record();`, schema))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = db.Exec("DROP SCHEMA " + schema + " CASCADE")
		_ = db.Close()
	})
	testSchemas.Store(db, schema)
	return db
}

var testSchemas sync.Map

func schemaOf(db *bun.DB) string {
	s, _ := testSchemas.Load(db)
	return s.(string)
}

func as(id string) context.Context {
	return common.WithActor(context.Background(), common.Actor{Type: common.ActorUser, ID: id, Name: "User " + id, RequestID: "req-" + id})
}

type execer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func insert(ctx context.Context, db *bun.DB, on execer, id string) error {
	_, err := on.ExecContext(ctx, "INSERT INTO "+schemaOf(db)+".item VALUES (?)", id)
	return err
}

func loggedActor(t *testing.T, db *bun.DB, id string) string {
	t.Helper()
	var actor string
	require.NoError(t, db.QueryRow("SELECT actor FROM "+schemaOf(db)+".log WHERE id = ?", id).Scan(&actor))
	return actor
}

func TestWrapAlternatingUsersOnOneConnection(t *testing.T) {
	db := testDB(t, 1)
	for i, who := range []string{"a", "b", "a", "a", "b"} {
		id := fmt.Sprint(i)
		require.NoError(t, insert(as(who), db, db, id))
		assert.Equal(t, who, loggedActor(t, db, id))
	}
}

func TestWrapClearsActorForStatementWithoutOne(t *testing.T) {
	db := testDB(t, 1)
	require.NoError(t, insert(as("a"), db, db, "1"))
	require.NoError(t, insert(context.Background(), db, db, "2"))
	assert.Equal(t, "a", loggedActor(t, db, "1"))
	assert.Empty(t, loggedActor(t, db, "2"))
}

func TestWrapInstallsEverySetting(t *testing.T) {
	db := testDB(t, 1)
	ctx := common.WithActor(context.Background(), common.Actor{
		Type: common.ActorSystem, ID: `i'd\`, Name: "Zoë; DROP \x00\xff'--", Role: "role", Source: "src", RequestID: "req", OriginID: "oid", OriginName: "oname",
	})
	want := map[string]string{
		SettingActorType: "system", SettingActorID: `i'd\`, SettingActorName: "Zoë; DROP '--", SettingActorRole: "role",
		SettingSource: "src", SettingRequestID: "req", SettingOriginID: "oid", SettingOriginName: "oname",
	}
	for name, value := range want {
		var got string
		require.NoError(t, db.QueryRowContext(ctx, "SELECT current_setting(?, true)", name).Scan(&got))
		assert.Equal(t, value, got, name)
	}
}

func TestWrapKeepsRequestIDWithoutActor(t *testing.T) {
	db := testDB(t, 1)
	ctx := context.WithValue(context.Background(), common.ContextRequestIDKey, "req-9")
	require.NoError(t, insert(ctx, db, db, "1"))
	var actor, req string
	require.NoError(t, db.QueryRow("SELECT actor, request_id FROM "+schemaOf(db)+".log").Scan(&actor, &req))
	assert.Empty(t, actor)
	assert.Equal(t, "req-9", req)
}

func TestWrapBackgroundContextInsideTransaction(t *testing.T) {
	db := testDB(t, 1)
	require.NoError(t, db.RunInTx(as("a"), nil, func(_ context.Context, tx bun.Tx) error {
		return insert(context.Background(), db, tx, "1")
	}))
	assert.Equal(t, "a", loggedActor(t, db, "1"))

	// A transaction opened without an actor takes the first one it sees.
	require.NoError(t, db.RunInTx(context.Background(), nil, func(_ context.Context, tx bun.Tx) error {
		if err := insert(as("b"), db, tx, "2"); err != nil {
			return err
		}
		return insert(context.Background(), db, tx, "3")
	}))
	assert.Equal(t, "b", loggedActor(t, db, "2"))
	assert.Equal(t, "b", loggedActor(t, db, "3"))

	require.NoError(t, insert(context.Background(), db, db, "4"))
	assert.Empty(t, loggedActor(t, db, "4"), "the transaction actor must end with the transaction")
}

func TestWrapRollback(t *testing.T) {
	db := testDB(t, 1)
	require.NoError(t, insert(as("a"), db, db, "1"))

	// PostgreSQL reverts settings made inside a rolled back transaction, so the
	// connection is back on "a" while the last actor sent was "b".
	boom := errors.New("boom")
	require.ErrorIs(t, db.RunInTx(as("a"), nil, func(_ context.Context, tx bun.Tx) error {
		require.NoError(t, insert(as("b"), db, tx, "x"))
		return boom
	}), boom)
	require.NoError(t, insert(as("b"), db, db, "2"))
	assert.Equal(t, "b", loggedActor(t, db, "2"))
}

func TestWrapCommitOfAbortedTransaction(t *testing.T) {
	db := testDB(t, 1)
	tx, err := db.BeginTx(as("a"), nil)
	require.NoError(t, err)
	require.NoError(t, insert(as("b"), db, tx, "x"))
	_, err = tx.ExecContext(as("b"), "SELECT 1/0")
	require.Error(t, err)
	_ = tx.Commit() // the server answers ROLLBACK

	require.NoError(t, insert(as("b"), db, db, "1"))
	assert.Equal(t, "b", loggedActor(t, db, "1"))
}

func TestWrapSavepointRollback(t *testing.T) {
	db := testDB(t, 1)
	require.NoError(t, db.RunInTx(as("a"), nil, func(ctx context.Context, tx bun.Tx) error {
		err := tx.RunInTx(ctx, nil, func(_ context.Context, sp bun.Tx) error {
			require.NoError(t, insert(as("b"), db, sp, "x"))
			_, err := sp.ExecContext(as("b"), "SELECT 1/0") // aborts, so only ROLLBACK TO works now
			return err
		})
		require.Error(t, err)
		return insert(as("b"), db, tx, "1")
	}))
	assert.Equal(t, "b", loggedActor(t, db, "1"))
}

func TestWrapRawTransactionControl(t *testing.T) {
	db := testDB(t, 1)
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	exec := func(ctx context.Context, q string) {
		_, err := conn.ExecContext(ctx, q)
		require.NoError(t, err, q)
	}
	for i, end := range []string{"ROLLBACK", " rollback", "/* note */ ROLLBACK", "SELECT 1; ROLLBACK", "RESET ALL", "DISCARD ALL", "SELECT set_config('activity.actor_id', 'z', false)"} {
		exec(as("a"), "SELECT 1")
		if i < 4 {
			exec(as("a"), "BEGIN")
		}
		exec(as("b"), "SELECT 1")
		exec(as("b"), end)
		id := fmt.Sprint(i)
		require.NoError(t, insert(as("b"), db, conn, id))
		require.NoError(t, conn.Close())
		assert.Equal(t, "b", loggedActor(t, db, id), end)
		conn, err = db.Conn(context.Background())
		require.NoError(t, err)
	}
	require.NoError(t, conn.Close())
}

func TestWrapAllowsIsolationLevelAsFirstStatement(t *testing.T) {
	db := testDB(t, 1)
	require.NoError(t, db.RunInTx(context.Background(), nil, func(_ context.Context, tx bun.Tx) error {
		if _, err := tx.ExecContext(as("a"), "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"); err != nil {
			return err
		}
		return insert(as("a"), db, tx, "1")
	}))
	assert.Equal(t, "a", loggedActor(t, db, "1"))
}

func TestWrapPreparedStatement(t *testing.T) {
	db := testDB(t, 1)
	stmt, err := db.DB.Prepare("INSERT INTO " + schemaOf(db) + ".item VALUES ($1)")
	require.NoError(t, err)
	defer stmt.Close()
	for _, who := range []string{"a", "b"} {
		_, err = stmt.ExecContext(as(who), who)
		require.NoError(t, err)
	}
	assert.Equal(t, "a", loggedActor(t, db, "a"))
	assert.Equal(t, "b", loggedActor(t, db, "b"))
}

func TestWrapLostConnection(t *testing.T) {
	db := testDB(t, 1)
	require.NoError(t, insert(as("a"), db, db, "1"))

	var pid int
	require.NoError(t, db.QueryRowContext(as("a"), "SELECT pg_backend_pid()").Scan(&pid))
	admin := sql.OpenDB(pgdriver.NewConnector(pgdriver.WithDSN(testDSN(t))))
	defer admin.Close()
	_, err := admin.Exec("SELECT pg_terminate_backend($1)", pid)
	require.NoError(t, err)

	// The broken connection may fail one statement; it must never log a wrong actor.
	require.Eventually(t, func() bool { return insert(as("a"), db, db, "2") == nil }, 5*time.Second, 20*time.Millisecond)
	assert.Equal(t, "a", loggedActor(t, db, "2"))
	require.NoError(t, insert(context.Background(), db, db, "3"))
	assert.Empty(t, loggedActor(t, db, "3"))
}

func TestWrapConcurrentUsersOnSharedPool(t *testing.T) {
	db := testDB(t, 4)
	var wg sync.WaitGroup
	for w := range 16 {
		wg.Go(func() {
			who := fmt.Sprintf("u%d", w)
			for i := range 40 {
				ctx, name := as(who), who
				if i%5 == 0 {
					ctx, name = context.Background(), "none"
				}
				id := fmt.Sprintf("%s:%d:%d", name, w, i)
				if i%3 == 0 {
					err := db.RunInTx(ctx, nil, func(_ context.Context, tx bun.Tx) error {
						if err := insert(context.Background(), db, tx, id); err != nil {
							return err
						}
						if i%2 == 0 {
							return errors.New("roll back")
						}
						return nil
					})
					if i%2 != 0 {
						assert.NoError(t, err)
					}
					continue
				}
				assert.NoError(t, insert(ctx, db, db, id))
			}
		})
	}
	wg.Wait()

	var total, wrong int
	require.NoError(t, db.QueryRow("SELECT count(*), count(*) FILTER (WHERE actor <> CASE split_part(id, ':', 1) WHEN 'none' THEN '' ELSE split_part(id, ':', 1) END) FROM "+schemaOf(db)+".log").Scan(&total, &wrong))
	assert.Greater(t, total, 400)
	assert.Zero(t, wrong)
}

func TestNewClientInstallsWrap(t *testing.T) {
	c, err := NewClient(&Config{Datasource: testDSN(t)}, zap.NewNop())
	require.NoError(t, err)
	defer c.db.Close()
	var got string
	require.NoError(t, c.GetDB().NewRaw("SELECT current_setting('activity.actor_id', true)").Scan(as("a"), &got))
	assert.Equal(t, "a", got)
}
