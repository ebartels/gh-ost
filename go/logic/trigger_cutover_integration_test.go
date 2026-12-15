/*
   Copyright 2025 GitHub Inc.
	 See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package logic

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/github/gh-ost/go/base"
)

// A cut-over attempt that fails after the triggers exist must not lose writes, and the retry must succeed.
func (suite *MigratorTestSuite) TestTriggerCutOverFailureAfterTriggersLosesNoWrites() {
	ctx := context.Background()
	mirror := fmt.Sprintf("%s.%s_mirror", testMysqlDatabase, testMysqlTableName)
	for _, table := range []string{getTestTableName(), mirror} {
		_, err := suite.db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, name VARCHAR(64), n INT NOT NULL)", table))
		suite.Require().NoError(err)
		_, err = suite.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s (id, name, n) WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM s WHERE i < 1000) SELECT i, CONCAT('row-', i), 0 FROM s", table))
		suite.Require().NoError(err)
	}
	defer suite.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+mirror)
	_, _ = suite.db.ExecContext(ctx, "SET GLOBAL log_bin_trust_function_creators = 1")

	write := func(stmt string, args ...interface{}) error {
		tx, err := suite.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		for _, table := range []string{getTestTableName(), mirror} {
			if _, err := tx.ExecContext(ctx, fmt.Sprintf(stmt, table), args...); err != nil {
				tx.Rollback()
				return err
			}
		}
		return tx.Commit()
	}
	randomWrite := func(r *rand.Rand) error {
		id := r.Intn(1200) + 1
		switch r.Intn(3) {
		case 0:
			return write("INSERT INTO %s (id, name, n) VALUES (?, ?, 1) ON DUPLICATE KEY UPDATE n = n + 1", id, fmt.Sprintf("new-%d", id))
		case 1:
			return write("UPDATE %s SET n = n + 1, name = ? WHERE id = ?", fmt.Sprintf("upd-%d", r.Int()), id)
		default:
			return write("DELETE FROM %s WHERE id = ?", id)
		}
	}

	var hookCalls int64
	triggerCutOverAfterTriggersHook = func() error {
		if atomic.AddInt64(&hookCalls, 1) > 1 {
			return nil
		}
		r := rand.New(rand.NewSource(1))
		for i := 0; i < 200; i++ {
			if err := randomWrite(r); err != nil {
				return err
			}
		}
		return errors.New("injected failure after cut-over triggers were created")
	}
	defer func() { triggerCutOverAfterTriggersHook = nil }()

	stop := make(chan struct{})
	var writers sync.WaitGroup
	for w := 0; w < 4; w++ {
		writers.Add(1)
		go func(seed int64) {
			defer writers.Done()
			r := rand.New(rand.NewSource(seed))
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = randomWrite(r)
			}
		}(int64(w + 10))
	}

	connectionConfig, err := getTestConnectionConfig(ctx, suite.mysqlContainer)
	suite.Require().NoError(err)
	migrationContext := newTestMigrationContext()
	migrationContext.ApplierConnectionConfig = connectionConfig
	migrationContext.InspectorConnectionConfig = connectionConfig
	migrationContext.SetConnectionConfig("innodb")
	migrationContext.AlterStatementOptions = "ADD COLUMN extra INT NULL"
	migrationContext.CutOverType = base.CutOverTrigger
	migrationContext.CutOverLockTimeoutSeconds = 4
	migrationContext.ChunkSize = 100
	migrationContext.SetDefaultNumRetries(5)

	migrator := NewMigrator(migrationContext, "0.0.0")
	migrateErr := migrator.Migrate()
	time.Sleep(500 * time.Millisecond)
	close(stop)
	writers.Wait()
	suite.Require().NoError(migrateErr)
	suite.Require().GreaterOrEqual(atomic.LoadInt64(&hookCalls), int64(2), "cut-over should have been retried after the injected failure")

	var mismatches int64
	suite.Require().NoError(suite.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM (
		SELECT id FROM (SELECT id, name, n FROM %[1]s UNION ALL SELECT id, name, n FROM %[2]s) u
		GROUP BY id, name, n HAVING COUNT(*) <> 2) x`, getTestTableName(), mirror)).Scan(&mismatches))
	suite.Require().Zero(mismatches, "migrated table differs from mirror")

	var triggers int64
	suite.Require().NoError(suite.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.triggers WHERE trigger_schema = ?", testMysqlDatabase).Scan(&triggers))
	suite.Require().Zero(triggers, "cut-over triggers left behind")

	var extraColumns int64
	suite.Require().NoError(suite.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = ? AND table_name = ? AND column_name = 'extra'", testMysqlDatabase, testMysqlTableName).Scan(&extraColumns))
	suite.Require().Equal(int64(1), extraColumns, "migration did not swap tables")
}
