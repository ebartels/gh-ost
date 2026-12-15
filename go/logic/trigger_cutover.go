/*
   Copyright 2025 GitHub Inc.
	 See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package logic

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/github/gh-ost/go/base"
	"github.com/github/gh-ost/go/binlog"
	"github.com/github/gh-ost/go/sql"
	drivermysql "github.com/go-sql-driver/mysql"
)

// Trigger cut-over for Galera/PXC, where LOCK TABLES is node-local. Keys recorded between the
// two markers are kept across failed attempts and only discarded after a successful swap.
// triggerCutOverAfterTriggersHook is a test seam; nil in production.
var triggerCutOverAfterTriggersHook func() error

const (
	StopWriteEvents                ChangelogState = "StopWriteEvents"
	AllEventsUpToTriggersProcessed ChangelogState = "AllEventsUpToTriggersProcessed"
)

type triggerCutOverMarker struct {
	state string
	keys  [][]interface{}
}

type triggerCutOverState struct {
	recording        int64
	triggersMayExist int64

	mu        sync.Mutex
	expected  string
	keys      map[string][]interface{}
	keysOrder []string

	stopped        chan *triggerCutOverMarker
	triggersActive chan *triggerCutOverMarker
}

func newTriggerCutOverState() *triggerCutOverState {
	return &triggerCutOverState{
		keys:           make(map[string][]interface{}),
		stopped:        make(chan *triggerCutOverMarker, 1),
		triggersActive: make(chan *triggerCutOverMarker, 1),
	}
}

func (st *triggerCutOverState) isRecording() bool {
	return st != nil && atomic.LoadInt64(&st.recording) == 1
}

func uniqueKeyMapKey(key []interface{}) string {
	var b strings.Builder
	for _, v := range key {
		fmt.Fprintf(&b, "%T:%v\x00", v, v)
	}
	return b.String()
}

func (st *triggerCutOverState) record(keys [][]interface{}) {
	st.mu.Lock()
	defer st.mu.Unlock()
	for _, key := range keys {
		k := uniqueKeyMapKey(key)
		if _, ok := st.keys[k]; !ok {
			st.keys[k] = key
			st.keysOrder = append(st.keysOrder, k)
		}
	}
}

func (st *triggerCutOverState) snapshot() [][]interface{} {
	st.mu.Lock()
	defer st.mu.Unlock()
	result := make([][]interface{}, 0, len(st.keysOrder))
	for _, k := range st.keysOrder {
		result = append(result, st.keys[k])
	}
	return result
}

func (st *triggerCutOverState) setExpected(challenge string) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.expected = challenge
}

// onMarker runs on the apply goroutine, in binlog order. Stale markers from earlier attempts are ignored.
func (st *triggerCutOverState) onMarker(state ChangelogState, challenge string) {
	st.mu.Lock()
	if st.expected != challenge {
		st.mu.Unlock()
		return
	}
	st.mu.Unlock()
	marker := &triggerCutOverMarker{state: challenge}
	ch := st.triggersActive
	if state == StopWriteEvents {
		atomic.StoreInt64(&st.recording, 1)
		ch = st.stopped
	} else {
		marker.keys = st.snapshot()
	}
	sendOverwritingOldest(ch, marker)
}

// stopRecording resumes normal binlog apply. Recorded keys are kept for the next attempt.
func (st *triggerCutOverState) stopRecording() {
	st.mu.Lock()
	st.expected = ""
	st.mu.Unlock()
	atomic.StoreInt64(&st.recording, 0)
}

func (st *triggerCutOverState) clear() {
	st.stopRecording()
	st.mu.Lock()
	st.keys = make(map[string][]interface{})
	st.keysOrder = nil
	st.mu.Unlock()
}

func sendOverwritingOldest(ch chan *triggerCutOverMarker, marker *triggerCutOverMarker) {
	select {
	case ch <- marker:
		return
	default:
	}
	select {
	case <-ch:
	default:
	}
	select {
	case ch <- marker:
	default:
	}
}

// onTriggerCutOverChangelogState is called by the streamer when it reads one of the trigger cut-over markers.
func (mgtr *Migrator) onTriggerCutOverChangelogState(state ChangelogState, challenge string) {
	var applyEventFunc tableWriteFunc = func() error {
		mgtr.triggerCutOver.onMarker(state, challenge)
		return nil
	}
	go func() {
		_ = base.SendWithContext(mgtr.migrationContext.GetContext(), mgtr.applyEventsQueue, newApplyEventStructByFunc(&applyEventFunc))
	}()
}

// recordTriggerCutOverEvent records the unique keys of a DML event instead of applying it.
func (mgtr *Migrator) recordTriggerCutOverEvent(dmlEvent *binlog.BinlogDMLEvent) {
	mgtr.triggerCutOver.record(mgtr.applier.ObtainUniqueKeyValuesOfEvent(dmlEvent))
}

func (mgtr *Migrator) waitForTriggerCutOverMarker(state ChangelogState, ch chan *triggerCutOverMarker) (*triggerCutOverMarker, error) {
	timeout := time.NewTimer(time.Second * time.Duration(mgtr.migrationContext.CutOverLockTimeoutSeconds))
	defer timeout.Stop()
	startTime := time.Now()
	challenge := fmt.Sprintf("%s:%d", string(state), startTime.UnixNano())
	mgtr.triggerCutOver.setExpected(challenge)

	mgtr.migrationContext.Log.Infof("Writing changelog state: %+v", challenge)
	if _, err := mgtr.applier.WriteChangelogState(challenge); err != nil {
		return nil, err
	}
	for {
		select {
		case <-timeout.C:
			return nil, mgtr.migrationContext.Log.Errorf("timeout while waiting for changelog state %s", state)
		case marker := <-ch:
			if marker.state == challenge {
				mgtr.migrationContext.Log.Infof("Done waiting for %s; duration=%+v", state, time.Since(startTime))
				return marker, nil
			}
			mgtr.migrationContext.Log.Infof("Waiting for %s: skipping %s", state, marker.state)
		}
	}
}

// cutOverTrigger swaps the tables without LOCK TABLES, using temporary triggers on the original table.
func (mgtr *Migrator) cutOverTrigger() (err error) {
	atomic.StoreInt64(&mgtr.migrationContext.InCutOverCriticalSectionFlag, 1)
	defer atomic.StoreInt64(&mgtr.migrationContext.InCutOverCriticalSectionFlag, 0)

	swapped := false
	defer func() {
		if err == nil || swapped {
			return
		}
		// Drop triggers before resuming binlog apply, so no write goes unrecorded in between.
		mgtr.dropCutOverTriggersIgnoringAbort()
		mgtr.triggerCutOver.stopRecording()
	}()

	if err := mgtr.retryOperation(mgtr.applier.DropCutOverTriggers); err != nil {
		return err
	}
	if _, err := mgtr.waitForTriggerCutOverMarker(StopWriteEvents, mgtr.triggerCutOver.stopped); err != nil {
		return err
	}
	mgtr.migrationContext.LockTablesStartTime = time.Now()
	atomic.StoreInt64(&mgtr.triggerCutOver.triggersMayExist, 1)
	if err := mgtr.retryOperation(mgtr.applier.CreateCutOverTriggers); err != nil {
		return err
	}
	marker, err := mgtr.waitForTriggerCutOverMarker(AllEventsUpToTriggersProcessed, mgtr.triggerCutOver.triggersActive)
	if err != nil {
		return err
	}
	if triggerCutOverAfterTriggersHook != nil {
		if err := triggerCutOverAfterTriggersHook(); err != nil {
			return err
		}
	}
	if err := mgtr.retryOperation(func() error { return mgtr.applier.CopyCutOverKeys(marker.keys) }); err != nil {
		return err
	}
	if err := mgtr.retryOperation(mgtr.applier.SwapTablesForTriggerCutOver); err != nil {
		return err
	}
	swapped = true
	mgtr.triggerCutOver.clear()
	// Tables are already swapped; the triggers now sit on the old table and must not fail the cut-over.
	mgtr.dropCutOverTriggersIgnoringAbort()

	triggersAndRename := mgtr.migrationContext.RenameTablesEndTime.Sub(mgtr.migrationContext.LockTablesStartTime)
	renameOnly := mgtr.migrationContext.RenameTablesEndTime.Sub(mgtr.migrationContext.RenameTablesStartTime)
	mgtr.migrationContext.Log.Infof("Triggers & rename duration: %s (rename only: %s); re-copied %d rows", triggersAndRename, renameOnly, len(marker.keys))
	return nil
}

// dropCutOverTriggersIgnoringAbort also runs during abort/teardown, unlike retryOperation.
func (mgtr *Migrator) dropCutOverTriggersIgnoringAbort() {
	if mgtr.triggerCutOver == nil || atomic.LoadInt64(&mgtr.triggerCutOver.triggersMayExist) == 0 || mgtr.applier == nil {
		return
	}
	var err error
	for i := 0; i < 3; i++ {
		if i > 0 {
			RetrySleepFn(time.Second)
		}
		if err = mgtr.applier.DropCutOverTriggers(); err == nil {
			atomic.StoreInt64(&mgtr.triggerCutOver.triggersMayExist, 0)
			mgtr.migrationContext.Log.Infof("Dropped cut-over triggers %s_{del,ins,upd}", mgtr.applier.cutOverTriggerNamePrefix())
			return
		}
	}
	mgtr.migrationContext.Log.Errorf("FAILED to drop cut-over triggers %s_{del,ins,upd} on %s: %+v; drop them manually",
		mgtr.applier.cutOverTriggerNamePrefix(), sql.EscapeName(mgtr.migrationContext.DatabaseName), err)
}

var nonWordRegexp = regexp.MustCompile(`\W`)

// cutOverTriggerNamePrefix keeps trigger names (prefix + "_ins") within MySQL's 64-character limit.
func (apl *Applier) cutOverTriggerNamePrefix() string {
	prefix := nonWordRegexp.ReplaceAllString(fmt.Sprintf("ghost_%s_%s", apl.migrationContext.DatabaseName, apl.migrationContext.OriginalTableName), "_")
	if len(prefix) <= 60 {
		return prefix
	}
	sum := sha1.Sum([]byte(prefix))
	return "ghost_" + hex.EncodeToString(sum[:])[:40]
}

func (apl *Applier) buildCutOverTriggers() (*sql.CutOverTriggers, error) {
	return sql.BuildCutOverTriggers(
		apl.migrationContext.DatabaseName,
		apl.migrationContext.OriginalTableName,
		apl.migrationContext.GetGhostTableName(),
		apl.cutOverTriggerNamePrefix(),
		apl.migrationContext.UniqueKey.Columns.Names(),
		apl.migrationContext.SharedColumns.Names(),
		apl.migrationContext.MappedSharedColumns.Names(),
	)
}

// execWithDMLSession runs statements on one connection with the same session settings as binlog DML apply.
// DDL (inTx=false) also gets lock_wait_timeout, so a metadata lock wait cannot queue app writes for long.
func (apl *Applier) execWithDMLSession(inTx bool, statements func(exec func(query string, args ...interface{}) error) error) error {
	ctx := context.Background()
	conn, err := apl.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	sessionQuery := fmt.Sprintf("SET /* gh-ost */ SESSION time_zone = '+00:00', %s", apl.generateSqlModeQuery())
	if !inTx {
		sessionQuery = fmt.Sprintf("%s, lock_wait_timeout = %d", sessionQuery, apl.migrationContext.CutOverLockTimeoutSeconds)
	}
	if _, err := conn.ExecContext(ctx, sessionQuery); err != nil {
		return err
	}
	if !inTx {
		return statements(func(query string, args ...interface{}) error {
			_, err := conn.ExecContext(ctx, query, args...)
			return err
		})
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := statements(func(query string, args ...interface{}) error {
		_, err := tx.ExecContext(ctx, query, args...)
		return err
	}); err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}

// CreateCutOverTriggers creates the AFTER DELETE/INSERT/UPDATE triggers on the original table.
func (apl *Applier) CreateCutOverTriggers() error {
	triggers, err := apl.buildCutOverTriggers()
	if err != nil {
		return err
	}
	apl.migrationContext.Log.Infof("Creating cut-over triggers %s, %s, %s on %s.%s", triggers.DeleteName, triggers.InsertName, triggers.UpdateName,
		sql.EscapeName(apl.migrationContext.DatabaseName), sql.EscapeName(apl.migrationContext.OriginalTableName))
	return apl.execWithDMLSession(false, func(exec func(string, ...interface{}) error) error {
		for _, ddl := range []string{triggers.Delete, triggers.Insert, triggers.Update} {
			if err := exec(ddl); err != nil {
				return err
			}
		}
		return nil
	})
}

// DropCutOverTriggers drops the cut-over triggers if they exist.
func (apl *Applier) DropCutOverTriggers() error {
	prefix := apl.cutOverTriggerNamePrefix()
	return apl.execWithDMLSession(false, func(exec func(string, ...interface{}) error) error {
		for _, suffix := range []string{"_del", "_ins", "_upd"} {
			if err := exec(fmt.Sprintf("drop /* gh-ost */ trigger if exists %s.%s", sql.EscapeName(apl.migrationContext.DatabaseName), sql.EscapeName(prefix+suffix))); err != nil {
				return err
			}
		}
		return nil
	})
}

// ObtainUniqueKeyValuesOfEvent returns the unique keys a DML event touches (both old and new key when an UPDATE changes it).
func (apl *Applier) ObtainUniqueKeyValuesOfEvent(dmlEvent *binlog.BinlogDMLEvent) [][]interface{} {
	tableColumns := apl.migrationContext.OriginalTableColumns
	uniqueKeyColumns := &apl.migrationContext.UniqueKey.Columns
	switch dmlEvent.DML {
	case binlog.DeleteDML:
		return [][]interface{}{sql.ObtainUniqueKeyValues(tableColumns, uniqueKeyColumns, dmlEvent.WhereColumnValues.AbstractValues())}
	case binlog.InsertDML:
		return [][]interface{}{sql.ObtainUniqueKeyValues(tableColumns, uniqueKeyColumns, dmlEvent.NewColumnValues.AbstractValues())}
	case binlog.UpdateDML:
		keys := [][]interface{}{sql.ObtainUniqueKeyValues(tableColumns, uniqueKeyColumns, dmlEvent.NewColumnValues.AbstractValues())}
		if _, modified := apl.updateModifiesUniqueKeyColumns(dmlEvent); modified {
			keys = append(keys, sql.ObtainUniqueKeyValues(tableColumns, uniqueKeyColumns, dmlEvent.WhereColumnValues.AbstractValues()))
		}
		return keys
	}
	return nil
}

// CopyCutOverKeys re-copies the given rows from the original table into the ghost table, in chunks.
func (apl *Applier) CopyCutOverKeys(keys [][]interface{}) error {
	chunkSize := int(atomic.LoadInt64(&apl.migrationContext.ChunkSize))
	if chunkSize <= 0 {
		chunkSize = 1000
	}
	mysql8 := !strings.HasPrefix(apl.migrationContext.ApplierMySQLVersion, "5.")
	for start := 0; start < len(keys); start += chunkSize {
		end := start + chunkSize
		if end > len(keys) {
			end = len(keys)
		}
		chunk := keys[start:end]
		deleteQuery, deleteArgs, err := sql.BuildTriggerCutOverDeleteQuery(
			apl.migrationContext.DatabaseName, apl.migrationContext.GetGhostTableName(),
			&apl.migrationContext.UniqueKey.Columns, chunk)
		if err != nil {
			return err
		}
		copyQuery, copyArgs, err := sql.BuildTriggerCutOverCopyQuery(
			apl.migrationContext.DatabaseName, apl.migrationContext.OriginalTableName, apl.migrationContext.GetGhostTableName(),
			apl.migrationContext.SharedColumns.Names(), apl.migrationContext.MappedSharedColumns.Names(),
			apl.migrationContext.UniqueKey.Name, &apl.migrationContext.UniqueKey.Columns, chunk, mysql8)
		if err != nil {
			return err
		}
		apl.migrationContext.Log.Infof("Re-copying rows changed during trigger creation (%d-%d of %d)", start+1, end, len(keys))
		if err := apl.execWithDMLSession(true, func(exec func(string, ...interface{}) error) error {
			if err := exec(deleteQuery, deleteArgs...); err != nil {
				return err
			}
			return exec(copyQuery, copyArgs...)
		}); err != nil {
			return err
		}
	}
	return nil
}

// SwapTablesForTriggerCutOver renames original->old and ghost->original in one statement.
func (apl *Applier) SwapTablesForTriggerCutOver() error {
	db := sql.EscapeName(apl.migrationContext.DatabaseName)
	query := fmt.Sprintf("rename /* gh-ost */ table %s.%s to %s.%s, %s.%s to %s.%s",
		db, sql.EscapeName(apl.migrationContext.OriginalTableName), db, sql.EscapeName(apl.migrationContext.GetOldTableName()),
		db, sql.EscapeName(apl.migrationContext.GetGhostTableName()), db, sql.EscapeName(apl.migrationContext.OriginalTableName))
	apl.migrationContext.Log.Infof("Swapping tables: %s", query)
	apl.migrationContext.RenameTablesStartTime = time.Now()
	if err := apl.execWithDMLSession(false, func(exec func(string, ...interface{}) error) error { return exec(query) }); err != nil {
		return err
	}
	apl.migrationContext.RenameTablesEndTime = time.Now()
	apl.migrationContext.Log.Infof("Tables swapped")
	return nil
}

// isGetLockRefusalCandidate reports whether a GET_LOCK error may be PXC refusing user-level locks.
func isGetLockRefusalCandidate(err error) bool {
	var mysqlErr *drivermysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1105
}

// skipMigrationLockOnPXCRefusal allows trigger cut-over to run without the migration lock on PXC with pxc_strict_mode=ENFORCING.
func skipMigrationLockOnPXCRefusal(err error, pxcStrictMode string, cutOverType base.CutOver) bool {
	return cutOverType == base.CutOverTrigger && isGetLockRefusalCandidate(err) && strings.EqualFold(pxcStrictMode, "ENFORCING")
}
