/*
   Copyright 2025 GitHub Inc.
	 See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package logic

import (
	"errors"
	"strings"
	"testing"

	"github.com/github/gh-ost/go/base"
	drivermysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestTriggerCutOverStateRecordDedup(t *testing.T) {
	st := newTriggerCutOverState()
	st.record([][]interface{}{{1, "a"}, {2, "b"}})
	st.record([][]interface{}{{1, "a"}, {3, []byte("c")}})
	require.Equal(t, [][]interface{}{{1, "a"}, {2, "b"}, {3, []byte("c")}}, st.snapshot())
}

func TestTriggerCutOverStateMarkers(t *testing.T) {
	st := newTriggerCutOverState()
	st.setExpected("StopWriteEvents:2")
	st.onMarker(StopWriteEvents, "StopWriteEvents:1")
	require.False(t, st.isRecording(), "stale marker must be ignored")
	require.Len(t, st.stopped, 0)

	st.onMarker(StopWriteEvents, "StopWriteEvents:2")
	require.True(t, st.isRecording())
	require.Equal(t, "StopWriteEvents:2", (<-st.stopped).state)

	st.record([][]interface{}{{5}})
	st.setExpected("AllEventsUpToTriggersProcessed:3")
	st.onMarker(AllEventsUpToTriggersProcessed, "AllEventsUpToTriggersProcessed:3")
	marker := <-st.triggersActive
	require.Equal(t, [][]interface{}{{5}}, marker.keys)
	require.True(t, st.isRecording())
}

func TestTriggerCutOverStateFailedAttemptKeepsKeys(t *testing.T) {
	st := newTriggerCutOverState()
	st.setExpected("StopWriteEvents:1")
	st.onMarker(StopWriteEvents, "StopWriteEvents:1")
	st.record([][]interface{}{{1}})
	st.stopRecording()
	require.False(t, st.isRecording())
	require.Equal(t, [][]interface{}{{1}}, st.snapshot(), "keys from a failed attempt must survive until a successful swap")

	st.onMarker(StopWriteEvents, "StopWriteEvents:1")
	require.False(t, st.isRecording(), "marker of a finished attempt must not restart recording")

	st.clear()
	require.Empty(t, st.snapshot())
}

func TestTriggerCutOverStateNilIsNotRecording(t *testing.T) {
	var st *triggerCutOverState
	require.False(t, st.isRecording())
}

func TestSendOverwritingOldest(t *testing.T) {
	ch := make(chan *triggerCutOverMarker, 1)
	sendOverwritingOldest(ch, &triggerCutOverMarker{state: "old"})
	sendOverwritingOldest(ch, &triggerCutOverMarker{state: "new"})
	require.Equal(t, "new", (<-ch).state)
}

func TestSkipMigrationLockOnPXCRefusal(t *testing.T) {
	refused := &drivermysql.MySQLError{Number: 1105, Message: "Percona-XtraDB-Cluster prohibits use of GET_LOCK with pxc_strict_mode = ENFORCING"}
	wrapped := errors.Join(errors.New("context"), refused)
	other := &drivermysql.MySQLError{Number: 1045, Message: "Access denied"}

	require.True(t, skipMigrationLockOnPXCRefusal(refused, "ENFORCING", base.CutOverTrigger))
	require.True(t, skipMigrationLockOnPXCRefusal(wrapped, "enforcing", base.CutOverTrigger))
	require.False(t, skipMigrationLockOnPXCRefusal(refused, "ENFORCING", base.CutOverAtomic))
	require.False(t, skipMigrationLockOnPXCRefusal(refused, "PERMISSIVE", base.CutOverTrigger))
	require.False(t, skipMigrationLockOnPXCRefusal(refused, "", base.CutOverTrigger))
	require.False(t, skipMigrationLockOnPXCRefusal(other, "ENFORCING", base.CutOverTrigger))
	require.False(t, skipMigrationLockOnPXCRefusal(errors.New("network"), "ENFORCING", base.CutOverTrigger))
}

func TestCutOverTriggerNamePrefix(t *testing.T) {
	ctx := base.NewMigrationContext()
	ctx.DatabaseName = "my-db"
	ctx.OriginalTableName = "tbl"
	apl := NewApplier(ctx)
	require.Equal(t, "ghost_my_db_tbl", apl.cutOverTriggerNamePrefix())

	ctx.OriginalTableName = strings.Repeat("t", 64)
	prefix := apl.cutOverTriggerNamePrefix()
	require.LessOrEqual(t, len(prefix+"_ins"), 64)
	require.True(t, strings.HasPrefix(prefix, "ghost_"))
	require.NotEqual(t, prefix, func() string { ctx.OriginalTableName = strings.Repeat("u", 64); return apl.cutOverTriggerNamePrefix() }())
}
