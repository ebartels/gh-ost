/*
   Copyright 2025 GitHub Inc.
	 See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package sql

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBuildCutOverTriggers(t *testing.T) {
	triggers, err := BuildCutOverTriggers("mydb", "tbl", "_tbl_gho", "ghost_mydb_tbl", []string{"id"}, []string{"id", "name"}, []string{"id", "full_name"})
	require.NoError(t, err)
	require.Equal(t, "ghost_mydb_tbl_del", triggers.DeleteName)
	require.Equal(t, "create /* gh-ost */ trigger mydb.ghost_mydb_tbl_del after delete on mydb.tbl for each row delete /* gh-ost */ ignore from mydb._tbl_gho where mydb._tbl_gho.id <=> OLD.id",
		normalizeQuery(triggers.Delete))
	require.Equal(t, "create /* gh-ost */ trigger mydb.ghost_mydb_tbl_ins after insert on mydb.tbl for each row replace /* gh-ost */ into mydb._tbl_gho (id, full_name) values (NEW.id, NEW.name)",
		normalizeQuery(triggers.Insert))
	require.Equal(t, "create /* gh-ost */ trigger mydb.ghost_mydb_tbl_upd after update on mydb.tbl for each row begin if not (OLD.id <=> NEW.id) then delete /* gh-ost */ ignore from mydb._tbl_gho where mydb._tbl_gho.id <=> OLD.id; end if; replace /* gh-ost */ into mydb._tbl_gho (id, full_name) values (NEW.id, NEW.name); end",
		normalizeQuery(triggers.Update))
}

func TestBuildCutOverTriggersCompositeKey(t *testing.T) {
	triggers, err := BuildCutOverTriggers("mydb", "tbl", "_tbl_gho", "p", []string{"a", "b"}, []string{"a", "b", "c"}, []string{"a", "b", "c"})
	require.NoError(t, err)
	require.Contains(t, normalizeQuery(triggers.Update), "if not (OLD.a <=> NEW.a and OLD.b <=> NEW.b)")
	require.Contains(t, normalizeQuery(triggers.Delete), "where mydb._tbl_gho.a <=> OLD.a and mydb._tbl_gho.b <=> OLD.b")
}

func TestBuildCutOverTriggersErrors(t *testing.T) {
	_, err := BuildCutOverTriggers("mydb", "tbl", "_tbl_gho", "p", nil, []string{"a"}, []string{"a"})
	require.Error(t, err)
	_, err = BuildCutOverTriggers("mydb", "tbl", "_tbl_gho", "p", []string{"a"}, []string{"a", "b"}, []string{"a"})
	require.Error(t, err)
}

func TestBuildTriggerCutOverDeleteQuery(t *testing.T) {
	keys := [][]interface{}{{1, "x"}, {2, nil}}
	query, args, err := BuildTriggerCutOverDeleteQuery("mydb", "_tbl_gho", NewColumnList([]string{"a", "b"}), keys)
	require.NoError(t, err)
	require.Equal(t, "delete /* gh-ost */ from mydb._tbl_gho where (a <=> ? and b <=> ?) or (a <=> ? and b <=> ?)", normalizeQuery(query))
	require.Equal(t, []interface{}{1, "x", 2, nil}, args)

	_, _, err = BuildTriggerCutOverDeleteQuery("mydb", "_tbl_gho", NewColumnList([]string{"a", "b"}), nil)
	require.Error(t, err)
	_, _, err = BuildTriggerCutOverDeleteQuery("mydb", "_tbl_gho", NewColumnList([]string{"a", "b"}), [][]interface{}{{1}})
	require.Error(t, err)
}

func TestBuildTriggerCutOverCopyQuery(t *testing.T) {
	keys := [][]interface{}{{7}}
	query, args, err := BuildTriggerCutOverCopyQuery("mydb", "tbl", "_tbl_gho", []string{"id", "name"}, []string{"id", "full_name"}, "PRIMARY", NewColumnList([]string{"id"}), keys, true)
	require.NoError(t, err)
	require.Equal(t, "insert /* gh-ost mydb.tbl */ ignore into mydb._tbl_gho (id, full_name) select id, name from mydb.tbl force index (PRIMARY) where (id <=> ?) for share", normalizeQuery(query))
	require.Equal(t, []interface{}{7}, args)

	query, _, err = BuildTriggerCutOverCopyQuery("mydb", "tbl", "_tbl_gho", []string{"id"}, []string{"id"}, "PRIMARY", NewColumnList([]string{"id"}), keys, false)
	require.NoError(t, err)
	require.Contains(t, normalizeQuery(query), "lock in share mode")
}

func TestObtainUniqueKeyValues(t *testing.T) {
	tableColumns := NewColumnList([]string{"name", "id", "other"})
	values := ObtainUniqueKeyValues(tableColumns, NewColumnList([]string{"id"}), []interface{}{"n", 3, "o"})
	require.Equal(t, []interface{}{3}, values)
}
