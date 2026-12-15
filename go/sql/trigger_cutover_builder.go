/*
   Copyright 2025 GitHub Inc.
	 See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package sql

import (
	"fmt"
	"strings"
)

// ObtainUniqueKeyValues extracts the unique key values from a full row image.
func ObtainUniqueKeyValues(tableColumns, uniqueKeyColumns *ColumnList, args []interface{}) []interface{} {
	uniqueKeyArgs := make([]interface{}, 0, uniqueKeyColumns.Len())
	for _, column := range uniqueKeyColumns.Columns() {
		tableOrdinal := tableColumns.Ordinals[column.Name]
		uniqueKeyArgs = append(uniqueKeyArgs, column.convertArg(args[tableOrdinal]))
	}
	return uniqueKeyArgs
}

func buildUniqueKeysNullSafeWhere(uniqueKeyColumns *ColumnList, keys [][]interface{}) (string, []interface{}, error) {
	if uniqueKeyColumns.Len() == 0 {
		return "", nil, fmt.Errorf("no unique key columns given")
	}
	if len(keys) == 0 {
		return "", nil, fmt.Errorf("no unique key values given")
	}
	comparisons := make([]string, uniqueKeyColumns.Len())
	for i, name := range uniqueKeyColumns.Names() {
		comparisons[i] = fmt.Sprintf("%s <=> ?", EscapeName(name))
	}
	template := fmt.Sprintf("(%s)", strings.Join(comparisons, " and "))
	terms := make([]string, len(keys))
	args := make([]interface{}, 0, len(keys)*uniqueKeyColumns.Len())
	for i, key := range keys {
		if len(key) != uniqueKeyColumns.Len() {
			return "", nil, fmt.Errorf("unique key value has %d columns, expected %d", len(key), uniqueKeyColumns.Len())
		}
		terms[i] = template
		args = append(args, key...)
	}
	return strings.Join(terms, " or "), args, nil
}

// BuildTriggerCutOverDeleteQuery deletes the given unique keys from the ghost table.
func BuildTriggerCutOverDeleteQuery(databaseName, ghostTableName string, uniqueKeyColumns *ColumnList, keys [][]interface{}) (string, []interface{}, error) {
	where, args, err := buildUniqueKeysNullSafeWhere(uniqueKeyColumns, keys)
	if err != nil {
		return "", nil, err
	}
	query := fmt.Sprintf("delete /* gh-ost */ from %s.%s where %s",
		EscapeName(databaseName), EscapeName(ghostTableName), where)
	return query, args, nil
}

// BuildTriggerCutOverCopyQuery re-copies the given unique keys from the original table into the ghost table.
func BuildTriggerCutOverCopyQuery(databaseName, originalTableName, ghostTableName string, sharedColumns, mappedSharedColumns []string, uniqueKey string, uniqueKeyColumns *ColumnList, keys [][]interface{}, mysql8 bool) (string, []interface{}, error) {
	if len(sharedColumns) == 0 || len(sharedColumns) != len(mappedSharedColumns) {
		return "", nil, fmt.Errorf("invalid shared columns for trigger cut-over copy")
	}
	where, args, err := buildUniqueKeysNullSafeWhere(uniqueKeyColumns, keys)
	if err != nil {
		return "", nil, err
	}
	lockClause := "lock in share mode"
	if mysql8 {
		lockClause = "for share"
	}
	query := fmt.Sprintf("insert /* gh-ost %s.%s */ ignore into %s.%s (%s) select %s from %s.%s force index (%s) where %s %s",
		EscapeName(databaseName), EscapeName(originalTableName),
		EscapeName(databaseName), EscapeName(ghostTableName), escapeNames(mappedSharedColumns),
		escapeNames(sharedColumns),
		EscapeName(databaseName), EscapeName(originalTableName),
		EscapeName(uniqueKey), where, lockClause)
	return query, args, nil
}

func escapeNames(names []string) string {
	escaped := make([]string, len(names))
	for i, name := range names {
		escaped[i] = EscapeName(name)
	}
	return strings.Join(escaped, ", ")
}

// CutOverTriggers holds the DDL for the triggers used by the trigger cut-over.
type CutOverTriggers struct {
	DeleteName, InsertName, UpdateName string
	Delete, Insert, Update             string
}

// BuildCutOverTriggers builds AFTER DELETE/INSERT/UPDATE triggers that mirror writes on the
// original table into the ghost table.
func BuildCutOverTriggers(databaseName, originalTableName, ghostTableName, namePrefix string, uniqueKeyColumns []string, sharedColumns, mappedSharedColumns []string) (*CutOverTriggers, error) {
	if len(uniqueKeyColumns) == 0 {
		return nil, fmt.Errorf("no unique key columns for cut-over triggers")
	}
	if len(sharedColumns) == 0 || len(sharedColumns) != len(mappedSharedColumns) {
		return nil, fmt.Errorf("invalid shared columns for cut-over triggers")
	}
	db := EscapeName(databaseName)
	original := EscapeName(originalTableName)
	ghost := EscapeName(ghostTableName)

	ghostKeyMatchesOld := make([]string, len(uniqueKeyColumns))
	keyUnchanged := make([]string, len(uniqueKeyColumns))
	for i, name := range uniqueKeyColumns {
		col := EscapeName(name)
		ghostKeyMatchesOld[i] = fmt.Sprintf("%s.%s.%s <=> OLD.%s", db, ghost, col, col)
		keyUnchanged[i] = fmt.Sprintf("OLD.%s <=> NEW.%s", col, col)
	}
	newValues := make([]string, len(sharedColumns))
	for i, name := range sharedColumns {
		newValues[i] = "NEW." + EscapeName(name)
	}
	insertColumns := escapeNames(mappedSharedColumns)
	replaceNew := fmt.Sprintf("replace /* gh-ost */ into %s.%s (%s) values (%s)", db, ghost, insertColumns, strings.Join(newValues, ", "))
	deleteOld := fmt.Sprintf("delete /* gh-ost */ ignore from %s.%s where %s", db, ghost, strings.Join(ghostKeyMatchesOld, " and "))

	t := &CutOverTriggers{
		DeleteName: namePrefix + "_del",
		InsertName: namePrefix + "_ins",
		UpdateName: namePrefix + "_upd",
	}
	t.Delete = fmt.Sprintf("create /* gh-ost */ trigger %s.%s after delete on %s.%s for each row %s",
		db, EscapeName(t.DeleteName), db, original, deleteOld)
	t.Insert = fmt.Sprintf("create /* gh-ost */ trigger %s.%s after insert on %s.%s for each row %s",
		db, EscapeName(t.InsertName), db, original, replaceNew)
	t.Update = fmt.Sprintf("create /* gh-ost */ trigger %s.%s after update on %s.%s for each row begin if not (%s) then %s; end if; %s; end",
		db, EscapeName(t.UpdateName), db, original, strings.Join(keyUnchanged, " and "), deleteOld, replaceNew)
	return t, nil
}
