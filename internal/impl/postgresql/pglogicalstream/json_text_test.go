// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package pglogicalstream

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pgPrinted1e400 is how PostgreSQL prints the jsonb value {"x": 1e400}: a
// numeric is printed without an exponent, so this is a 401-digit integer.
var pgPrinted1e400 = `{"x": 1` + strings.Repeat("0", 400) + `}`

func TestDecodeJSONColumnKeepsPostgresText(t *testing.T) {
	tests := []struct {
		name string
		oid  uint32
		text string
	}{
		{name: "integer above 2^53", oid: pgtype.JSONBOID, text: `{"tweet_id": 1234567890123456789}`},
		{name: "integer near the int64 bound", oid: pgtype.JSONBOID, text: `{"n": -9223372036854775808}`},
		{name: "integer above uint64", oid: pgtype.JSONBOID, text: `{"n": 123456789012345678901234567890}`},
		{name: "long decimal", oid: pgtype.JSONBOID, text: `{"price": 19.990000000000000001}`},
		{name: "decimal with many integer digits", oid: pgtype.JSONBOID, text: `{"big": 123456789012345678901234567890.5}`},
		{name: "beyond the float64 range", oid: pgtype.JSONBOID, text: pgPrinted1e400},
		{name: "json keeps duplicate keys", oid: pgtype.JSONOID, text: `{"b":1,"a":2,"b":3}`},
		{name: "json keeps exponent notation", oid: pgtype.JSONOID, text: `{"x": 1e400, "y": 1.0E-2}`},
		{name: "jsonb key order", oid: pgtype.JSONBOID, text: `{"b": 1, "aa": 2}`},
		{name: "top-level string", oid: pgtype.JSONBOID, text: `"FIRST"`},
		{name: "top-level number", oid: pgtype.JSONBOID, text: `12345678901234567890`},
		{name: "JSON null", oid: pgtype.JSONBOID, text: `null`},
		{name: "unicode and escapes", oid: pgtype.JSONOID, text: `{"s": "caf\u00e9 \"q\" <b>&", "e": "😀"}`},
		{name: "empty object", oid: pgtype.JSONBOID, text: `{}`},
	}
	m := newReplicationTypeMap()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decodeTextColumnData(m, []byte(tt.text), tt.oid, -1)
			require.NoError(t, err)
			assert.Equal(t, json.RawMessage(tt.text), got)
		})
	}
}

func TestDecodeJSONColumnCopiesTheReplicationBuffer(t *testing.T) {
	buf := []byte(`{"a": 1}`)
	got, err := decodeTextColumnData(newReplicationTypeMap(), buf, pgtype.JSONBOID, -1)
	require.NoError(t, err)
	copy(buf, `{"z": 9}`)
	assert.Equal(t, json.RawMessage(`{"a": 1}`), got)
}

func TestDecodeJSONColumnReplacesInvalidUTF8(t *testing.T) {
	// A SQL_ASCII database can hold bytes that are not UTF-8 in a json value.
	got, err := decodeTextColumnData(newReplicationTypeMap(), []byte("{\"s\": \"caf\xe9\"}"), pgtype.JSONOID, -1)
	require.NoError(t, err)
	assert.Equal(t, json.RawMessage("{\"s\": \"caf\uFFFD\"}"), got)

	out, err := json.Marshal(got)
	require.NoError(t, err)
	assert.True(t, utf8.Valid(out))
}

func TestDecodeJSONArrayColumnKeepsElementText(t *testing.T) {
	m := newReplicationTypeMap()
	got, err := decodeTextColumnData(m, []byte(`{"{\"id\": 1234567890123456789}",NULL,"null","[1, 2]"}`), pgtype.JSONBArrayOID, -1)
	require.NoError(t, err)
	assert.Equal(t, []any{
		json.RawMessage(`{"id": 1234567890123456789}`),
		nil,
		json.RawMessage(`null`),
		json.RawMessage(`[1, 2]`),
	}, got)

	got, err = decodeTextColumnData(m, []byte(`{"{\"a\":1}"}`), pgtype.JSONArrayOID, -1)
	require.NoError(t, err)
	assert.Equal(t, []any{json.RawMessage(`{"a":1}`)}, got)
}

// TestJSONRowMarshalsExactly marshals a decoded row the way the input does
// before publishing it, and checks the numbers survive.
func TestJSONRowMarshalsExactly(t *testing.T) {
	rel := &RelationMessage{
		RelationID: 1, Namespace: "public", RelationName: "events",
		Columns: []*RelationMessageColumn{
			{Name: "id", DataType: pgtype.Int8OID, TypeModifier: -1},
			{Name: "payload", DataType: pgtype.JSONBOID, TypeModifier: -1},
			{Name: "tags", DataType: pgtype.JSONBArrayOID, TypeModifier: -1},
			{Name: "missing", DataType: pgtype.JSONBOID, TypeModifier: -1},
		},
	}
	tuple := &TupleData{Columns: []*TupleDataColumn{
		{DataType: TupleDataTypeText, Data: []byte("1")},
		{DataType: TupleDataTypeText, Data: []byte(`{"b": 1, "aa": 2, "price": 19.990000000000000001, "tweet_id": 1234567890123456789}`)},
		{DataType: TupleDataTypeText, Data: []byte(`{"{\"n\": 9007199254740993}",NULL}`)},
		{DataType: 'n'},
	}}
	row, err := decodeTuple(tuple, rel, newReplicationTypeMap(), nil, nil)
	require.NoError(t, err)

	out, err := json.Marshal(row)
	require.NoError(t, err)
	assert.JSONEq(t, `{"id": 1, "missing": null, "payload": {"b": 1, "aa": 2, "price": 19.990000000000000001, "tweet_id": 1234567890123456789}, "tags": [{"n": 9007199254740993}, null]}`, string(out))
	assert.Contains(t, string(out), `"tweet_id":1234567890123456789`)
	assert.Contains(t, string(out), `"price":19.990000000000000001`)
	assert.Contains(t, string(out), `{"b":1,"aa":2,`, "key order as PostgreSQL printed it")
}

// TestJSONRowBeyondFloat64DoesNotFailTheDecode covers the row that used to
// stop the stream: with the float64 tree, decoding it returned an error,
// which ends streamMessages, and the restart read the same record again.
func TestJSONRowBeyondFloat64DoesNotFailTheDecode(t *testing.T) {
	_, err := decodeTextColumnData(pgtype.NewMap(), []byte(pgPrinted1e400), pgtype.JSONBOID, -1)
	require.Error(t, err, "the default pgx codec rejects this value, which is what the fix is for")

	got, err := decodeTextColumnData(newReplicationTypeMap(), []byte(pgPrinted1e400), pgtype.JSONBOID, -1)
	require.NoError(t, err)
	out, err := json.Marshal(map[string]any{"j": got})
	require.NoError(t, err)
	assert.Equal(t, `{"j":{"x":1`+strings.Repeat("0", 400)+`}}`, string(out))
}

func TestUpdateKeepsJSONTextInDataAndBefore(t *testing.T) {
	rel := &RelationMessage{
		RelationID: 7, Namespace: "public", RelationName: "events",
		Columns: []*RelationMessageColumn{
			{Name: "id", DataType: pgtype.Int8OID, TypeModifier: -1},
			{Name: "payload", DataType: pgtype.JSONBOID, TypeModifier: -1},
		},
	}
	relations := map[uint32]*RelationMessage{7: rel}
	msg := &UpdateMessage{
		RelationID:   7,
		OldTupleType: 'O',
		OldTuple: &TupleData{Columns: []*TupleDataColumn{
			{DataType: TupleDataTypeText, Data: []byte("1")},
			{DataType: TupleDataTypeText, Data: []byte(`{"v": 1234567890123456789}`)},
		}},
		NewTuple: &TupleData{Columns: []*TupleDataColumn{
			{DataType: TupleDataTypeText, Data: []byte("1")},
			{DataType: 'u'},
		}},
	}
	got, err := toStreamMessage(msg, relations, newReplicationTypeMap(), nil)
	require.NoError(t, err)
	data := got.Data.(map[string]any)
	before := got.BeforeData.(map[string]any)
	assert.Equal(t, json.RawMessage(`{"v": 1234567890123456789}`), data["payload"], "unchanged TOAST value resolved from the old tuple")
	assert.Equal(t, json.RawMessage(`{"v": 1234567890123456789}`), before["payload"])
}

func TestStructuredJSON(t *testing.T) {
	row := map[string]any{
		"id":      int64(1),
		"payload": json.RawMessage(`{"tweet_id": 1234567890123456789, "price": 19.990000000000000001, "x": 1` + strings.Repeat("0", 400) + `}`),
		"tags":    []any{json.RawMessage(`{"n": 9007199254740993}`), nil},
		"name":    "plain text",
		"nums":    []*int32{nil},
	}
	got, err := StructuredJSON(row)
	require.NoError(t, err)

	g := got.(map[string]any)
	payload := g["payload"].(map[string]any)
	assert.Equal(t, json.Number("1234567890123456789"), payload["tweet_id"])
	assert.Equal(t, json.Number("19.990000000000000001"), payload["price"])
	assert.Equal(t, json.Number("1"+strings.Repeat("0", 400)), payload["x"])
	assert.Equal(t, []any{map[string]any{"n": json.Number("9007199254740993")}, nil}, g["tags"])
	assert.Equal(t, "plain text", g["name"])
	assert.Equal(t, int64(1), g["id"])

	// The input is not modified: on DELETE the same map is the message body
	// and the before metadata.
	assert.IsType(t, json.RawMessage{}, row["payload"])
	assert.IsType(t, json.RawMessage{}, row["tags"].([]any)[0])
}

func TestStructuredJSONLeavesRowsWithoutJSONAlone(t *testing.T) {
	row := map[string]any{"id": int64(1), "arr": []any{"a", nil}}
	got, err := StructuredJSON(row)
	require.NoError(t, err)
	assert.Equal(t, row, got)

	got, err = StructuredJSON(nil)
	require.NoError(t, err)
	assert.Nil(t, got)
}

func TestStructuredJSONRejectsInvalidText(t *testing.T) {
	for _, text := range []string{`{"a": }`, `{"a": 1} {"b": 2}`, ``} {
		row := map[string]any{"j": json.RawMessage(text)}
		got, err := StructuredJSON(row)
		assert.Error(t, err, text)
		assert.Equal(t, row, got, "the row comes back unchanged")
	}
}

// BenchmarkDecodeAndMarshalJSONB decodes a row with a ~1.1 KB jsonb column and
// marshals it, as the input does before publishing, once with the pgx default
// codecs (a float64 tree) and once with the replication type map (the text).
//
//	go test ./internal/impl/postgresql/pglogicalstream/ -run '^$' -bench BenchmarkDecodeAndMarshalJSONB -benchmem -count 5
func BenchmarkDecodeAndMarshalJSONB(b *testing.B) {
	doc := []byte(benchJSONBDocument())
	rel := &RelationMessage{Columns: []*RelationMessageColumn{
		{Name: "id", DataType: pgtype.Int8OID, TypeModifier: -1},
		{Name: "payload", DataType: pgtype.JSONBOID, TypeModifier: -1},
	}}
	tuple := &TupleData{Columns: []*TupleDataColumn{
		{DataType: TupleDataTypeText, Data: []byte("1")},
		{DataType: TupleDataTypeText, Data: doc},
	}}
	for _, bc := range []struct {
		name string
		m    *pgtype.Map
	}{
		{name: "float64_tree", m: pgtype.NewMap()},
		{name: "postgres_text", m: newReplicationTypeMap()},
	} {
		b.Run(bc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(doc)))
			for b.Loop() {
				row, err := decodeTuple(tuple, rel, bc.m, nil, nil)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := json.Marshal(row); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
