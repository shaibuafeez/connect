// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package pglogicalstream

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgtype"
)

// keepJSONText is the Unmarshal function of the json and jsonb codecs on the
// replication type map. Decoding into an interface keeps the value as the text
// PostgreSQL sent, as a json.RawMessage, instead of building a tree of
// map[string]any and float64.
//
// A float64 tree changed the data: integers above 2^53 came out as a different
// integer, decimals lost every digit past the 17th, and a number beyond the
// float64 range, which jsonb accepts, failed the decode and stopped the
// stream. The row is marshalled to JSON straight after decoding, and
// json.Marshal writes a json.RawMessage as the same text with insignificant
// whitespace removed, so keeping the text also skips building and walking a
// tree per value.
//
// The source buffer belongs to the replication connection, so the text is
// copied. A database whose encoding is not UTF-8, such as SQL_ASCII, can send
// bytes that are not UTF-8; those become U+FFFD, as they did when the value
// was decoded into Go strings, so the message stays valid UTF-8.
func keepJSONText(src []byte, v any) error {
	p, ok := v.(*any)
	if !ok {
		return json.Unmarshal(src, v)
	}
	*p = jsonText(src)
	return nil
}

// jsonText returns a copy of src as a json.RawMessage, with any bytes that
// are not UTF-8 replaced by U+FFFD.
func jsonText(src []byte) json.RawMessage {
	if utf8.Valid(src) {
		return json.RawMessage(bytes.Clone(src))
	}
	return json.RawMessage(bytes.ToValidUTF8(src, []byte("\uFFFD")))
}

// newReplicationTypeMap returns the pgtype map used to decode pgoutput
// tuples: the pgx defaults, with json, jsonb and their arrays decoding to
// json.RawMessage values.
func newReplicationTypeMap() *pgtype.Map {
	m := pgtype.NewMap()
	jsonType := &pgtype.Type{
		Name:  "json",
		OID:   pgtype.JSONOID,
		Codec: &pgtype.JSONCodec{Marshal: json.Marshal, Unmarshal: keepJSONText},
	}
	jsonbType := &pgtype.Type{
		Name:  "jsonb",
		OID:   pgtype.JSONBOID,
		Codec: &pgtype.JSONBCodec{Marshal: json.Marshal, Unmarshal: keepJSONText},
	}
	m.RegisterType(jsonType)
	m.RegisterType(jsonbType)
	m.RegisterType(&pgtype.Type{Name: "_json", OID: pgtype.JSONArrayOID, Codec: &pgtype.ArrayCodec{ElementType: jsonType}})
	m.RegisterType(&pgtype.Type{Name: "_jsonb", OID: pgtype.JSONBArrayOID, Codec: &pgtype.ArrayCodec{ElementType: jsonbType}})
	return m
}

// StructuredJSON returns row with each json.RawMessage column value, and each
// json.RawMessage element of an array column, decoded into a tree whose
// numbers are json.Number, so they keep every digit. The input row is never
// modified: a copy is made only when a value changes.
//
// The message body marshals the text as is. This is for the structured view
// of a row that Bloblang reads, the `before` metadata, where a mapping such as
// `@before.payload.status` has to see an object rather than bytes.
func StructuredJSON(row any) (any, error) {
	m, ok := row.(map[string]any)
	if !ok {
		return row, nil
	}
	var out map[string]any
	for k, v := range m {
		decoded, changed, err := structuredJSONValue(v)
		if err != nil {
			return row, err
		}
		if !changed {
			continue
		}
		if out == nil {
			out = maps.Clone(m)
		}
		out[k] = decoded
	}
	if out == nil {
		return m, nil
	}
	return out, nil
}

func structuredJSONValue(v any) (any, bool, error) {
	switch val := v.(type) {
	case json.RawMessage:
		decoded, err := decodeJSONExact(val)
		if err != nil {
			return v, false, err
		}
		return decoded, true, nil
	case []any:
		var out []any
		for i, elem := range val {
			decoded, changed, err := structuredJSONValue(elem)
			if err != nil {
				return v, false, err
			}
			if !changed {
				continue
			}
			if out == nil {
				out = make([]any, len(val))
				copy(out, val)
			}
			out[i] = decoded
		}
		if out == nil {
			return v, false, nil
		}
		return out, true, nil
	default:
		return v, false, nil
	}
}

var errTrailingJSON = errors.New("unexpected data after the JSON value")

// decodeJSONExact decodes one JSON value with every number as json.Number.
func decodeJSONExact(src []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(src))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errTrailingJSON
	}
	return v, nil
}
