// Package avro parses Apache Avro schemas (JSON form) into a typed
// AST and exposes helpers the registry uses to validate incoming
// schemas at register time.
//
// Scope — what this package does:
//
//   - Parse JSON Avro schemas into a typed [Schema] tree covering
//     every Avro type (primitives, record, enum, array, map, union,
//     fixed, named references).
//   - Report structurally invalid schemas at parse time with a
//     specific error so callers can reject them cleanly.
//
// Scope — what this package does NOT do yet:
//
//   - Compatibility checking (backward / forward / full). The Avro
//     spec's resolution rules are deeply subtle — type promotion,
//     union subset/superset, named-type aliases, default-value
//     validation. A half-correct compatibility checker is worse than
//     no checker because callers trust the signal. Compat lands as
//     a follow-on slice once this parser has baked.
//   - Binary encoding/decoding of records. The registry doesn't need
//     wire-format support; producers do, and they can bring any
//     third-party Avro library they prefer.
//
// The parser is pure Go with no external dependencies, keeping the
// registry module's import graph narrow.
package avro
