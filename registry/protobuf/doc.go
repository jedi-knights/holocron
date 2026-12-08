// Package protobuf parses .proto text schemas for the holocron
// schema registry's register-time validity check.
//
// Scope: proto2 and proto3 syntax, structural validation only. The
// parser materializes an AST so a future compatibility checker can
// walk it, but the registry today uses it only to reject malformed
// schemas at Register time.
//
// What the parser recognizes:
//
//   - syntax = "proto2" | "proto3" (defaults to proto2 if absent).
//   - package <ident> (. <ident>)* ;
//   - import [public|weak] "<path>" ;
//   - option <name> = <literal | ident | - number | number> ;
//   - message with:
//     scalar fields, named-type fields, repeated/optional/required
//     labels, nested message, nested enum, map<K,V>, oneof,
//     reserved numeric ranges, reserved field names, message-level
//     options.
//   - enum with values, numeric tags, reserved ranges/names, options.
//   - service with rpc declarations (name, input/output types,
//     stream modifiers); the service body is parsed to validate
//     structure only.
//
// Deliberately NOT supported yet:
//
//   - extensions / extend / group (proto2 corners rarely seen in
//     new schemas).
//   - Sub-message option values: option (my_opt) = { a: 1 }; is
//     rejected as malformed. Simple literal values are accepted.
//   - Custom field options beyond parsing [name = value, ...]
//     through the option list; the parser stores the raw tokens
//     but does not validate names.
//   - Compatibility checking between two schemas. Register-time
//     validity only.
package protobuf
