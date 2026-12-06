// Package mqtt implements the MQTT 5.0 wire protocol (OASIS Standard,
// 2019). It provides frame-level codecs — decoders that read a packet
// off the wire into typed Go structs and encoders that serialise those
// structs back to bytes — without any networking or session logic.
// Higher layers (the slice-2 TCP listener + handler loop) consume this
// package to translate MQTT packets into calls against the broker's
// existing pubsub.Router, queue.Manager, and session.Store.
//
// Slice 1 covers the primitives (variable byte integer, UTF-8 string,
// binary data, property catalogue) plus CONNECT and CONNACK. Later
// slices add PUBLISH/PUBACK, SUBSCRIBE/SUBACK, UNSUBSCRIBE/UNSUBACK,
// DISCONNECT, PINGREQ/PINGRESP, and (at Milestone 4 completion) AUTH.
//
// References — section numbers below refer to the MQTT 5.0 standard:
// https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html.
package mqtt
