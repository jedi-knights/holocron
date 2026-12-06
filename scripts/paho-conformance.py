#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "paho-mqtt>=2.0,<3.0",
# ]
# ///
"""
Paho MQTT 5.0 conformance smoke test driven against a live
holocrond listener.

Runs an end-to-end sequence that exercises the MQTT 5.0 features
most likely to regress wire-level (as opposed to logic-level):

  1. SUBSCRIBE at QoS 1 to a filter
  2. PUBLISH with User Property, Response Topic, Correlation Data
  3. Verify every property round-tripped on the delivered PUBLISH
  4. Retained PUBLISH + fresh subscriber + replay check

Exits non-zero on any mismatch; prints which assertion failed.
The broker URL comes from HOLOCRON_MQTT_URL (default
mqtt://127.0.0.1:1883).

The script is intentionally dependency-light: paho-mqtt only.
Callbacks are installed at client construction, before any
connect/subscribe/publish — paho's ordering guarantees are weak,
so racy post-publish callback installation can silently drop the
delivery.
"""

from __future__ import annotations

import os
import sys
import threading
import time
from dataclasses import dataclass, field

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties


MQTT_URL = os.environ.get("HOLOCRON_MQTT_URL", "mqtt://127.0.0.1:1883")
CONNECT_TIMEOUT_S = 5.0
RECEIVE_TIMEOUT_S = 5.0


@dataclass
class ReceivedMessage:
    topic: str
    payload: bytes
    qos: int
    retain: bool
    user_properties: list[tuple[str, str]] = field(default_factory=list)
    response_topic: str | None = None
    correlation_data: bytes | None = None


class Subscriber:
    """A paho client with on_message wired up front and a small
    in-memory queue of received messages. Blocks on the caller's
    expected topic via `wait_for(topic)`."""

    def __init__(self, client_id: str, host: str, port: int) -> None:
        self._received: dict[str, ReceivedMessage] = {}
        self._cond = threading.Condition()
        self._connected = threading.Event()
        self._sub_done = threading.Event()

        c = mqtt.Client(
            client_id=client_id,
            protocol=mqtt.MQTTv5,
            callback_api_version=CallbackAPIVersion.VERSION2,
        )
        c.on_connect = self._on_connect
        c.on_subscribe = self._on_subscribe
        c.on_message = self._on_message
        c.connect(host, port, keepalive=30, clean_start=True)
        c.loop_start()
        if not self._connected.wait(CONNECT_TIMEOUT_S):
            raise SystemExit(f"{client_id}: CONNECT timed out")
        self._c = c
        self._id = client_id

    def subscribe(self, topic: str, qos: int) -> None:
        self._sub_done.clear()
        _, _mid = self._c.subscribe(topic, qos=qos)
        if not self._sub_done.wait(RECEIVE_TIMEOUT_S):
            raise SystemExit(f"{self._id}: SUBSCRIBE {topic} timed out")

    def wait_for(
        self, topic: str, timeout: float = RECEIVE_TIMEOUT_S
    ) -> ReceivedMessage:
        deadline = time.monotonic() + timeout
        with self._cond:
            while topic not in self._received:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise SystemExit(
                        f"{self._id}: no PUBLISH on {topic} within {timeout}s"
                    )
                self._cond.wait(remaining)
            return self._received.pop(topic)

    def close(self) -> None:
        self._c.loop_stop()
        self._c.disconnect()

    def _on_connect(self, _c, _u, _flags, reason_code, _props=None):
        rc = getattr(reason_code, "value", reason_code)
        if rc != 0:
            print(f"{self._id}: CONNACK reason code {reason_code}", file=sys.stderr)
            sys.exit(1)
        self._connected.set()

    def _on_subscribe(self, *_a, **_kw):
        self._sub_done.set()

    def _on_message(self, _c, _u, msg):
        up: list[tuple[str, str]] = []
        resp_topic = None
        corr = None
        if msg.properties is not None:
            up = list(getattr(msg.properties, "UserProperty", None) or [])
            resp_topic = getattr(msg.properties, "ResponseTopic", None)
            corr = getattr(msg.properties, "CorrelationData", None)
        rm = ReceivedMessage(
            topic=msg.topic,
            payload=msg.payload,
            qos=msg.qos,
            retain=msg.retain,
            user_properties=up,
            response_topic=resp_topic,
            correlation_data=corr,
        )
        with self._cond:
            # Overwrite any prior message on the same topic — we
            # only test one round-trip per topic.
            self._received[msg.topic] = rm
            self._cond.notify_all()


class Publisher:
    def __init__(self, client_id: str, host: str, port: int) -> None:
        self._connected = threading.Event()
        c = mqtt.Client(
            client_id=client_id,
            protocol=mqtt.MQTTv5,
            callback_api_version=CallbackAPIVersion.VERSION2,
        )
        c.on_connect = self._on_connect
        c.connect(host, port, keepalive=30, clean_start=True)
        c.loop_start()
        if not self._connected.wait(CONNECT_TIMEOUT_S):
            raise SystemExit(f"{client_id}: CONNECT timed out")
        self._c = c
        self._id = client_id

    def publish(
        self,
        topic: str,
        payload: bytes,
        *,
        qos: int = 0,
        retain: bool = False,
        user_properties: list[tuple[str, str]] | None = None,
        response_topic: str | None = None,
        correlation_data: bytes | None = None,
    ) -> None:
        props = Properties(PacketTypes.PUBLISH)
        if user_properties:
            props.UserProperty = user_properties
        if response_topic is not None:
            props.ResponseTopic = response_topic
        if correlation_data is not None:
            props.CorrelationData = correlation_data
        info = self._c.publish(topic, payload, qos=qos, retain=retain, properties=props)
        info.wait_for_publish(timeout=RECEIVE_TIMEOUT_S)

    def close(self) -> None:
        self._c.loop_stop()
        self._c.disconnect()

    def _on_connect(self, _c, _u, _flags, reason_code, _props=None):
        rc = getattr(reason_code, "value", reason_code)
        if rc != 0:
            print(f"{self._id}: CONNACK reason code {reason_code}", file=sys.stderr)
            sys.exit(1)
        self._connected.set()


def parse_url(url: str) -> tuple[str, int]:
    if not url.startswith("mqtt://"):
        raise SystemExit(f"unsupported scheme in HOLOCRON_MQTT_URL: {url}")
    hostport = url[len("mqtt://") :]
    host, _, port = hostport.partition(":")
    if not port:
        port = "1883"
    return host, int(port)


def assert_eq(label: str, got: object, want: object) -> None:
    if got != want:
        print(f"FAIL {label}: got={got!r} want={want!r}", file=sys.stderr)
        sys.exit(1)


def main() -> None:
    host, port = parse_url(MQTT_URL)
    print(f"paho-conformance: broker={host}:{port}")

    # Case 1 — properties round-trip at QoS 1.
    sub = Subscriber("paho-sub", host, port)
    pub = Publisher("paho-pub", host, port)
    try:
        sub.subscribe("paho/props", qos=1)
        payload = b"hello from paho"
        pub.publish(
            "paho/props",
            payload,
            qos=1,
            user_properties=[("tenant", "default"), ("trace", "abc123")],
            response_topic="paho/reply",
            correlation_data=b"\x01\x02\x03",
        )
        msg = sub.wait_for("paho/props")
        assert_eq("payload", msg.payload, payload)
        assert_eq("qos", msg.qos, 1)
        assert_eq("response_topic", msg.response_topic, "paho/reply")
        assert_eq("correlation_data", msg.correlation_data, b"\x01\x02\x03")
        got_up = sorted(msg.user_properties)
        assert_eq(
            "user_properties", got_up, [("tenant", "default"), ("trace", "abc123")]
        )
        print("case 1: properties round-tripped")
    finally:
        pub.close()
        sub.close()

    # Case 2 — retained PUBLISH visible to a late subscriber.
    retainer = Publisher("paho-retainer", host, port)
    try:
        retainer.publish("paho/retained", b"persisted", qos=0, retain=True)
        # Let the broker settle the retained store before the next
        # client connects.
        time.sleep(0.1)
    finally:
        retainer.close()

    late = Subscriber("paho-late", host, port)
    try:
        late.subscribe("paho/retained", qos=0)
        msg = late.wait_for("paho/retained")
        assert_eq("retained payload", msg.payload, b"persisted")
        assert_eq("retained flag", msg.retain, True)
        print("case 2: retained replay ok")
    finally:
        late.close()

    print("paho-conformance: ok")


if __name__ == "__main__":
    main()
