# Changelog

## 0.154.0 (2026-12-19)

### Features

- **broker:** JWT portal:provision scope middleware for /internal/* (e0ba8d6)

## 0.153.0 (2026-12-19)

### Features

- **broker:** gate handshake on broker_tenants grace/cancel (ADR-0006 §6) (66a3d75)

## 0.152.0 (2026-12-19)

### Features

- **broker:** accept portal subscription-lifecycle events via /internal/subscription_event (d3f364d)

## 0.151.0 (2026-12-19)

### Features

- **broker:** accept externally-owned subscriptions via /internal/provision (c69fcca)

## 0.150.0 (2026-12-19)

### Features

- **broker:** ADR-0018 audit emission at wire-protocol sites (ADR-0006 steps 1-3) (be61829)

## 0.149.1 (2026-12-17)

### Bug Fixes

- **queue:** persist record headers in the queue WAL (1c13cb0)

## 0.149.0 (2026-12-17)

### Features

- **queue:** per-message delivery delay (7ffe021)

## 0.148.0 (2026-12-11)

### Features

- **auth:** token-gate jk-holocron's admin listener (dd97379)

## 0.147.0 (2026-12-11)

### Features

- **deploy:** enable admin inspection API on jk-holocron (02fc0ec)

## 0.146.0 (2026-12-11)

### Features

- **auth:** project a configured JWT claim onto Principal.Account for JWKS tokens (f1ceb9d)

## 0.145.0 (2026-12-11)

### Features

- **auth:** wire denylist into the JWKS verifier (59177b1)

## 0.144.1 (2026-12-11)

### Bug Fixes

- **auth:** retry JWKSVerifier initial fetch to absorb issuer cold start (0cb395f)

## 0.144.0 (2026-12-11)

### Features

- **examples:** oidc-roundtrip end-to-end smoke test (3714ad7)

## 0.143.0 (2026-12-11)

### Features

- **sdk:** CredentialSource interface + oidc.Source for RFC 8707 client_credentials (80552ed)

## 0.142.0 (2026-12-11)

### Features

- **deploy:** fly.toml for single-node jk-holocron (f835401)

## 0.141.0 (2026-12-11)

### Features

- **auth:** wire --auth-jwks-url into holocrond for external OIDC issuers (a5d7adf)

## 0.140.0 (2026-12-11)

### Features

- **auth:** add RS256 JWKS verifier for external OIDC token issuers (f75745e)

## 0.139.0 (2026-12-09)

### Features

- **docker:** put the dashboard in the compose stack, and fix the stack (171881f)

## 0.138.1 (2026-12-09)

### Bug Fixes

- **sdk:** keep the flush pipeline open when the queue drains (2df54e3)

## 0.138.0 (2026-12-09)

### Features

- **cluster:** harden Raft defaults for sustained apply load (4f8a459)
- **broker:** batch N records into one Raft log entry (a1d5f2d)

## 0.137.0 (2026-12-08)

### Features

- **broker:** expose event-bus health in the metrics exposition (1db69b9)

## 0.136.0 (2026-12-08)

### Features

- **broker:** client.activity + group.rebalanced event kinds (992c39c)

## 0.135.0 (2026-12-08)

### Features

- **broker:** /events query filtering (083ad3a)

## 0.134.0 (2026-12-08)

### Features

- **broker:** account-scoped event stream on the inspection API (6335084)

### Bug Fixes

- **broker:** stamp the owning account on every lifecycle event (0501ab1)

## 0.133.0 (2026-12-08)

### Features

- **broker:** --admin-listen daemon flags (e7a11b5)

### Bug Fixes

- **broker:** keep the partition count in the topic detail response (7d6074a)

## 0.132.0 (2026-12-08)

### Features

- **broker:** read-only JSON inspection API (64c1cbf)

## 0.131.0 (2026-12-08)

### Features

- **broker:** per-connection client registry (6ba56eb)

## 0.130.0 (2026-12-08)

### Features

- **sdk:** net.WithClientID dial option (7db10f3)

## 0.129.0 (2026-12-08)

### Features

- **proto:** optional clientID on HandshakeRequest (871f360)

## 0.128.0 (2026-12-08)

### Features

- **broker:** add topic.activity rollup to /events stream (be0908e)
- **broker:** live /events SSE + holocronctl watch (898319b)

## 0.127.0 (2026-12-08)

### Features

- **registry:** Avro named-reference resolution (5a2b643)

## 0.126.0 (2026-12-08)

### Features

- **registry:** Protobuf reserved enforcement across schemas (8b6113f)
- **broker:** expose in-flight-request + open-connection gauges (7d15898)

## 0.126.0 (2026-12-08)

### Features

- **broker:** expose in-flight-request + open-connection gauges (7d15898)

## 0.125.0 (2026-12-08)

### Features

- **registry:** Protobuf compat checker (BACKWARD / FORWARD / FULL) (250f5a1)

## 0.124.0 (2026-12-08)

### Features

- **registry:** Protobuf parser + register-time validation (9b7d9a3)

## 0.123.0 (2026-12-08)

### Features

- **registry:** Avro named-type and field aliases (20c39e8)

## 0.122.0 (2026-12-08)

### Features

- **registry:** Avro compat checker (BACKWARD / FORWARD / FULL) (e6e254a)

## 0.121.0 (2026-12-08)

### Features

- **registry:** Avro schema parser + register-time validation (e104a71)

## 0.120.0 (2026-12-08)

### Features

- **groups:** surface stranded commits on consumer-lag gauge (24803ec)

## 0.119.0 (2026-12-08)

### Features

- **cluster:** surface FSM apply errors — step 1 of repair (dff082e)

## 0.118.0 (2026-12-08)

### Features

- **bench:** reproducible publish pipeline (974c946)

## 0.117.0 (2026-12-08)

### Features

- **jepsen:** disk-fault nemesis + stall-tolerance check (949407b)

## 0.116.0 (2026-12-08)

### Features

- **jepsen:** rolling follower-restart nemesis (2fc7945)

## 0.115.0 (2026-12-08)

### Features

- **jepsen:** majority-partition nemesis (86b13ed)

## 0.114.0 (2026-12-08)

### Features

- **jepsen:** repeated-partition nemesis (15a5f52)

## 0.113.0 (2026-12-08)

### Features

- **jepsen:** minority-partition nemesis (a9ad7a1)

## 0.112.0 (2026-12-08)

### Features

- **jepsen:** follower-crash nemesis (5614fd2)

## 0.111.0 (2026-12-08)

### Features

- **jepsen:** leader-crash fault-injection test + plan (7e42c79)

## 0.110.0 (2026-12-08)

### Features

- **metrics:** per-RPC duration histograms + p95 latency alerts (bb1a640)

## 0.109.0 (2026-12-08)

### Features

- **metrics:** holocron_consumer_lag gauge + lag alert (a7279ae)

## 0.108.0 (2026-12-07)

### Features

- **metrics:** per-reason produce/fetch error counters + alerts (60921f9)

## 0.107.0 (2026-12-07)

### Features

- **grafana:** ship holocron-alerts Prometheus rules (10bf592)

## 0.106.0 (2026-12-07)

### Features

- **holocrond:** --metrics-listen flag exposes /metrics on standalone daemons (f79bf2c)

## 0.105.0 (2026-12-07)

### Features

- **grafana:** ship holocron-overview dashboard (af50888)

## 0.105.0 (2026-12-07)

### Features

- **grafana:** ship holocron-overview dashboard (af50888)

## 0.104.0 (2026-12-06)

### Features

- **broker/mqtt:** reject enhanced-auth CONNECTs with BadAuthenticationMethod — slice 49 of M4 (#175) (a241f0f)

## 0.103.0 (2026-12-06)

### Features

- **mqtt,ci,pubsub:** Paho MQTT 5.0 conformance gate + retained-replay fix — slice 48 of M4 (#174) (149d6d4)

## 0.102.0 (2026-12-06)

### Features

- **embed,holocrond,ci:** MQTT-over-WebSocket daemon wiring — slice 47 of M4 (#173) (74c35ed)

## 0.101.0 (2026-12-06)

### Features

- **broker/mqtt:** WebSocket listener for MQTT-over-WS — slice 46 of M4 (#172) (bbe2019)

## 0.100.0 (2026-12-06)

### Features

- **broker/mqtt:** $SYS/broker/bytes/{received,sent} observability — slice 44 of M4 (#170) (d74abad)

## 0.99.0 (2026-12-06)

### Features

- **broker/mqtt:** $SYS/broker/retained/count observability — slice 43 of M4 (#168) (b6fdb79)

## 0.98.0 (2026-12-06)

### Features

- **broker/mqtt:** $SYS/broker/subscriptions/count observability — slice 42 of M4 (#167) (302c32f)

## 0.97.0 (2026-12-06)

### Features

- **broker/mqtt:** $SYS/broker/messages/sent observability — slice 41 of M4 (#166) (7104daa)

## 0.96.0 (2026-12-06)

### Features

- **broker/mqtt:** $SYS/broker/messages/received observability — slice 40 of M4 (#165) (1038df1)

## 0.95.0 (2026-12-06)

### Features

- **broker/mqtt:** $SYS/broker/clients/maximum observability — slice 39 of M4 (#164) (c3ee400)

## 0.94.0 (2026-12-06)

### Features

- **broker/mqtt:** $SYS/broker/clients/total observability — slice 38 of M4 (#163) (ae9641d)

## 0.93.0 (2026-12-06)

### Features

- **broker/mqtt:** $SYS/broker/uptime observability — slice 37 of M4 (#162) (8e8fd3f)

## 0.92.0 (2026-12-06)

### Features

- **broker/mqtt:** $SYS/broker/clients/connected observability — slice 36 of M4 (#161) (2c87030)

## 0.91.0 (2026-12-06)

### Features

- **broker/mqtt:** $SYS/broker/version observability — slice 35 of M4 (#160) (d76de26)

## 0.90.0 (2026-12-06)

### Features

- **holocrond,embed:** --mqtt-credentials-file flag — slice 34 of M4 (#159) (19e4a92)

## 0.89.0 (2026-12-06)

### Features

- **broker/mqtt,embed:** CONNECT UserName/Password auth hook — slice 33 of M4 (#158) (eeed83c)

## 0.88.0 (2026-12-06)

### Features

- **broker/mqtt:** decrement Message Expiry on delivery — slice 32 of M4 (#157) (91aea48)

## 0.87.0 (2026-12-06)

### Features

- **broker/pubsub,mqtt:** User Property pass-through on PUBLISH — slice 31 of M4 (#156) (46c9b2a)

## 0.86.0 (2026-12-06)

### Features

- **broker/pubsub,mqtt:** req/reply PUBLISH properties — slice 30 of M4 (#155) (c02c95e)

## 0.85.0 (2026-12-06)

### Features

- **broker/pubsub,mqtt:** Payload Format Indicator pass-through — slice 29 of M4 (#154) (e53e5a6)

## 0.84.0 (2026-12-06)

### Features

- **broker/pubsub,mqtt:** Message Expiry Interval — slice 28 of M4 (#153) (978cb17)

## 0.83.0 (2026-12-06)

### Features

- **broker/mqtt:** Session Expiry on DISCONNECT — slice 27 of M4 (#152) (41a7e32)

## 0.82.0 (2026-12-06)

### Features

- **broker/mqtt:** server-initiated DISCONNECT with reason codes — slice 26 of M4 (#151) (7a4b6b2)

## 0.81.0 (2026-12-06)

### Features

- **broker/mqtt:** Will Delay Interval — slice 25 of M4 (#150) (22452bf)

## 0.80.0 (2026-12-06)

### Features

- **broker/pubsub,mqtt:** NoLocal + RetainAsPublished — slice 24 of M4 (#149) (0c928ad)

## 0.79.0 (2026-12-06)

### Features

- **broker/mqtt:** SUBSCRIBE RetainHandling=1 — slice 22 of M4 (#147) (1dfbabe)

## 0.78.0 (2026-12-06)

### Features

- **broker/mqtt:** SUBSCRIBE RetainHandling=2 — slice 21 of M4 (#146) (659aa51)

## 0.77.0 (2026-12-06)

### Features

- **broker/mqtt:** Receive Maximum — slice 20 of M4 (#145) (4ea3cd6)

## 0.76.0 (2026-12-06)

### Features

- **broker/mqtt:** maximum packet size — slice 19 of M4 (#144) (bdad355)

## 0.75.0 (2026-12-06)

### Features

- **broker/mqtt:** advertise CONNACK capabilities — slice 18 of M4 (#143) (1ec1b53)

## 0.74.0 (2026-12-06)

### Features

- **broker/mqtt:** subscription identifier echo — slice 17 of M4 (#142) (92b8a49)

## 0.73.0 (2026-12-06)

### Features

- **broker/mqtt:** DISCONNECT reason codes — slice 16 of M4 (#141) (a5f448a)

## 0.72.0 (2026-12-06)

### Features

- **broker/mqtt:** topic alias (outbound) — slice 15 of M4 (#140) (50b42a5)

## 0.71.0 (2026-12-06)

### Features

- **broker/mqtt:** topic alias (inbound) — slice 14 of M4 (#139) (2b15eb0)

## 0.70.0 (2026-12-06)

### Features

- **broker/mqtt:** session takeover — slice 13 of M4 (#138) (099b283)

## 0.69.0 (2026-12-06)

### Features

- **broker/mqtt:** keep-alive timeout enforcement — slice 12 of M4 (#137) (d20b997)

## 0.68.0 (2026-12-06)

### Features

- **broker/mqtt:** server-assigned ClientID — slice 11 of M4 (#136) (2111db1)

## 0.67.0 (2026-12-06)

### Features

- **broker/mqtt:** Will Message delivery — slice 10 of M4 (#135) (dd1da3a)

## 0.66.0 (2026-12-06)

### Features

- **broker/mqtt,embed,holocrond:** TLS for the MQTT listener — slice 9 of M4 (#134) (ffbe547)

## 0.65.0 (2026-12-06)

### Features

- **broker/mqtt:** QoS 2 accepted + downgraded per ADR-0002 — slice 8 of M4 (#133) (0f7b170)

## 0.64.0 (2026-12-06)

### Features

- **broker/pubsub,mqtt:** shared subscriptions — slice 7 of M4 (#132) (5b8c4a8)

## 0.63.0 (2026-12-06)

### Features

- **broker/embed,holocrond:** wire MQTT listener into embed + daemon — slice 6 of M4 (#131) (6009236)

## 0.62.0 (2026-12-06)

### Features

- **broker/mqtt:** QoS 1 inflight survives disconnect — slice 5 of M4 (#130) (25b2b58)

## 0.61.0 (2026-12-06)

### Features

- **broker/mqtt:** QoS 1 PUBLISH + PUBACK — slice 4 of M4 (#129) (81cada8)

## 0.60.0 (2026-12-06)

### Features

- **broker/mqtt:** PUBLISH + SUBSCRIBE at QoS 0 — slice 3 of M4 (#128) (00aa167)

## 0.59.0 (2026-12-06)

### Features

- **broker/mqtt:** TCP listener + CONNECT/CONNACK handshake — slice 2 of M4 (#127) (fc70fd3)

## 0.58.0 (2026-12-06)

### Features

- **broker/mqtt:** wire codec foundation — slice 1 of M4 (#126) (e1e0aae)

## 0.57.0 (2026-12-06)

### Features

- **pubsub,sdk,cli:** retained publish end-to-end — slice 6 of M3 (#125) (15000f8)

## 0.56.0 (2026-12-06)

### Features

- **broker/session,embed:** persistence + expiry sweeper — slice 5 of M3 (#124) (4f8860f)

## 0.55.0 (2026-12-06)

### Features

- **broker/queue,proto,sdk:** credit flow for queue consume — slice 4 of M3 (#123) (aaea44d)

## 0.54.0 (2026-12-06)

### Features

- **broker/pubsub:** QoS 1 via session-promoted durable buffers — slice 3 of M3 (#122) (83ebc13)

## 0.53.0 (2026-12-06)

### Features

- **broker/pubsub:** retained messages — slice 2 of M3 (#121) (a1b618e)

## 0.52.0 (2026-12-06)

### Features

- **broker/session:** ClientID-keyed session primitive — slice 1 of M3 (#120) (2d54476)

## 0.51.0 (2026-12-06)

### Features

- **cli,pubsub:** holocronctl pubsub tree — slice 6 of M2 (#119) (5a029bb)

## 0.50.0 (2026-12-06)

### Features

- **sdk,inproc:** PubSubSubscriber + PubSubPublish — slice 5 of M2 (#118) (acb379d)

## 0.49.0 (2026-12-06)

### Features

- **broker/pubsub,proto:** server dispatch + long-poll Subscribe + drop metric — slice 4 of M2 (#117) (5decc0c)

## 0.48.0 (2026-12-06)

### Features

- **proto:** wire v12 pub/sub opcodes — slice 3 of M2 (#116) (1ab684a)

## 0.47.0 (2026-12-06)

### Features

- **embed,queue:** cross-model namespace guard — slice 2 of M2 (#115) (1429972)

## 0.46.0 (2026-12-06)

### Features

- **broker/pubsub:** subject-tree router with MQTT-style wildcards — slice 1 of M2 (#114) (c2b6b85)

## 0.45.0 (2026-12-06)

### Features

- **cli:** holocronctl queue create (c730def)

## 0.44.0 (2026-12-06)

### Features

- **queue:** SDK QueueClient + server dispatch — slice 6 of M1 (#112) (ce7b33f)

## 0.43.0 (2026-12-06)

### Features

- **proto:** wire v12 adds queue opcodes; handshake accepts v11..v12 (#111) (e536d74)
- **broker/queue:** durable WAL + recovery — slice 4 of M1 (#110) (a77fbfe)

## 0.43.0 (2026-12-06)

### Features

- **broker/queue:** durable WAL + recovery — slice 4 of M1 (#110) (a77fbfe)

## 0.42.0 (2026-12-06)

### Features

- **broker/queue:** dead-letter queue after max delivery count — slice 3 of M1 (#109) (facf6ae)

## 0.41.0 (2026-12-06)

### Features

- **broker/queue:** visibility timeout + Sweep redelivery — slice 2 of M1 (#107) (60a7a8f)

## 0.40.0 (2026-12-06)

### Features

- **broker/queue:** in-memory queue overlay — slice 1 of M1 (#105) (bbac61d)

## 0.39.8 (2026-12-06)

### Performance Improvements

- **sdk/net:** pool pendingCall and its result channel (#100) (caea0a4)

## 0.39.7 (2026-12-06)

### Performance Improvements

- **proto:** zero-copy decodeBytes slices into wire buffer (#102) (13a6ee4)
- **broker/server:** dispatch non-long-poll ops inline on reader loop (#101) (8151ce5)
- **sdk:** pool Poll's intermediate PolledRecord buffer (#99) (719f14b)

## 0.39.7 (2026-12-06)

### Performance Improvements

- **sdk:** pool Poll's intermediate PolledRecord buffer (#99) (719f14b)

## 0.39.6 (2026-12-06)

### Performance Improvements

- **proto:** pre-size FetchResponse encode buffers (cad9d38)

## 0.39.5 (2026-12-06)

### Bug Fixes

- **cluster:** bump WaitForLeader timeout in audit tests to 5s (f61745b)

## 0.39.4 (2026-12-05)

### Bug Fixes

- **ci:** bump go-semantic-release to v0.11.4 (e41dfa1)

## 0.39.2 (2026-12-05)

### Bug Fixes

- **sdk:** robust test for batcher flush serialization (e46f8dc)

## 0.39.1 (2026-12-05)

### Performance Improvements

- **sdk:** O(1) dequeue in batcher via head-index deque (8dd4e5b)

## 0.39.0 (2026-12-05)

### Features

- **cli:** holocronctl mirror status (bdbe10c)

## 0.38.0 (2026-12-05)

### Features

- **connect:** per-task sink publish-progress metric (40fe3b4)

## 0.37.0 (2026-12-05)

### Features

- **cli:** holocronctl mirror push (3450e6b)

## 0.36.0 (2026-12-05)

### Features

- **connect:** mirror sink — push side of the mirror topology (a4a1e6b)

## 0.35.0 (2026-12-05)

### Features

- **connect:** TLSConfig on SourceConfig + end-to-end TLS/auth test (9a8c334)

## 0.34.0 (2026-12-05)

### Features

- **connect:** per-partition mirror lag metric (cd131a9)

## 0.33.0 (2026-12-05)

### Features

- **cli:** holocronctl mirror start (ab0ba3e)

## 0.32.0 (2026-12-05)

### Features

- **connect:** cross-cluster mirror source (f15044c)

## 0.31.0 (2026-12-05)

### Features

- **sdk/net:** consumer subscribePump shares the rpc connection (10b46ec)

## 0.30.0 (2026-12-04)

### Features

- **broker:** concurrent request handling per connection (75c7b3e)

## 0.29.0 (2026-12-04)

### Features

- **sdk:** batcher pipelines up to WithMaxInFlight batches (6db110b)

## 0.28.0 (2026-12-04)

### Features

- **sdk/net:** pipelined conn.call demuxed by reqID (9c1ddd1)

## 0.27.0 (2026-12-04)

### Features

- **proto:** wire v11 — 4-byte reqID on every frame (14eb3ce)

## 0.26.0 (2026-12-04)

### Features

- **sdk:** serialize flush goroutine per batcher; close 100 KiB gap (cb99ac4)

## 0.25.0 (2026-12-04)

### Features

- **sdk:** Producer.Close drains in-flight flush goroutines (04d4067)

## 0.24.0 (2026-12-04)

### Features

- **sdk:** cache partition count in Producer; close linger gap vs Redpanda (42c6b08)

## 0.23.0 (2026-12-04)

### Features

- **cluster:** FSM fires AppendNotify after applyAppend (8eda574)

## 0.22.0 (2026-12-04)

### Features

- **broker:** notification-driven long-poll Fetch (b587d54)

## 0.21.0 (2026-12-04)

### Features

- **bench:** end-to-end latency harness across all three brokers (b6210fd)

## 0.20.0 (2026-12-04)

### Features

- **bench:** port percentile latency harness to NATS and Redpanda (ed94dca)

## 0.19.0 (2026-12-04)

### Features

- **bench:** percentile-latency harness (5563674)

## 0.18.0 (2026-12-04)

### Features

- **bench:** comparative suite vs Redpanda + three-way summary (02310b8)

## 0.17.0 (2026-12-04)

### Features

- **bench:** comparative suite vs NATS JetStream (first snapshot) (1534eea)

## 0.16.0 (2026-12-04)

### Features

- **bench:** fetch + consumer-group scenarios (26c62a8)

## 0.15.0 (2026-12-04)

### Features

- **bench:** produce throughput + latency scenarios (3f76288)

## 0.14.0 (2026-12-04)

### Features

- **object:** live Watch via long-lived subscribe (b7384bf)

## 0.13.0 (2026-12-04)

### Features

- **proto:** wire v1 conformance fixtures + SDK test guide (abafcf7)

## 0.12.0 (2026-12-04)

### Features

- **proto:** wire v1 spec — stable contract for non-Go SDKs (d4ccf86)

## 0.11.0 (2026-12-04)

### Features

- **object:** bucket API with chunked Put/Get/Delete over sdk.Transport (461d478)

## 0.10.0 (2026-12-04)

### Features

- **sdk:** Fetch primitive on the Transport interface (5bf2313)

## 0.9.0 (2026-12-04)

### Features

- **kv:** network-accessible bucket Manager (7fcd3eb)

## 0.8.0 (2026-12-04)

### Features

- **sdk:** CreateTopic on the Transport interface (with Compacted) (7910c14)

## 0.7.0 (2026-12-04)

### Features

- **kv:** live Watch via long-lived subscribe (8e192b7)

## 0.6.1 (2026-12-04)

### Bug Fixes

- **broker:** advance subscribe cursor past compaction offset gaps (d503eca)

## 0.6.0 (2026-12-04)

### Features

- **kv:** bucket API with Put/Get/Delete over a compacted topic (2fffc68)

## 0.5.0 (2026-12-04)

### Features

- **topic:** per-topic compaction policy (9556f6b)

## 0.4.0 (2026-12-04)

### Features

- **server:** per-account retention-bytes cap at the sweeper (8b5d24a)

## 0.3.0 (2026-12-04)

### Features

- **ci:** workflow_dispatch escape hatches on release and goreleaser (6886eeb)

### Bug Fixes

- **ci:** drop [skip ci] from release commit so goreleaser fires (a9bee6f)

## 0.2.1 (2026-12-04)

### Bug Fixes

- **ci:** wire CHANGELOG + VERSION into semantic-release push-back (15220ab)
