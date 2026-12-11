# Authentication

This document covers Holocron's authentication surface — how the broker decides *who* an inbound RPC came from. For **what** that identity may do (per-topic ACLs based on JWT scopes), see [`authorization.md`](authorization.md). For TLS (encryption + cert verification), see [`tls.md`](tls.md).

The three layers compose: TLS protects the wire, auth identifies the caller, authorization gates the action. Most production deployments want all three.

## Trust model

The broker accepts a JWT (JSON Web Token) at handshake, signed with the **operator's Ed25519 private key**. Every connecting client presents its token; the broker verifies the signature against the configured public key and rejects anything that doesn't check out.

The flow:

1. **Operator** generates a long-lived Ed25519 keypair (private key stays with the operator; public key is configured on every broker).
2. **Per user / service**, the operator issues a short-lived JWT (default 24h) signed by the private key, listing the subject, account, and scopes.
3. **Client** presents the JWT at every new connection's handshake.
4. **Broker** verifies the signature, expiry, and denylist. The `Principal` (subject + account + scopes) becomes the connection's identity.

Why JWT specifically? Because it carries claims (subject, account, expiry, scopes) without an additional round-trip to a credential server. Why Ed25519? Because it's the same primitive NATS JetStream uses for NKey-style identities — verification is fast, signatures are small (64 bytes), keys are small (32 bytes), and it's in the Go standard library. No third-party JWT dependency.

## Generating an issuer keypair

OpenSSL produces an Ed25519 keypair in two commands:

```bash
# Private key (kept with the operator; never deployed to brokers)
openssl genpkey -algorithm Ed25519 -out issuer-key.pem

# Public key (deployed to every broker)
openssl pkey -in issuer-key.pem -pubout -out issuer-key.pub.pem
```

The public-key file looks like:

```
-----BEGIN PUBLIC KEY-----
MCowBQYDK2VwAyEA[base64-PKIX-encoded-public-key]
-----END PUBLIC KEY-----
```

The broker's `--auth-issuer-key` flag points at this public-key file.

## Configuring the broker

```bash
holocrond \
  --data-dir /var/lib/holocron \
  --listen 0.0.0.0:9092 \
  --tls-cert /etc/holocron/cert.pem \
  --tls-key /etc/holocron/cert-key.pem \
  --auth-issuer-key /etc/holocron/issuer.pub.pem
```

Or via environment:

```bash
export HOLOCRON_AUTH_ISSUER_KEY=/etc/holocron/issuer.pub.pem
```

The startup banner reports the auth scheme alongside the wire scheme:

```
listening on 0.0.0.0:9092 (wire v1, TLS 1.3, auth=jwt)
```

Once auth is enabled the broker rejects every handshake that doesn't carry a valid JWT. **Existing plaintext or API-key clients will fail with `StatusUnauthorized` after the restart** — this is the intended transition behaviour, not silent downgrade. Issue tokens to your services before flipping the flag.

## Issuing a JWT

A JWT is a base64url-encoded `header.payload.signature` triple. The header declares EdDSA, the payload carries the claims:

| Claim | Source | Purpose |
|---|---|---|
| `sub` | required | Subject — the authenticated identity (e.g. `billing-svc-01`) |
| `exp` | required | Expiry — Unix seconds. The broker rejects tokens with no `exp`. |
| `iat` | optional | Issued-at — Unix seconds. Audit-logged. |
| `nbf` | optional | Not-before — Unix seconds. Useful for staged rollouts. |
| `iss` | optional | Issuer name — operator identifier; audit-logged. |
| `holocron.account` | optional | Tenant the subject belongs to. Inert in v1; carried for forward compatibility with multi-tenancy. |
| `holocron.scopes` | optional | List of `verb:resource` permissions (e.g. `produce:events`). **Enforced** by the broker's authorizer — see [`authorization.md`](authorization.md) for the grammar and worked examples. |

### Issuing with `holocronctl auth issue`

The CLI signs a JWT directly:

```bash
holocronctl auth issue \
  --key issuer-key.pem \
  --subject billing-svc-01 \
  --account default \
  --scope produce:events \
  --scope consume:orders \
  --ttl 24h \
  --output /etc/holocron/billing-svc.jwt
```

`--output` writes the token to a file (mode `0600`); omit it to print to stdout (useful for piping into `kubectl create secret`). `--scope` accepts repeated values. `--issuer` sets the optional `iss` claim — the operator identity that signed.

### Inspecting a token

`holocronctl auth inspect` decodes any JWT (no signature verification — it's a debugging tool). Useful for triaging "why was my client rejected" cases:

```bash
$ holocronctl auth inspect --token "$(cat /etc/holocron/billing-svc.jwt)"
# header
{"alg":"EdDSA","typ":"JWT"}
# claims
{"sub":"billing-svc-01","holocron.account":"default","holocron.scopes":["produce:events"],"iat":1747000000,"exp":1747086400}
# exp:  2026-05-13T12:00:00Z (23h59m48s remaining)
```

Pipe a token in via stdin if you'd rather: `cat token.jwt | holocronctl auth inspect`. Add `--json` for machine-readable output.

### Connecting clients

Subcommands accept `--credential-file` (and the matching `HOLOCRON_CREDENTIAL_FILE` env var) to dial a JWT-protected broker:

```bash
holocronctl topic list --addr broker.example.com:9092 \
  --tls-ca /etc/holocron/ca.pem \
  --credential-file /etc/holocron/billing-svc.jwt
```

`--credential-file` and the legacy `--api-key` are mutually exclusive — supply one or the other. The Go SDK has the matching `holocronnet.WithCredential(sdk.LoadCredentialFile(path))`; see [`integration-go.md`](integration-go.md#authentication).

## Denylist (revocation)

JWT revocation is famously hard — once issued, a signed token is valid until its `exp`. Two mitigations:

1. **Short TTLs.** Default 24h, recommended. Limits the blast radius of a leaked token.
2. **Denylist file.** Optional file listing subjects to reject regardless of token validity. Use it when a credential is compromised.

Denylist file format:

```
# /etc/holocron/auth-denylist.txt
# Compromised tokens; remove entries when the corresponding token's
# original `exp` has passed.
billing-svc-old-deploy
ops-tmp-2026-05-09
```

Blank lines and `#` comments are skipped. Configure with:

```bash
holocrond --auth-denylist /etc/holocron/auth-denylist.txt ...
```

### SIGHUP reload

The broker reloads the denylist file on `SIGHUP`. No restart needed:

```bash
echo "compromised-svc" >> /etc/holocron/auth-denylist.txt
kill -HUP $(pgrep holocrond)
```

The reload is atomic — no in-flight handshake observes a half-loaded set. A reload failure (file unreadable, parse error) keeps the existing entries in place and logs the failure to stderr.

`--auth-denylist` requires a verifier (`--auth-issuer-key` or `--auth-jwks-url`) — a denylist has nothing to attach to without one. It composes with both schemes: each configured verifier consults the same denylist on every Verify, so SIGHUP reload propagates uniformly.

## External OIDC issuers (JWKS mode)

An alternative to running the operator-held Ed25519 issuer: verify RS256 JWTs issued by an external OpenID Connect / OAuth 2.0 authorization server that publishes its signing keys at a JWKS endpoint (RFC 7517). This is how Holocron integrates with [identity-platform-go](https://github.com/jedi-knights/identity-platform-go)'s `auth-server`, Auth0, Keycloak, or Google Identity Platform without the broker having to carry its own issuer.

Enable it by setting three flags together — they are rejected individually:

```bash
holocrond \
  --data-dir /var/lib/holocron \
  --listen 0.0.0.0:9092 \
  --auth-jwks-url https://auth.example.com/.well-known/jwks.json \
  --auth-expected-issuer https://auth.example.com \
  --auth-expected-audience holocron-broker
```

Behavior:

- Fetches the JWKS once at startup; caches each RSA public key by its `kid`.
- `Verify` is cache-only on the hot path. If a token arrives with a `kid` the verifier has not seen, it refreshes the JWKS once, retries, and rejects if still unknown.
- Refreshes are throttled to one every 10s — garbage-`kid` traffic cannot amplify into traffic at the JWKS endpoint, and the gate counts whether the refresh succeeded or failed.
- Only `RS256` is accepted. `alg: none` and the `HS256`-confusion attack are rejected by construction. Every token must carry a `kid`.
- `iss` must equal `--auth-expected-issuer`. `aud` (either a string or an array) must contain `--auth-expected-audience`. Tokens missing `exp` are rejected; expired tokens are rejected (no leeway on the JWKS path yet).
- Scopes are read from the standard RFC-8693 `scope` claim (space-delimited) and projected into `Principal.Scopes`. For authorization to work out of the box, register the broker-targeted client at the issuer with scopes shaped as `verb:resource` (`produce:events`, `consume:orders`) — the same shape the Ed25519 path uses.
- Account (for multi-tenancy): opt in via `--auth-account-claim=<name>`. The verifier reads that JWT claim's string value and projects it onto `Principal.Account`, which the broker's account-scoped enforcement (topic visibility, name namespacing, quotas, caps) reads directly. Claim absent → empty Account (unaccounted caller, as if the flag weren't set). Claim present but not a JSON string → token rejected (issuer-side bug surfaced loudly rather than silently bypassing tenant enforcement). The flag is optional — JWKS deployments that don't want tenant scoping leave it unset and all callers share the empty-account namespace.

JWKS mode is **mutually exclusive** with `--auth-issuer-key`. Pick one issuer, not both.

`--auth-denylist` composes with `--auth-jwks-url` — the JWKS verifier consults the same denylist as the Ed25519 verifier on every Verify, so SIGHUP reload propagates uniformly. The denylist matches on the JWT's `sub` claim regardless of signing scheme.

## Configuration reference

| Flag | Env | Default | Purpose |
|---|---|---|---|
| `--auth-issuer-key` | `HOLOCRON_AUTH_ISSUER_KEY` | — | PEM-encoded PKIX Ed25519 public key. Presence enables JWT-required auth (local issuer). |
| `--auth-jwks-url` | `HOLOCRON_AUTH_JWKS_URL` | — | JWKS endpoint URL. Presence enables RS256 JWT auth against an external OIDC issuer. Mutually exclusive with `--auth-issuer-key`. |
| `--auth-expected-issuer` | `HOLOCRON_AUTH_EXPECTED_ISSUER` | — | Required `iss` claim on JWKS-issued tokens. Required when `--auth-jwks-url` is set. |
| `--auth-expected-audience` | `HOLOCRON_AUTH_EXPECTED_AUDIENCE` | — | Required `aud` claim identifying this broker. Required when `--auth-jwks-url` is set. |
| `--auth-account-claim` | `HOLOCRON_AUTH_ACCOUNT_CLAIM` | — | Name of the JWT claim whose string value becomes `Principal.Account` on JWKS-issued tokens. Empty disables account projection; set it to the issuer's tenant-identifying claim (`tenant`, `org_id`, `accountId`, …) to unlock multi-tenancy for OIDC callers. Requires `--auth-jwks-url`. |
| `--auth-denylist` | `HOLOCRON_AUTH_DENYLIST` | — | Path to a denylist file (one subject per line). Reloaded on `SIGHUP`. Requires `--auth-issuer-key` or `--auth-jwks-url`. |

## Limitations and roadmap

- **No mTLS-CN-as-Principal mapping** — the design includes `--auth-mtls-cn-mapping` so a verified client cert's CN can serve as the Principal without a separate JWT. Carved out to a smaller follow-on PR.
- **Per-account quotas and multi-tenancy — shipped.** The `holocron.account` claim now gates topic visibility, name namespacing (`<account>.*`), per-account produce/fetch quotas, per-account topic + partition caps, and per-account on-disk bytes caps. See [`roadmap.md`](roadmap.md#wave-1--production-readiness-shipped) and the `embed.WithAccount*` options.
- **Ed25519 path still single-key.** Multi-key trust for the local-issuer rollover case is a planned follow-on; the JWKS path already handles rotation through `kid` + lazy refresh.
- **Operator key (Ed25519 path) sits on disk.** A KMS adapter (AWS KMS / Vault Transit) is on the radar — the `Signer` interface is shaped for it — but file-on-disk is the v1 default.
