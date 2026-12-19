// Command holocrond is the holocron broker daemon.
//
// Stage 5 keeps the Stage 3 disk + network defaults and adds optional
// Raft-replicated cluster mode behind --cluster. In cluster mode produce
// and topic-create operations replicate across N nodes via hashicorp/raft;
// followers redirect SDK clients to the leader's wire port.
package main

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jedi-knights/go-logging/pkg/logging"
	"github.com/jedi-knights/holocron/broker/embed"
	"github.com/jedi-knights/holocron/broker/internal/audit"
	"github.com/jedi-knights/holocron/broker/internal/auth"
	"github.com/jedi-knights/holocron/broker/internal/portalauth"
	"github.com/jedi-knights/holocron/broker/internal/provisioning"
	"github.com/jedi-knights/holocron/broker/internal/subscriptionevent"
	"github.com/jedi-knights/holocron/broker/internal/tenantstatus"
	"github.com/jedi-knights/holocron/broker/internal/tlsconfig"
)

const stage = "5 (cluster)"

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "holocrond:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("holocrond", flag.ContinueOnError)
	dataDir := fs.String("data-dir", envOrDefault("HOLOCRON_DATA_DIR", "/var/lib/holocron"), "directory for persistent broker state")
	listen := fs.String("listen", envOrDefault("HOLOCRON_LISTEN", ":9092"), "TCP address to listen on (empty disables the listener)")
	retention := fs.Duration("retention", 0, "delete sealed segments older than this; 0 disables time retention")
	retentionBytes := fs.Int64("retention-bytes", 0, "delete oldest sealed segments while a partition exceeds this size; 0 disables size retention")
	memory := fs.Bool("memory", false, "use the in-memory store instead of disk (testing only)")
	clusterMode := fs.Bool("cluster", false, "enable Raft-replicated cluster mode")
	nodeID := fs.String("node-id", envOrDefault("HOLOCRON_NODE_ID", ""), "this node's ID (cluster mode)")
	raftBind := fs.String("raft-listen", envOrDefault("HOLOCRON_RAFT_LISTEN", ":9192"), "Raft RPC bind address (cluster mode)")
	peers := fs.String("peers", envOrDefault("HOLOCRON_PEERS", ""), "cluster membership as id=raft-addr=wire-addr,id=...,id=... (cluster mode)")
	bootstrap := fs.Bool("bootstrap", false, "bootstrap the cluster as the first node (cluster mode)")
	tlsCert := fs.String("tls-cert", envOrDefault("HOLOCRON_TLS_CERT", ""), "PEM cert chain for the wire listener (presence enables TLS)")
	tlsKey := fs.String("tls-key", envOrDefault("HOLOCRON_TLS_KEY", ""), "PEM private key matching --tls-cert")
	tlsClientCA := fs.String("tls-client-ca", envOrDefault("HOLOCRON_TLS_CLIENT_CA", ""), "PEM CA bundle for client-cert verification (optional mTLS unless --tls-require-client-cert)")
	tlsRequireClient := fs.Bool("tls-require-client-cert", boolEnvOrDefault("HOLOCRON_TLS_REQUIRE_CLIENT_CERT", false), "reject clients that do not present a cert verified by --tls-client-ca")
	tlsMinVer := fs.String("tls-min-version", envOrDefault("HOLOCRON_TLS_MIN_VERSION", "1.3"), "minimum TLS version: 1.2 or 1.3 (default 1.3)")
	clusterTLSCert := fs.String("cluster-tls-cert", envOrDefault("HOLOCRON_CLUSTER_TLS_CERT", ""), "PEM cert chain for the Raft transport (presence enables cluster TLS — mTLS mandatory)")
	clusterTLSKey := fs.String("cluster-tls-key", envOrDefault("HOLOCRON_CLUSTER_TLS_KEY", ""), "PEM private key matching --cluster-tls-cert")
	clusterTLSCA := fs.String("cluster-tls-ca", envOrDefault("HOLOCRON_CLUSTER_TLS_CA", ""), "PEM CA bundle that signs every peer's cert; used for both inbound and outbound verification")
	clusterTLSServerName := fs.String("cluster-tls-server-name", envOrDefault("HOLOCRON_CLUSTER_TLS_SERVER_NAME", ""), "expected SAN on peer certs when dialing (override only when peer certs do not carry their bind addresses)")
	authIssuerKey := fs.String("auth-issuer-key", envOrDefault("HOLOCRON_AUTH_ISSUER_KEY", ""), "PEM-encoded Ed25519 public key (PKIX) — presence enables JWT-required auth on the wire listener")
	authJWKSURL := fs.String("auth-jwks-url", envOrDefault("HOLOCRON_AUTH_JWKS_URL", ""), "URL of a JWKS endpoint (RFC 7517) — presence enables RS256 JWT auth against an external OIDC issuer; mutually exclusive with --auth-issuer-key")
	authExpectedIssuer := fs.String("auth-expected-issuer", envOrDefault("HOLOCRON_AUTH_EXPECTED_ISSUER", ""), "required iss claim for JWKS-issued tokens (must equal the external issuer URL)")
	authExpectedAudience := fs.String("auth-expected-audience", envOrDefault("HOLOCRON_AUTH_EXPECTED_AUDIENCE", ""), "required aud claim for JWKS-issued tokens (identifies this broker to the issuer)")
	authAccountClaim := fs.String("auth-account-claim", envOrDefault("HOLOCRON_AUTH_ACCOUNT_CLAIM", ""), "name of the JWT claim whose string value becomes Principal.Account on JWKS-issued tokens (empty disables account projection)")
	authDenylist := fs.String("auth-denylist", envOrDefault("HOLOCRON_AUTH_DENYLIST", ""), "path to a denylist file (one subject per line); reloaded on SIGHUP")
	mqttListen := fs.String("mqtt-listen", envOrDefault("HOLOCRON_MQTT_LISTEN", ""), "TCP address for the MQTT 5.0 listener (empty disables MQTT; conventional value is :1883)")
	mqttTLSCert := fs.String("mqtt-tls-cert", envOrDefault("HOLOCRON_MQTT_TLS_CERT", ""), "PEM cert chain for the MQTT listener (presence enables TLS — conventional MQTT TLS port is :8883)")
	mqttTLSKey := fs.String("mqtt-tls-key", envOrDefault("HOLOCRON_MQTT_TLS_KEY", ""), "PEM private key matching --mqtt-tls-cert")
	mqttTLSClientCA := fs.String("mqtt-tls-client-ca", envOrDefault("HOLOCRON_MQTT_TLS_CLIENT_CA", ""), "PEM CA bundle for MQTT client-cert verification (optional mTLS unless --mqtt-tls-require-client-cert)")
	mqttTLSRequireClient := fs.Bool("mqtt-tls-require-client-cert", boolEnvOrDefault("HOLOCRON_MQTT_TLS_REQUIRE_CLIENT_CERT", false), "reject MQTT clients that do not present a cert verified by --mqtt-tls-client-ca")
	mqttTLSMinVer := fs.String("mqtt-tls-min-version", envOrDefault("HOLOCRON_MQTT_TLS_MIN_VERSION", "1.3"), "minimum TLS version for the MQTT listener: 1.2 or 1.3 (default 1.3)")
	mqttCredsFile := fs.String("mqtt-credentials-file", envOrDefault("HOLOCRON_MQTT_CREDENTIALS_FILE", ""), "path to a username:password-per-line file; presence enables UserName/Password auth on the MQTT listener")
	mqttWSListen := fs.String("mqtt-ws-listen", envOrDefault("HOLOCRON_MQTT_WS_LISTEN", ""), "TCP address for the MQTT-over-WebSocket listener (empty disables WS; conventional value is :8083)")
	mqttWSPath := fs.String("mqtt-ws-path", envOrDefault("HOLOCRON_MQTT_WS_PATH", "/mqtt"), "URL path the MQTT-over-WebSocket listener handles (default /mqtt)")
	metricsListen := fs.String("metrics-listen", envOrDefault("HOLOCRON_METRICS_LISTEN", ""), "TCP address to serve Prometheus /metrics on (empty disables; conventional value is :9093)")
	auditDSN := fs.String("audit-dsn", envOrDefault("HOLOCRON_AUDIT_DSN", ""), "Postgres DSN for the shared audit_events table (ADR-0006); empty disables audit emission")
	auditWindowMs := fs.Int("audit-window-ms", intEnvOrDefault("HOLOCRON_AUDIT_WINDOW_MS", 10_000), "per-window duration for broker.message.* aggregation in milliseconds (ADR-0006 §3)")
	auditWindowMessages := fs.Int("audit-window-messages", intEnvOrDefault("HOLOCRON_AUDIT_WINDOW_MESSAGES", 10_000), "per-window message cap for broker.message.* aggregation (ADR-0006 §3)")
	provisioningListen := fs.String("provisioning-listen", envOrDefault("HOLOCRON_PROVISIONING_LISTEN", ""), "TCP address for the portal /internal/provision endpoint on Fly 6PN (empty disables; conventional value is :9095)")
	provisioningWireEndpoint := fs.String("provisioning-wire-endpoint", envOrDefault("HOLOCRON_PROVISIONING_WIRE_ENDPOINT", ""), "public wire endpoint returned to portal callers (e.g. jk-holocron.fly.dev:9092); required when --provisioning-listen is set")
	provisioningJWKSURL := fs.String("provisioning-auth-jwks-url", envOrDefault("HOLOCRON_PROVISIONING_AUTH_JWKS_URL", ""), "JWKS URL for the portal:provision scope gate on /internal/* (required when --provisioning-listen is set)")
	provisioningAudience := fs.String("provisioning-auth-audience", envOrDefault("HOLOCRON_PROVISIONING_AUTH_AUDIENCE", ""), "audience claim the portal:provision JWT must carry (required when --provisioning-listen is set)")
	adminListen := fs.String("admin-listen", envOrDefault("HOLOCRON_ADMIN_LISTEN", ""), "TCP address to serve the read-only JSON inspection API on (empty disables; conventional value is :9094)")
	adminTLSCert := fs.String("admin-tls-cert", envOrDefault("HOLOCRON_ADMIN_TLS_CERT", ""), "PEM cert chain for the inspection API (presence enables TLS)")
	adminTLSKey := fs.String("admin-tls-key", envOrDefault("HOLOCRON_ADMIN_TLS_KEY", ""), "PEM private key matching --admin-tls-cert")
	adminTLSClientCA := fs.String("admin-tls-client-ca", envOrDefault("HOLOCRON_ADMIN_TLS_CLIENT_CA", ""), "PEM CA bundle for inspection-API client-cert verification (optional mTLS unless --admin-tls-require-client-cert)")
	adminTLSRequireClient := fs.Bool("admin-tls-require-client-cert", boolEnvOrDefault("HOLOCRON_ADMIN_TLS_REQUIRE_CLIENT_CERT", false), "reject inspection-API clients that do not present a cert verified by --admin-tls-client-ca")
	adminTLSMinVer := fs.String("admin-tls-min-version", envOrDefault("HOLOCRON_ADMIN_TLS_MIN_VERSION", "1.3"), "minimum TLS version for the inspection API: 1.2 or 1.3 (default 1.3)")
	adminCORSOrigins := fs.String("admin-cors-origin", envOrDefault("HOLOCRON_ADMIN_CORS_ORIGIN", ""), "comma-separated exact origins allowed to read the inspection API cross-origin (\"*\" is rejected; production dashboards should proxy server-side instead)")
	adminAllowAnonymous := fs.Bool("admin-allow-anonymous", boolEnvOrDefault("HOLOCRON_ADMIN_ALLOW_ANONYMOUS", false), "serve the inspection API without authentication — required to acknowledge that an unauthenticated listener exposes message payloads")
	if err := fs.Parse(args); err != nil {
		return err
	}

	tlsCfg, tlsReloader, err := loadWireTLS(*tlsCert, *tlsKey, *tlsClientCA, *tlsRequireClient, *tlsMinVer)
	if err != nil {
		return err
	}
	if tlsCfg != nil && *listen == "" {
		return errors.New("TLS flags require --listen (TLS applies to the wire listener; it cannot be configured without one)")
	}

	clusterTLSCfg, err := loadClusterTLS(*clusterTLSCert, *clusterTLSKey, *clusterTLSCA, *clusterTLSServerName)
	if err != nil {
		return err
	}
	if clusterTLSCfg != nil && !*clusterMode {
		return errors.New("--cluster-tls-* flags require --cluster (cluster TLS protects the Raft transport, which only runs in cluster mode)")
	}

	authVerifier, denylist, err := loadAuthVerifier(*authIssuerKey, *authJWKSURL, *authExpectedIssuer, *authExpectedAudience, *authAccountClaim, *authDenylist)
	if err != nil {
		return err
	}
	if authVerifier != nil && *listen == "" {
		return errors.New("--auth-* flags require --listen (auth applies to the wire listener; it cannot be configured without one)")
	}

	adminCORS := splitCommaList(*adminCORSOrigins)
	adminTLSSet := *adminTLSCert != "" || *adminTLSKey != "" || *adminTLSClientCA != "" || *adminTLSRequireClient
	if *adminListen == "" {
		// Every admin-scoped flag is inert without the listener.
		// Accepting one silently is how an operator ends up believing
		// TLS is on when nothing is listening at all.
		switch {
		case adminTLSSet:
			return errors.New("--admin-tls-* flags require --admin-listen (they configure the inspection API listener, which is not enabled)")
		case len(adminCORS) > 0:
			return errors.New("--admin-cors-origin requires --admin-listen (the inspection API listener is not enabled)")
		case *adminAllowAnonymous:
			return errors.New("--admin-allow-anonymous requires --admin-listen (the inspection API listener is not enabled)")
		}
	}

	var adminTLSCfg *tls.Config
	if *adminListen != "" {
		// Fail closed. The inspection API returns message payloads, so
		// binding it without deciding about authentication is a
		// configuration error rather than a default. Note the gate is
		// authentication, not TLS: TLS protects the bearer token in
		// transit but does nothing to stop an unauthenticated caller
		// from reading every record, and operators routinely terminate
		// TLS at a proxy.
		if authVerifier == nil && !*adminAllowAnonymous {
			return errors.New("--admin-listen serves message payloads and will not start unauthenticated: " +
				"set --auth-issuer-key to require JWTs on it, or pass --admin-allow-anonymous to accept that risk explicitly")
		}
		for _, origin := range adminCORS {
			if origin == "*" {
				return errors.New("--admin-cors-origin \"*\" is not allowed on a payload-reading API; list exact origins")
			}
		}
		var err error
		adminTLSCfg, _, err = loadWireTLS(*adminTLSCert, *adminTLSKey, *adminTLSClientCA, *adminTLSRequireClient, *adminTLSMinVer)
		if err != nil {
			return fmt.Errorf("admin tls: %w", err)
		}
	}

	fmt.Printf("holocrond — stage %s\n", stage)

	var b *embed.Broker
	if *memory {
		fmt.Println("backend: in-memory (data lost on shutdown)")
		b = embed.NewMemory()
	} else {
		fmt.Printf("backend: disk at %s\n", *dataDir)
		opts := []embed.DiskOption{}
		if *retention > 0 {
			opts = append(opts, embed.WithRetention(*retention))
			fmt.Printf("retention: segments older than %s are deleted\n", *retention)
		}
		if *retentionBytes > 0 {
			opts = append(opts, embed.WithSizeRetention(*retentionBytes))
			fmt.Printf("retention: per-partition size capped at %d bytes\n", *retentionBytes)
		}
		if *clusterMode {
			peerList, err := parsePeers(*peers)
			if err != nil {
				return fmt.Errorf("--peers: %w", err)
			}
			if *nodeID == "" {
				return fmt.Errorf("--node-id is required in cluster mode")
			}
			opts = append(opts, embed.WithCluster(embed.ClusterConfig{
				NodeID:    *nodeID,
				BindAddr:  *raftBind,
				Peers:     peerList,
				Bootstrap: *bootstrap,
				TLSConfig: clusterTLSCfg,
			}))
			raftScheme := "plain"
			if clusterTLSCfg != nil {
				raftScheme = "TLS 1.3 (mTLS required)"
			}
			fmt.Printf("cluster: node %s, raft %s [%s], peers=%d, bootstrap=%v\n",
				*nodeID, *raftBind, raftScheme, len(peerList), *bootstrap)
		}
		var err error
		b, err = embed.NewDisk(*dataDir, opts...)
		if err != nil {
			return fmt.Errorf("open broker: %w", err)
		}
	}

	if topics := b.Topics(); len(topics) > 0 {
		fmt.Printf("recovered %d topic(s):\n", len(topics))
		for _, c := range topics {
			fmt.Printf("  %s (%d partitions)\n", c.Name, c.PartitionCount)
		}
	}

	// Audit wiring (ADR-0006 §2-§3). Empty DSN disables emission —
	// operator-mode deployments keep running unchanged. A set DSN
	// but failed pool connect fails startup rather than silently
	// running without billing.
	auditPool, auditEmitter, auditAgg, err := setupAudit(*auditDSN, *auditWindowMs, *auditWindowMessages)
	if err != nil {
		_ = b.Close()
		return fmt.Errorf("audit: %w", err)
	}
	defer func() {
		if auditPool != nil {
			auditPool.Close()
		}
	}()

	// Portal /internal/provision listener (ADR-0006 §5). Requires
	// the same pool audit uses — one DSN, one pool, two tables.
	// Empty HOLOCRON_PROVISIONING_LISTEN disables; set-without-DSN
	// is an operator error we fail loudly on.
	provisioningSrv, err := setupProvisioning(provisioningParams{
		listenAddr:   *provisioningListen,
		wireEndpoint: *provisioningWireEndpoint,
		jwksURL:      *provisioningJWKSURL,
		audience:     *provisioningAudience,
		pool:         auditPool,
	})
	if err != nil {
		_ = b.Close()
		return fmt.Errorf("provisioning: %w", err)
	}
	if provisioningSrv != nil {
		fmt.Printf("provisioning listening on %s (POST /internal/provision)\n", provisioningSrv.Addr)
		go func() {
			if err := provisioningSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				fmt.Fprintln(os.Stderr, "provisioning:", err)
			}
		}()
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = provisioningSrv.Shutdown(shutdownCtx)
		}()
	}

	if *listen != "" {
		listenOpts := []embed.ListenOption{}
		if tlsCfg != nil {
			listenOpts = append(listenOpts, embed.WithTLS(tlsCfg))
		}
		if authVerifier != nil {
			listenOpts = append(listenOpts, embed.WithAuthVerifier(authVerifier))
		}
		if auditEmitter != nil || auditAgg != nil {
			listenOpts = append(listenOpts, embed.WithAudit(auditEmitter, auditAgg))
		}
		// Tenant-status gate (ADR-0006 §6) reuses the audit pool —
		// it reads the same broker_tenants rows the /internal/provision
		// handler writes. Nil pool → no gate; operator-mode deploys
		// and pre-portal setups keep their existing admit-every-
		// handshake posture.
		if auditPool != nil {
			listenOpts = append(listenOpts, embed.WithTenantStatusChecker(tenantstatus.NewPostgresChecker(auditPool)))
		}
		addr, err := b.Listen(*listen, listenOpts...)
		if err != nil {
			_ = b.Close()
			return fmt.Errorf("listen: %w", err)
		}
		fmt.Printf("listening on %s (wire v%d, %s, auth=%s, audit=%s)\n", addr, 1, wireSchemeDescription(tlsCfg), authSchemeDescription(authVerifier), auditDescription(auditEmitter))
	} else {
		fmt.Println("broker ready (network listener disabled)")
	}

	if *mqttListen != "" {
		mqttTLSCfg, _, err := loadWireTLS(*mqttTLSCert, *mqttTLSKey, *mqttTLSClientCA, *mqttTLSRequireClient, *mqttTLSMinVer)
		if err != nil {
			_ = b.Close()
			return fmt.Errorf("mqtt tls: %w", err)
		}
		var mqttOpts []embed.MQTTOption
		if mqttTLSCfg != nil {
			mqttOpts = append(mqttOpts, embed.WithMQTTTLS(mqttTLSCfg))
		}
		authNote := "none"
		if *mqttCredsFile != "" {
			fn, count, err := loadMQTTCredentials(*mqttCredsFile)
			if err != nil {
				_ = b.Close()
				return fmt.Errorf("mqtt credentials: %w", err)
			}
			mqttOpts = append(mqttOpts, embed.WithMQTTAuth(fn))
			authNote = fmt.Sprintf("%d users", count)
		}
		mqttAddr, err := b.ListenMQTT(*mqttListen, mqttOpts...)
		if err != nil {
			_ = b.Close()
			return fmt.Errorf("mqtt listen: %w", err)
		}
		scheme := "tcp"
		if mqttTLSCfg != nil {
			scheme = "mqtts"
		}
		fmt.Printf("mqtt listening on %s (%s, auth=%s)\n", mqttAddr, scheme, authNote)

		if *mqttWSListen != "" {
			wsAddr, err := b.ListenMQTTWebSocket(*mqttWSListen, *mqttWSPath, mqttOpts...)
			if err != nil {
				_ = b.Close()
				return fmt.Errorf("mqtt ws listen: %w", err)
			}
			wsScheme := "ws"
			if mqttTLSCfg != nil {
				wsScheme = "wss"
			}
			fmt.Printf("mqtt-ws listening on %s%s (%s, auth=%s)\n", wsAddr, *mqttWSPath, wsScheme, authNote)
		}
	} else if *mqttWSListen != "" {
		// Allow WS-only deployments — bootstrap the listener without
		// a TCP front door for environments that only expose HTTP.
		mqttTLSCfg, _, err := loadWireTLS(*mqttTLSCert, *mqttTLSKey, *mqttTLSClientCA, *mqttTLSRequireClient, *mqttTLSMinVer)
		if err != nil {
			_ = b.Close()
			return fmt.Errorf("mqtt tls: %w", err)
		}
		var mqttOpts []embed.MQTTOption
		if mqttTLSCfg != nil {
			mqttOpts = append(mqttOpts, embed.WithMQTTTLS(mqttTLSCfg))
		}
		authNote := "none"
		if *mqttCredsFile != "" {
			fn, count, err := loadMQTTCredentials(*mqttCredsFile)
			if err != nil {
				_ = b.Close()
				return fmt.Errorf("mqtt credentials: %w", err)
			}
			mqttOpts = append(mqttOpts, embed.WithMQTTAuth(fn))
			authNote = fmt.Sprintf("%d users", count)
		}
		wsAddr, err := b.ListenMQTTWebSocket(*mqttWSListen, *mqttWSPath, mqttOpts...)
		if err != nil {
			_ = b.Close()
			return fmt.Errorf("mqtt ws listen: %w", err)
		}
		wsScheme := "ws"
		if mqttTLSCfg != nil {
			wsScheme = "wss"
		}
		fmt.Printf("mqtt-ws listening on %s%s (%s, auth=%s)\n", wsAddr, *mqttWSPath, wsScheme, authNote)
	}

	if *metricsListen != "" {
		metricsAddr, err := b.ListenMetrics(*metricsListen)
		if err != nil {
			_ = b.Close()
			return fmt.Errorf("metrics listen: %w", err)
		}
		fmt.Printf("metrics listening on %s (/metrics)\n", metricsAddr)
	}

	if *adminListen != "" {
		adminOpts := []embed.AdminOption{}
		if adminTLSCfg != nil {
			adminOpts = append(adminOpts, embed.WithAdminTLS(adminTLSCfg))
		}
		// The inspection API reuses the wire verifier rather than
		// taking a second key flag — one issuer, one denylist, one
		// SIGHUP reload path. --admin-allow-anonymous deliberately
		// overrides it, for the loopback-dashboard shape where wire
		// auth is on but the local API is not worth a token.
		if authVerifier != nil && !*adminAllowAnonymous {
			adminOpts = append(adminOpts, embed.WithAdminAuthVerifier(authVerifier))
		}
		if len(adminCORS) > 0 {
			adminOpts = append(adminOpts, embed.WithAdminCORSOrigins(adminCORS...))
		}
		adminAddr, err := b.ListenAdmin(*adminListen, adminOpts...)
		if err != nil {
			_ = b.Close()
			return fmt.Errorf("admin listen: %w", err)
		}
		adminAuth := "none (anonymous)"
		if authVerifier != nil && !*adminAllowAnonymous {
			adminAuth = "JWT (admin scope required)"
		}
		fmt.Printf("inspection API listening on %s (/api/v1, %s, auth=%s)\n",
			adminAddr, wireSchemeDescription(adminTLSCfg), adminAuth)
	}

	// SIGHUP reloads the denylist file and rotates the wire TLS cert
	// in place. The auth verifier holds the *MemoryDenyList by
	// interface and the tls.Config holds the Reloader's GetCertificate
	// callback, so a successful swap is visible to every subsequent
	// handshake / Verify with no broker restart.
	hupDenylist := denylist != nil && *authDenylist != ""
	if hupDenylist || tlsReloader != nil {
		hup := make(chan os.Signal, 1)
		signal.Notify(hup, syscall.SIGHUP)
		go func() {
			for range hup {
				if hupDenylist {
					subjects, err := readDenylistFile(*authDenylist)
					if err != nil {
						fmt.Fprintf(os.Stderr, "holocrond: SIGHUP denylist reload failed: %v\n", err)
					} else {
						denylist.Set(subjects)
						fmt.Printf("holocrond: denylist reloaded (%d entries)\n", len(subjects))
					}
				}
				if tlsReloader != nil {
					if err := tlsReloader.Reload(); err != nil {
						fmt.Fprintf(os.Stderr, "holocrond: SIGHUP TLS cert reload failed: %v\n", err)
					} else {
						fmt.Println("holocrond: TLS cert reloaded")
					}
				}
			}
		}()
	}
	fmt.Println("press Ctrl-C to exit")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	fmt.Println("shutting down")

	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Flush any in-flight audit windows BEFORE closing the broker —
	// the aggregator's emitter writes through the pgxpool which
	// b.Close + the outer deferred pool.Close will tear down. Flush
	// errors are logged, not returned: partial billing loss on a
	// transient Postgres hiccup during shutdown is acceptable per
	// ADR-0006 §3; keeping the broker from draining is not.
	if auditAgg != nil {
		if err := auditAgg.Close(shutdown); err != nil {
			fmt.Fprintln(os.Stderr, "audit: flush:", err)
		}
	}
	return b.Close()
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// boolEnvOrDefault treats "1", "true", and "yes" (case-insensitive) as
// true. Anything else, including unset, falls back to def.
func boolEnvOrDefault(key string, def bool) bool {
	v := strings.ToLower(os.Getenv(key))
	if v == "" {
		return def
	}
	return v == "1" || v == "true" || v == "yes"
}

// intEnvOrDefault parses an integer env var; unparseable or unset
// returns def so a mis-typed setting cannot silently flip a
// configured value to zero.
func intEnvOrDefault(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

// loadWireTLS returns a *tls.Config built from the daemon's --tls-* flags
// plus the Reloader that drives its GetCertificate, or (nil, nil, nil)
// when no TLS flag is set. The Reloader is non-nil whenever TLS is
// enabled so the SIGHUP handler can call Reload to rotate the cert
// without a restart. Returns an error on any malformed combination:
// missing key, bad path, mTLS required without a CA, or an
// unrecognised --tls-min-version.
func loadWireTLS(cert, key, clientCA string, requireClientCert bool, minVer string) (*tls.Config, *tlsconfig.Reloader, error) {
	if cert == "" && key == "" && clientCA == "" && !requireClientCert {
		return nil, nil, nil
	}
	min, err := parseTLSVersion(minVer)
	if err != nil {
		return nil, nil, err
	}
	return tlsconfig.LoadReloadable(tlsconfig.Options{
		CertFile:          cert,
		KeyFile:           key,
		ClientCAFile:      clientCA,
		RequireClientCert: requireClientCert,
		MinVersion:        min,
	})
}

// loadClusterTLS returns a *tls.Config for inter-node Raft traffic, or
// nil when no cluster-TLS flag is set. Cluster TLS is symmetric mTLS:
// every node both listens for and dials peers, so cert, key, and CA
// must all be supplied together. The same CA pool is used as both
// ClientCAs (verifying inbound peer certs) and RootCAs (verifying
// outbound peer certs). Serverside ClientAuth is RequireAndVerifyClient-
// Cert — half-encrypted Raft is not a supported state.
func loadClusterTLS(cert, key, ca, serverName string) (*tls.Config, error) {
	if cert == "" && key == "" && ca == "" {
		return nil, nil
	}
	if cert == "" || key == "" || ca == "" {
		return nil, errors.New("--cluster-tls-cert, --cluster-tls-key, and --cluster-tls-ca must all be supplied together")
	}
	cfg, err := tlsconfig.Load(tlsconfig.Options{
		CertFile:          cert,
		KeyFile:           key,
		ClientCAFile:      ca,
		RequireClientCert: true,
	})
	if err != nil {
		return nil, err
	}
	cfg.RootCAs = cfg.ClientCAs
	if serverName != "" {
		cfg.ServerName = serverName
	}
	return cfg, nil
}

// loadAuthVerifier returns an auth.TokenVerifier and (when applicable)
// the *MemoryDenyList backing it, derived from the daemon's --auth-*
// flags. Returns (nil, nil, nil) when no auth flag is set —
// AnonymousVerifier remains the default.
//
// Two auth schemes are supported and are mutually exclusive:
//
//   - --auth-issuer-key: Ed25519-signed JWTs verified against a
//     locally-held PEM public key. Suitable for deployments where
//     the operator runs their own issuer (holocronctl auth issue).
//   - --auth-jwks-url: RS256-signed JWTs verified against a JWKS
//     endpoint published by an external OIDC authorization server
//     (identity-platform-go, Auth0, Keycloak, Google Identity
//     Platform). Requires --auth-expected-issuer and
//     --auth-expected-audience so iss/aud claims are strictly bound.
//
// Validation rules:
//   - The two schemes are mutually exclusive.
//   - --auth-expected-issuer / --auth-expected-audience are orphan
//     flags without --auth-jwks-url.
//   - --auth-denylist requires some verifier and composes with either
//     scheme; the denylist is consulted on every Verify so a SIGHUP
//     reload propagates without rebuilding the verifier.
func loadAuthVerifier(issuerKeyPath, jwksURL, expectedIssuer, expectedAudience, accountClaim, denylistPath string) (auth.TokenVerifier, *auth.MemoryDenyList, error) {
	noVerifier := issuerKeyPath == "" && jwksURL == ""
	noAuthFlags := noVerifier && denylistPath == "" && expectedIssuer == "" && expectedAudience == "" && accountClaim == ""
	if noAuthFlags {
		return nil, nil, nil
	}

	if issuerKeyPath != "" && jwksURL != "" {
		return nil, nil, errors.New("--auth-issuer-key and --auth-jwks-url are mutually exclusive (pick one auth scheme)")
	}
	if jwksURL == "" && (expectedIssuer != "" || expectedAudience != "") {
		return nil, nil, errors.New("--auth-expected-issuer and --auth-expected-audience require --auth-jwks-url")
	}
	if jwksURL == "" && accountClaim != "" {
		return nil, nil, errors.New("--auth-account-claim requires --auth-jwks-url (Ed25519 tokens carry holocron.account directly)")
	}
	if noVerifier {
		return nil, nil, errors.New("--auth-denylist requires either --auth-issuer-key or --auth-jwks-url (a denylist has nothing to attach to without a verifier)")
	}
	if jwksURL != "" {
		if expectedIssuer == "" {
			return nil, nil, errors.New("--auth-jwks-url requires --auth-expected-issuer")
		}
		if expectedAudience == "" {
			return nil, nil, errors.New("--auth-jwks-url requires --auth-expected-audience")
		}
		opts := []auth.JWKSVerifierOption{}
		var denylist *auth.MemoryDenyList
		if denylistPath != "" {
			subjects, err := readDenylistFile(denylistPath)
			if err != nil {
				return nil, nil, err
			}
			denylist = auth.NewMemoryDenyList(subjects...)
			opts = append(opts, auth.WithJWKSDenyList(denylist))
		}
		if accountClaim != "" {
			opts = append(opts, auth.WithJWKSAccountClaim(accountClaim))
		}
		v, err := auth.NewJWKSVerifier(jwksURL, expectedIssuer, expectedAudience, opts...)
		if err != nil {
			return nil, nil, fmt.Errorf("--auth-jwks-url: %w", err)
		}
		return v, denylist, nil
	}

	pubKey, err := loadEd25519PublicKey(issuerKeyPath)
	if err != nil {
		return nil, nil, err
	}

	opts := []auth.Ed25519VerifierOption{}
	var denylist *auth.MemoryDenyList
	if denylistPath != "" {
		subjects, err := readDenylistFile(denylistPath)
		if err != nil {
			return nil, nil, err
		}
		denylist = auth.NewMemoryDenyList(subjects...)
		opts = append(opts, auth.WithDenyList(denylist))
	}
	return auth.NewEd25519Verifier(pubKey, opts...), denylist, nil
}

// loadEd25519PublicKey parses a PEM-encoded PKIX Ed25519 public key
// from path. Any other algorithm (RSA, ECDSA) is rejected.
func loadEd25519PublicKey(path string) (ed25519.PublicKey, error) {
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("--auth-issuer-key %q: %w", path, err)
	}
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, fmt.Errorf("--auth-issuer-key %q: contains no PEM block", path)
	}
	pub, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("--auth-issuer-key %q: parse PKIX: %w", path, err)
	}
	ed, ok := pub.(ed25519.PublicKey)
	if !ok {
		return nil, fmt.Errorf("--auth-issuer-key %q: expected Ed25519 public key, got %T", path, pub)
	}
	return ed, nil
}

// readDenylistFile reads subject IDs from a denylist file, one per
// line. Blank lines and lines beginning with `#` are skipped so an
// operator can annotate entries with the reason or ticket number.
func readDenylistFile(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("--auth-denylist %q: %w", path, err)
	}
	defer f.Close()

	var subjects []string
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		subjects = append(subjects, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("--auth-denylist %q: %w", path, err)
	}
	return subjects, nil
}

// authSchemeDescription summarises the wire-listener auth posture for
// the startup banner: "anonymous" when no verifier is configured,
// "jwt-ed25519" when the local-key verifier is in place, "jwt-rs256-jwks"
// when verifying against an external JWKS endpoint. Future verifiers
// (mTLS-CN) extend this map.
func authSchemeDescription(v auth.TokenVerifier) string {
	if v == nil {
		return "anonymous"
	}
	switch v.(type) {
	case *auth.Ed25519Verifier:
		return "jwt-ed25519"
	case *auth.JWKSVerifier:
		return "jwt-rs256-jwks"
	case *auth.APIKeyVerifier:
		return "api-key"
	default:
		return "configured"
	}
}

// parseTLSVersion maps the operator-facing "1.2" / "1.3" string to the
// uint16 constants in crypto/tls. Empty defaults to 1.3.
func parseTLSVersion(v string) (uint16, error) {
	switch v {
	case "", "1.3":
		return tls.VersionTLS13, nil
	case "1.2":
		return tls.VersionTLS12, nil
	default:
		return 0, fmt.Errorf("--tls-min-version: expected 1.2 or 1.3, got %q", v)
	}
}

// wireSchemeDescription summarises the wire-listener security posture for
// the startup banner: "plain" when TLS is off, "TLS 1.3" when on, and a
// suffix for the mTLS mode when client-cert verification is configured.
func wireSchemeDescription(cfg *tls.Config) string {
	if cfg == nil {
		return "plain"
	}
	scheme := "TLS " + tlsVersionLabel(cfg.MinVersion)
	switch cfg.ClientAuth {
	case tls.RequireAndVerifyClientCert:
		scheme += " (mTLS required)"
	case tls.VerifyClientCertIfGiven:
		scheme += " (mTLS optional)"
	}
	return scheme
}

func tlsVersionLabel(v uint16) string {
	switch v {
	case tls.VersionTLS13:
		return "1.3"
	case tls.VersionTLS12:
		return "1.2"
	default:
		return fmt.Sprintf("%#x", v)
	}
}

// parsePeers parses a "--peers" string of the form
// "id=raftaddr=wireaddr,id=raftaddr=wireaddr,..." into ClusterPeers.
// Empty input yields an empty slice.
func parsePeers(s string) ([]embed.ClusterPeer, error) {
	if s == "" {
		return nil, nil
	}
	var peers []embed.ClusterPeer
	for _, part := range strings.Split(s, ",") {
		fields := strings.Split(strings.TrimSpace(part), "=")
		if len(fields) != 3 {
			return nil, fmt.Errorf("expected id=raftaddr=wireaddr, got %q", part)
		}
		peers = append(peers, embed.ClusterPeer{
			ID:       fields[0],
			Addr:     fields[1],
			WireAddr: fields[2],
		})
	}
	return peers, nil
}

// splitCommaList splits a comma-separated flag value into its non-empty
// trimmed entries. Matches the shape --peers already uses in this file,
// so repeatable-flag plumbing is not needed for a list this small.
func splitCommaList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if v := strings.TrimSpace(p); v != "" {
			out = append(out, v)
		}
	}
	return out
}

// setupAudit builds the Postgres pool, direct emitter, and per-
// window aggregator from the operator's HOLOCRON_AUDIT_* envelope.
// Empty DSN returns (nil, nil, nil, nil) — operator-mode broker
// runs with audit disabled, exactly as it did before ADR-0006.
//
// A set-but-unreachable DSN fails startup rather than silently
// running without billing: the broker would publish traffic that
// never lands in audit_events, and the operator would notice only
// when Lago shows zero usage for a tenant that is clearly active.
// Fail loud at boot.
func setupAudit(dsn string, windowMs, windowMessages int) (*pgxpool.Pool, audit.Emitter, *audit.Aggregator, error) {
	if dsn == "" {
		return nil, nil, nil, nil //nolint:nilnil // documented degradation path
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("audit: open pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, nil, nil, fmt.Errorf("audit: ping pool: %w", err)
	}
	emitter := audit.NewEmitter(audit.NewPostgresSink(pool))
	aggregator := audit.NewAggregator(audit.AggregatorConfig{
		WindowDuration: time.Duration(windowMs) * time.Millisecond,
		WindowMessages: int64(windowMessages),
		Emitter:        emitter,
	})
	return pool, emitter, aggregator, nil
}

// auditDescription summarises the audit wiring for the "listening
// on …" line so operators can tell at a glance whether billing is
// live without tailing a separate log.
func auditDescription(e audit.Emitter) string {
	if e == nil {
		return "disabled"
	}
	if _, isNop := e.(audit.NopEmitter); isNop {
		return "disabled"
	}
	return "postgres"
}

// provisioningParams bundles the env-derived inputs to
// setupProvisioning. Named struct keeps the call site legible as
// the flag set grew past the three-arg threshold.
type provisioningParams struct {
	listenAddr   string
	wireEndpoint string
	jwksURL      string
	audience     string
	pool         *pgxpool.Pool
}

// setupProvisioning wires the portal /internal/provision listener
// (ADR-0006 §5) when `--provisioning-listen` is set. Returns
// (nil, nil) when the flag is empty so operators can run without
// the portal wiring. A set listen flag without an audit pool /
// wire endpoint / JWKS URL / audience is an operator error — the
// handlers need Postgres for broker_tenants, and the JWT middleware
// needs both a key source and an audience.
//
// The returned *http.Server is started by the caller on a goroutine.
// Shutdown is the caller's responsibility, before the pool closes,
// so a serving request cannot attempt an INSERT on a torn-down pool.
func setupProvisioning(p provisioningParams) (*http.Server, error) {
	if p.listenAddr == "" {
		return nil, nil //nolint:nilnil // documented degradation path
	}
	if err := validateProvisioningParams(p); err != nil {
		return nil, err
	}
	migrationCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := provisioning.Migrate(migrationCtx, p.pool); err != nil {
		return nil, fmt.Errorf("migrate broker_tenants: %w", err)
	}
	logger := logging.New(logging.Config{})
	provisionHandler, err := provisioning.New(provisioning.Config{
		Store:        provisioning.NewPostgresTenantStore(p.pool),
		WireEndpoint: p.wireEndpoint,
		Logger:       logger,
	})
	if err != nil {
		return nil, fmt.Errorf("build provisioning handler: %w", err)
	}
	// Subscription-event handler shares the same listener and the
	// same Postgres pool — one JWT scope, one trust boundary, one
	// mux. Updater reads/writes broker_tenants.grace_until +
	// canceled_at (ADR-0006 §6).
	lifecycleHandler, err := subscriptionevent.New(subscriptionevent.Config{
		Updater: subscriptionevent.NewPostgresTenantLifecycleUpdater(p.pool),
		Logger:  logger,
	})
	if err != nil {
		return nil, fmt.Errorf("build subscription-event handler: %w", err)
	}
	// Both handlers go behind the portal:provision scope gate
	// before mux registration, so an unauthenticated request
	// cannot reach the Postgres path even on a mis-routed URL.
	ks, err := portalauth.NewJWKSKeySource(p.jwksURL, 1*time.Hour)
	if err != nil {
		return nil, fmt.Errorf("portal JWKS: %w", err)
	}
	gate, err := portalauth.New(portalauth.Config{
		KeySource:        ks,
		ExpectedAudience: p.audience,
		Logger:           logger,
	})
	if err != nil {
		return nil, fmt.Errorf("portal middleware: %w", err)
	}
	wrap := gate.RequireScope(portalauth.RequiredScope)
	mux := http.NewServeMux()
	mux.Handle("POST /internal/provision", wrap(provisionHandler))
	mux.Handle("POST /internal/subscription_event", wrap(lifecycleHandler))
	return &http.Server{
		Addr:              p.listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}, nil
}

// validateProvisioningParams enforces the required-field invariants
// for setupProvisioning. Split so setupProvisioning stays under the
// gocyclo cap and each error message points at a single actionable
// env var.
func validateProvisioningParams(p provisioningParams) error {
	if p.pool == nil {
		return errors.New("--provisioning-listen requires --audit-dsn to be set (one pool serves both audit_events and broker_tenants)")
	}
	if p.wireEndpoint == "" {
		return errors.New("--provisioning-listen requires --provisioning-wire-endpoint")
	}
	if p.jwksURL == "" {
		return errors.New("--provisioning-listen requires --provisioning-auth-jwks-url")
	}
	if p.audience == "" {
		return errors.New("--provisioning-listen requires --provisioning-auth-audience")
	}
	return nil
}
