# Example 1-hour run

Concrete artifacts from a sample run of this repro so reviewers of [googleapis/google-cloud-go#14582](https://github.com/googleapis/google-cloud-go/issues/14582) can see the leak's shape without having to run it themselves.

## Setup

- VM: `us-central1-a` GCE instance, `e2-standard-4`, Debian 12
- Target: `autonomous-mote-782` / `sushanb-singapore` Bigtable instance (asia-southeast1 — cross-region; DirectPath xDS still resolves, traffic returns over the standard front end)
- Flags: `-channels=50 -ping-interval=5s -recycle-interval=30s -stats-interval=60s`
- Duration: 60 minutes, 120 recycles
- Wrapped in `/tmp/run-repro.sh 60` launched with `setsid nohup` so the run survives Claude / SSH disconnect

## Heap growth over 60 minutes

`heap_sys` (the cleanest leak signal — only grows when the Go runtime cannot return pages to the OS) climbed from **83 MiB → 447 MiB**, a **+437% increase** over 1 hour:

| t | goroutines | heap_alloc | heap_inuse | heap_sys |
|---|---|---|---|---|
| 1m  | 1527 | 33.8 MiB  |  60.4 MiB |  **83.5 MiB** |
| 5m  | 1595 | 50.9 MiB  |  82.6 MiB | 114.2 MiB |
| 10m | 1629 | 97.6 MiB  | 122.7 MiB | 151.7 MiB |
| 15m | 1616 | 102.7 MiB | 149.8 MiB | 184.8 MiB |
| 20m | 1635 | 177.1 MiB | 191.9 MiB | 203.8 MiB |
| 25m | 1598 | 155.9 MiB | 195.8 MiB | 239.5 MiB |
| 30m | 1605 | 196.1 MiB | 221.6 MiB | 246.1 MiB |
| 35m | 1613 | 194.5 MiB | 232.0 MiB | 287.8 MiB |
| 40m | 1574 | 276.1 MiB | 296.1 MiB | 334.4 MiB |
| 45m | 1574 | 264.6 MiB | 306.7 MiB | 365.6 MiB |
| 50m | 1618 | 278.2 MiB | 321.9 MiB | 385.8 MiB |
| 55m | 1595 | 285.4 MiB | 333.2 MiB | 430.1 MiB |
| 1h  | 1624 | 273.1 MiB | 331.8 MiB | **447.3 MiB** |

Goroutine count is essentially flat across the run (1527 → 1624). Each recycle closes ~50 goroutines and spawns ~50 new ones, net zero — confirming the leak is retained heap, not accumulated goroutines.

Full per-minute log: [stats.log](stats.log).

## pprof diff (t=1 min → t=60 min)

Heap profiles captured at the two endpoints are checked in for offline inspection:

```bash
go tool pprof -top -flat -inuse_space \
  -diff_base docs/heap-t01min.pb.gz docs/heap-t60min.pb.gz
```

Top leak symbols sorted by flat allocation delta (`grpc/internal/xds/*` and `grpc/balancer/rls/*` dominate, matching the original issue's traces):

| Δ inuse (flat) | Symbol |
|---|---|
| +10.0 MiB | `google.golang.org/grpc/internal/xds/resolver.(*xdsResolver).sendNewServiceConfig` |
| +10.0 MiB | `google.golang.org/grpc/internal/resolver/dns.(*dnsResolver).lookup` |
| +9.2 MiB  | `encoding/json.(*decodeState).literalStore` (downstream of xDS response parsing) |
| +9.2 MiB  | `google.golang.org/grpc/internal/xds/resolver.(*xdsResolver).newConfigSelector` |
| +7.5 MiB  | `google.golang.org/grpc/balancer/rls/internal/keys.MakeBuilderMap` |
| +7.2 MiB  | `reflect.mapassign_faststr0` (xDS map updates) |
| +6.7 MiB  | `google.golang.org/grpc/internal/grpcsync.NewCallbackSerializer` |
| +6.1 MiB  | `net/http.(*Transport).queueForIdleConn` (auth library HTTP client pool) |
| +4.6 MiB  | `google.golang.org/grpc/internal/xds/xdsdepmgr.(*DependencyManager).populateClusterConfigLocked` |
| +4.6 MiB  | `google.golang.org/grpc/internal/buffer.NewUnbounded` |
| +4.6 MiB  | `google.golang.org/grpc.NewClient` |
| +4.1 MiB  | `crypto/internal/fips140/bigmod.(*Nat).montgomeryMul` (TLS handshake state) |
| +4.1 MiB  | `google.golang.org/grpc/internal/resolver/dns.(*dnsResolver).lookupHost` |

By cumulative cost the top frame is `grpc/internal/grpcsync.(*CallbackSerializer).run` at 63 MiB — this is the goroutine that processes xDS callbacks; the retained graph hangs off of it. The auth library's `cloud.google.com/go/auth.(*cachedTokenProvider)` also retains ~24 MiB cumulative.

The bigtable layer itself does not appear in the diff: connection close paths (`waitForDrainAndClose`, the `*BigtableConn` wrapper, etc.) release cleanly. **The retention is entirely inside grpc-go's xDS and RLS subsystems** plus a smaller fraction in the auth library's token / HTTP idle pool — exactly the family the original issue's `(*adsStreamImpl).runner` traces pointed at.

## Reproducing this run

```bash
git clone https://github.com/sushanb/bigtable-recycle-repro.git
cd bigtable-recycle-repro
go build -o /tmp/recycle-repro .

# Detached so it survives Claude / SSH disconnect
cat > /tmp/run-repro.sh <<'BASH'
#!/bin/bash
set -u
MINUTES=${1:-60}
mkdir -p /tmp/heap
/tmp/recycle-repro -channels=50 -ping-interval=5s -recycle-interval=30s \
  -stats-interval=60s -project=YOUR_PROJECT -instance=YOUR_INSTANCE \
  -pprof-addr=localhost:16080 > /tmp/repro.out 2>&1 &
PID=$!
sleep 2 ; curl -s "http://localhost:16080/debug/pprof/heap" -o /tmp/heap/heap-t0.pb.gz
for i in $(seq 1 "$MINUTES"); do
  sleep 60
  curl -s "http://localhost:16080/debug/pprof/heap" -o "/tmp/heap/heap-t${i}.pb.gz"
done
kill "$PID"
BASH
chmod +x /tmp/run-repro.sh
setsid nohup /tmp/run-repro.sh 60 > /tmp/run-repro.log 2>&1 < /dev/null &
```

Watch progress with `tail -f /tmp/run-repro.log` and `grep 'stats t=' /tmp/repro.out`.
