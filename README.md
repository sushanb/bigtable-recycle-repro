# bigtable-recycle-repro

Standalone reproduction for **[googleapis/google-cloud-go#14582](https://github.com/googleapis/google-cloud-go/issues/14582)** — DirectPath xDS state retained when `bigtable.Client`'s connection recycler closes and redials channels.

The bigtable client's `ConnectionRecycler` periodically tears down DirectPath channels and replaces them with fresh ones. Each fresh dial spins up xDS goroutines plus xDS route-config / endpoint / RLS state inside grpc-go that **does not fully release on `grpc.ClientConn.Close()`** — so `heap_sys` and `heap_inuse` climb cycle after cycle.

This program mimics the recycler pattern without the rest of the bigtable client surface:

1. Dial `-channels` (default 50) DirectPath-enabled Bigtable channels, with the same option set `bigtable.NewClientWithConfig` wires up for its direct-access dialer.
2. Per channel, fire a `PingAndWarm` every `-ping-interval` (default 5 s) so the channel sees ongoing traffic.
3. Every `-recycle-interval` (default 2 min) close every channel and dial a fresh one in its slot — load goroutines keep running and start using the new channel immediately.

The leak shows up as a monotonic climb in `runtime.MemStats.HeapSys` (memory the runtime got from the OS but cannot release because something pins it). Goroutine count stays flat — each recycle closes ~50 goroutines and spawns ~50 new ones — so this leak is in retained heap, not goroutine leaks.

## Prerequisites

### A GCE VM

DirectPath requires the client to run on Google infrastructure. Other environments fall back to standard TLS+CFE and the leak does not engage (the xDS resolver only does meaningful work when DirectPath bootstrap succeeds).

For a fresh repro VM:

```bash
gcloud compute instances create bigtable-leak-repro \
  --zone=us-central1-a \
  --machine-type=e2-standard-4 \
  --image-family=debian-12 \
  --image-project=debian-cloud \
  --scopes=cloud-platform
```

`--scopes=cloud-platform` is the lazy default; in production set a service account with just `roles/bigtable.user` on the target instance.

### A Bigtable instance

Any instance reachable by the VM's service account works. The repro only sends `PingAndWarm`, so no schema is required and the instance is never written to.

DirectPath works **same-region or cross-region** — even cross-region falls back through the xDS resolver, which is enough to trigger the leak. The screenshots in the original issue and this repo were captured from a `us-central1-a` VM hitting a `sushanb-singapore` Bigtable instance.

### Go 1.25+

```bash
# On a fresh Debian 12 VM:
sudo apt-get update
sudo apt-get install -y golang-go git
# Confirm version is >= 1.25:
go version
```

If your distro's `golang-go` is older, install from the upstream tarball (`https://go.dev/dl/`) and put it on `$PATH`.

### Application Default Credentials

On GCE the VM service account is used automatically — no extra setup needed. If you are running off-VM (not recommended, see above):

```bash
gcloud auth application-default login
```

## Build & run

```bash
git clone https://github.com/sushanb/bigtable-recycle-repro.git
cd bigtable-recycle-repro
go build -o /tmp/recycle-repro .

/tmp/recycle-repro \
  -project=YOUR_PROJECT \
  -instance=YOUR_INSTANCE \
  -channels=50 \
  -ping-interval=5s \
  -recycle-interval=30s \
  -stats-interval=60s \
  -pprof-addr=localhost:6060
```

On startup the program logs each new conn's `peer=...` and whether the channel landed on ALTS (DirectPath) or TLS+CFE. You should see something like:

```
recycle 1 done in 74ms goroutines=478 alloc=42.4MiB
stats t=1m0s pingsOK=500 pingsFail=50 goroutines=1525 heap_alloc=55.8MiB heap_inuse=72.0MiB heap_sys=81.4MiB
```

`pingsFail=50` (≈ channels) per recycle is normal: pings in flight when a channel is closed return `Canceled: grpc: the client connection is closing`. Successful pings still go through on the freshly dialed channel.

## Observing the leak

Capture a heap profile right after startup and another after ~10 minutes, then diff them:

```bash
# right after the program starts
curl -s http://localhost:6060/debug/pprof/heap > /tmp/baseline.pb.gz

# wait at least 10 min (20+ recycles at 30s interval)
sleep 600

# again
curl -s http://localhost:6060/debug/pprof/heap > /tmp/later.pb.gz

go tool pprof -inuse_space -diff_base /tmp/baseline.pb.gz /tmp/later.pb.gz
# (pprof) top
# (pprof) list applyRouteConfigUpdateLocked
```

A typical 10-minute window (50 channels, recycle every 30 s) on a `us-central1-a` VM looked like this:

| t | pings OK | goroutines | heap_alloc | heap_inuse | heap_sys |
|---|---|---|---|---|---|
| 1 min | 500 | 1525 | 55.8 MiB | 72.0 MiB | 81.4 MiB |
| 5 min | 2500 | 1574 | 93.7 MiB | 104.6 MiB | 119.9 MiB |
| 10 min | 5001 | 1579 | 61.0 MiB | 106.3 MiB | **137.4 MiB** |

`heap_sys` grew from **81 MiB → 137 MiB** (+56 MiB, +69 %). `heap_alloc` oscillates because GC runs between samples — `heap_sys` is the cleaner signal because it only grows when the runtime cannot release pages back to the OS.

`pprof -diff_base` shows the growth concentrated in grpc-go's xDS subsystem:

| Δ inuse | symbol |
|---|---|
| +2.0 MiB | `google.golang.org/grpc/internal/xds/xdsdepmgr.(*DependencyManager).applyRouteConfigUpdateLocked` |
| +2.0 MiB | `google.golang.org/grpc/internal/grpcsync.NewCallbackSerializer` |
| +1.5 MiB | `google.golang.org/grpc/internal/xds/resolver.(*xdsResolver).sendNewServiceConfig` |
| +1.5 MiB | `google.golang.org/grpc/balancer/rls/internal/keys.MakeBuilderMap` |
| +1.5 MiB | `slices.Clone[...resolver.Address...]` (xDS endpoint list copies) |

These match the symbols in the original issue's heap traces (`xds/xdsclient/xdsresource.parseEndpoints`, `(*adsStreamImpl).runner`).

## A/B controls

The same program isolates the leak with a flag flip:

| Flag | Effect | Heap behavior |
|---|---|---|
| `-direct-path=false` | Disables `EnableDirectPath` / `EnableDirectPathXds` / `AllowHardBoundTokens` — falls back to standard DNS+TLS | `heap_sys` stays flat. Confirms the leak is on the DirectPath path. |
| `-recycle-interval=24h` | Effectively no recycling — one dial, sustained pings | `heap_sys` stays flat. Confirms the leak is in `Close()`+redial, not in steady-state use. |
| `-channels=1` | Single channel | Leak is much slower; useful for getting a small profile that's easier to read in pprof. |
| `-channels=200` | Stress | Leak is much faster; useful when you want to OOM a VM in minutes to demonstrate the problem to a skeptic. |

## What the program does NOT reproduce

This repro is intentionally narrow: it stresses **just** the close+redial sequence on a DirectPath channel. It does not reconstruct:

- the full `BigtableChannelPool` (per-conn load tracking, draining, dynamic scaling),
- the `ConnectionRecycler`'s staggered per-conn replacement logic,
- the `MetricsReporter` and OTel pipeline.

That's deliberate. If the leak still showed up when you wrapped a `BigtableChannelPool` around this, the next question would be "is it in the bigtable pool or in grpc-go?" — and the repro would not answer it. Stripping back to a bare `grpc.ClientConn` rules out the bigtable layer and points unambiguously at grpc-go's xDS subsystem.

## Mitigations already in bigtable v1.49.0+

The bigtable client has shipped the conservative mitigation:

- `DisableConnectionRecycler` and `DisableDynamicChannelPool` default to **true** in v1.49.0+ (see [#19945](https://github.com/googleapis/google-cloud-go/pull/19945)). With recycling off, the close+redial path is never taken in steady state and the leak does not engage.
- For affected versions (1.46.0 – 1.48.0) the workaround is:
  ```go
  config := bigtable.ClientConfig{
      DisableConnectionRecycler: true,
  }
  client, _ := bigtable.NewClientWithConfig(ctx, project, instance, config, opts...)
  ```

The underlying grpc-go xDS retention bug remains to be fixed at the grpc-go layer.

## License

Apache 2.0. Portions of the dial-option setup and `PingAndWarm` request construction are adapted from [`google-cloud-go/bigtable`](https://github.com/googleapis/google-cloud-go/tree/main/bigtable), which is also Apache 2.0.
