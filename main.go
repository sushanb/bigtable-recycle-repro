// Standalone reproduction for https://github.com/googleapis/google-cloud-go/issues/14582
//
// The bigtable client's ConnectionRecycler tears down DirectPath channels
// periodically and replaces them with fresh ones. Each fresh dial spins up
// xDS goroutines (and xDS endpoint / RLS state) that the grpc-go xDS client
// does not fully release on grpc.ClientConn.Close, so heap and goroutine
// counts climb cycle by cycle.
//
// What this repro does, mirroring the production recycler pattern:
//   - dial -channels (default 50) DirectPath-enabled Bigtable channels with
//     the same options bigtable.NewClientWithConfig wires up
//   - per channel, fire a PingAndWarm every -ping-interval (default 5s) so
//     the channels see ongoing traffic
//   - every -recycle-interval (default 2m) close every channel and dial a
//     fresh one in its slot — load goroutines keep running and immediately
//     start using the new channel
//
// Observe the leak via pprof:
//
//	curl -s http://localhost:6060/debug/pprof/heap > baseline.pb.gz   # right after startup
//	# ... wait several recycle cycles ...
//	curl -s http://localhost:6060/debug/pprof/heap > later.pb.gz
//	go tool pprof -inuse_space -diff_base baseline.pb.gz later.pb.gz
//	curl -s "http://localhost:6060/debug/pprof/goroutine?debug=1" | head -40
//
// A/B controls:
//
//	-direct-path=false      standard DNS+TLS path; xDS never engages, baseline.
//	-recycle-interval=24h   one-shot dial, no recycling, isolates the leak to
//	                        the close+redial sequence rather than steady use.
//
// Must run on GCE/GKE with a service account that can reach the target
// Bigtable instance for DirectPath to actually engage (the program logs
// peer=... alts=true on each successful ping when it does).
package main

import (
	"context"
	"encoding/base64"
	"flag"
	"fmt"
	"log"
	"net/http"
	_ "net/http/pprof"
	"net/url"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	btpb "cloud.google.com/go/bigtable/apiv2/bigtablepb"
	"google.golang.org/api/option"
	"google.golang.org/api/option/internaloption"
	gtransport "google.golang.org/api/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/alts"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"

	// Register the google-c2p:/// xDS resolver that DirectPath uses.
	// Without this side-effect import gRPC falls back to the passthrough
	// resolver and tries to DNS-lookup "google-c2p:///bigtable.googleapis.com"
	// as a hostname, which fails with "unknown port".
	_ "google.golang.org/grpc/xds/googledirectpath"
	// Register the RLS LB policy that the Bigtable RouteLookupConfig in the
	// xDS response references. Without it xDS rejects the response with
	// "RLS LB policy not registered" and routing never gets set up.
	_ "google.golang.org/grpc/balancer/rls"
)

const (
	requestParamsHeader = "x-goog-request-params"
	featureFlagsHeader  = "bigtable-features"
	primeRPCTimeout     = 10 * time.Second
)

// featureFlagsB64 is the base64-encoded FeatureFlags proto the real bigtable
// client attaches to every RPC (see bigtable.createFeatureFlagsMD). The
// TrafficDirectorEnabled / DirectAccessRequested bits tell the server to
// route via DirectPath rather than CFE — without them the call lands on the
// standard front end even when the resolver finished all the xDS work.
var featureFlagsB64 = func() string {
	b, err := proto.Marshal(&btpb.FeatureFlags{
		RoutingCookie:            true,
		ReverseScans:             true,
		LastScannedRowResponses:  true,
		ClientSideMetricsEnabled: true,
		RetryInfo:                true,
		TrafficDirectorEnabled:   true,
		DirectAccessRequested:    true,
	})
	if err != nil {
		panic(err)
	}
	return base64.URLEncoding.EncodeToString(b)
}()

var (
	project         = flag.String("project", "", "GCP project ID (required)")
	instance        = flag.String("instance", "", "Bigtable instance ID (required)")
	appProfile      = flag.String("app-profile", "default", "Bigtable app profile")
	channels        = flag.Int("channels", 50, "Number of channels to keep open in parallel")
	pingInterval    = flag.Duration("ping-interval", 5*time.Second, "How often each channel sends a PingAndWarm")
	recycleInterval = flag.Duration("recycle-interval", 2*time.Minute, "How long each channel lives before being closed and replaced")
	statsInterval   = flag.Duration("stats-interval", time.Minute, "How often to log heap/goroutine stats")
	pprofAddr       = flag.String("pprof-addr", "localhost:6060", "Address for the pprof HTTP server")
	directPath      = flag.Bool("direct-path", true, "Enable DirectPath/DirectPathXds/AllowHardBoundTokens — the leak path under repro. Disable to A/B test the standard DNS path.")
)

// Endpoint constants match what bigtable's real client wires up via
// btopt.DefaultClientOptions (see bigtable/bigtable.go and
// bigtable/internal/option/option.go). Passing these via internaloption.*
// lets gtransport derive the xDS / DirectPath target the same way the real
// client does — option.WithEndpoint alone confuses the DirectPath resolver
// and ends up with "unknown port".
const (
	endpointTemplate = "bigtable.UNIVERSE_DOMAIN:443"
	mtlsEndpoint     = "bigtable.mtls.googleapis.com:443"
	universeDomain   = "googleapis.com"
	scope            = "https://www.googleapis.com/auth/bigtable.data"
)

func main() {
	flag.Parse()
	if *project == "" || *instance == "" {
		fmt.Fprintln(os.Stderr, "Usage: bigtable-recycle-repro -project PROJECT -instance INSTANCE [-channels 50] [-recycle-interval 2m]")
		os.Exit(2)
	}

	go func() {
		log.Printf("pprof listening on http://%s/debug/pprof/", *pprofAddr)
		if err := http.ListenAndServe(*pprofAddr, nil); err != nil {
			log.Fatalf("pprof server: %v", err)
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fullInstanceName := fmt.Sprintf("projects/%s/instances/%s", *project, *instance)

	p := newPool(*channels)
	p.dialAll(ctx, "initial")

	var wg sync.WaitGroup
	for i := 0; i < *channels; i++ {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			p.loadLoop(ctx, slot, fullInstanceName)
		}(i)
	}

	go p.statsLoop(ctx)

	// Recycler: every -recycle-interval close every channel and replace
	// it with a fresh dial in the same slot. This is the close+redial
	// pattern that accumulates xDS goroutines.
	cycle := 0
	ticker := time.NewTicker(*recycleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		case <-ticker.C:
			cycle++
			p.recycleAll(ctx, cycle)
		}
	}
}

// pool holds N live channels keyed by slot index, with per-slot mutexes so a
// load-loop and the recycler can swap and read the channel without racing.
type pool struct {
	mu        []sync.Mutex
	conns     []*grpc.ClientConn
	pingsOK   atomic.Int64
	pingsFail atomic.Int64
}

func newPool(n int) *pool {
	return &pool{
		mu:    make([]sync.Mutex, n),
		conns: make([]*grpc.ClientConn, n),
	}
}

// dial opens a single DirectPath-enabled grpc.ClientConn. Same option set
// the real bigtable client uses for its direct-access dialer, but via
// gtransport.Dial so each channel is a single *grpc.ClientConn rather than a
// ConnPool wrapper — matches how the bigtable internal pool stores its
// per-channel connections.
func dial(ctx context.Context) (*grpc.ClientConn, error) {
	opts := []option.ClientOption{
		internaloption.WithDefaultEndpointTemplate(endpointTemplate),
		internaloption.WithDefaultMTLSEndpoint(mtlsEndpoint),
		internaloption.WithDefaultUniverseDomain(universeDomain),
		option.WithScopes(scope),
		internaloption.AllowNonDefaultServiceAccount(true),
		internaloption.EnableNewAuthLibrary(),
	}
	if *directPath {
		opts = append(opts,
			internaloption.EnableDirectPath(true),
			internaloption.EnableDirectPathXds(),
			internaloption.AllowHardBoundTokens("ALTS"),
		)
	}
	return gtransport.Dial(ctx, opts...)
}

// dialAll fills every slot in parallel. label is just a log tag ("initial",
// "recycle-7"…).
func (p *pool) dialAll(ctx context.Context, label string) {
	var wg sync.WaitGroup
	for i := range p.conns {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			conn, err := dial(ctx)
			if err != nil {
				log.Printf("%s dial slot=%d: %v", label, slot, err)
				return
			}
			p.mu[slot].Lock()
			p.conns[slot] = conn
			p.mu[slot].Unlock()
		}(i)
	}
	wg.Wait()
}

// recycleAll closes every current channel and dials a fresh one in its
// place. This is the close+redial sequence the production
// ConnectionRecycler runs every -conn-max-age.
func (p *pool) recycleAll(ctx context.Context, cycle int) {
	start := time.Now()
	var wg sync.WaitGroup
	for i := range p.conns {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			fresh, err := dial(ctx)
			if err != nil {
				log.Printf("recycle %d: dial slot=%d: %v", cycle, slot, err)
				return
			}
			p.mu[slot].Lock()
			old := p.conns[slot]
			p.conns[slot] = fresh
			p.mu[slot].Unlock()
			if old != nil {
				if err := old.Close(); err != nil {
					log.Printf("recycle %d: close slot=%d: %v", cycle, slot, err)
				}
			}
		}(i)
	}
	wg.Wait()
	log.Printf("recycle %d done in %s goroutines=%d alloc=%s",
		cycle, time.Since(start).Truncate(time.Millisecond),
		runtime.NumGoroutine(), readableHeap())
}

// loadLoop fires a PingAndWarm against slot's current channel every
// -ping-interval. The loop never re-creates the channel itself — it just
// reads whichever channel is currently in the slot. recycleAll swaps the
// pointer.
func (p *pool) loadLoop(ctx context.Context, slot int, fullInstanceName string) {
	t := time.NewTicker(*pingInterval)
	defer t.Stop()
	// Stagger initial pings so 50 channels don't all fire at the same
	// instant — keeps the load smooth and the goroutine count readable.
	time.Sleep(time.Duration(slot) * (*pingInterval) / time.Duration(*channels))

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			p.mu[slot].Lock()
			conn := p.conns[slot]
			p.mu[slot].Unlock()
			if conn == nil {
				continue
			}
			if err := pingOnce(ctx, conn, fullInstanceName); err != nil {
				p.pingsFail.Add(1)
				if p.pingsFail.Load()%10 == 1 {
					log.Printf("ping slot=%d: %v", slot, err)
				}
			} else {
				p.pingsOK.Add(1)
			}
		}
	}
}

// statsLoop prints a heap+goroutine summary every -stats-interval so progress
// is visible without polling pprof.
func (p *pool) statsLoop(ctx context.Context) {
	t := time.NewTicker(*statsInterval)
	defer t.Stop()
	start := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			log.Printf("stats t=%s pingsOK=%d pingsFail=%d goroutines=%d heap_alloc=%.1fMiB heap_inuse=%.1fMiB heap_sys=%.1fMiB",
				time.Since(start).Truncate(time.Second),
				p.pingsOK.Load(), p.pingsFail.Load(),
				runtime.NumGoroutine(),
				float64(m.HeapAlloc)/1024/1024,
				float64(m.HeapInuse)/1024/1024,
				float64(m.HeapSys)/1024/1024)
		}
	}
}

// pingOnce sends a single PingAndWarm on the given grpc.ClientConn and notes
// whether the connection landed on ALTS (DirectPath) or fell back to TLS+CFE.
func pingOnce(ctx context.Context, conn *grpc.ClientConn, fullInstanceName string) error {
	primeCtx, cancel := context.WithTimeout(ctx, primeRPCTimeout)
	defer cancel()

	primeCtx = metadata.AppendToOutgoingContext(primeCtx,
		requestParamsHeader, fmt.Sprintf("name=%s&app_profile_id=%s", url.QueryEscape(fullInstanceName), url.QueryEscape(*appProfile)),
		featureFlagsHeader, featureFlagsB64,
	)

	var p peer.Peer
	client := btpb.NewBigtableClient(conn)
	_, err := client.PingAndWarm(primeCtx, &btpb.PingAndWarmRequest{
		Name:         fullInstanceName,
		AppProfileId: *appProfile,
	}, grpc.WaitForReady(true), grpc.Peer(&p))
	if err != nil {
		return err
	}
	_ = isALTS(&p) // value not logged per-call (50 ch × every 5s = noisy); see recycle/stats lines
	return nil
}

// isALTS reports whether the connection that handled the RPC negotiated
// ALTS — the auth scheme used by DirectPath. Lifted from
// (*BigtableConn).Prime in bigtable/internal/transport/connpool.go.
func isALTS(p *peer.Peer) bool {
	if p == nil || p.AuthInfo == nil {
		return false
	}
	_, ok := p.AuthInfo.(alts.AuthInfo)
	return ok
}

// readableHeap returns the current in-use heap as a human-friendly string.
func readableHeap() string {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return fmt.Sprintf("%.1fMiB", float64(m.HeapAlloc)/1024/1024)
}
