# Hardy Application v1 gRPC delivery benchmark

This manual benchmark measures when the client can use a verified 4 KiB status reply while it reads three still-useful 20 MB archives. It uses wall-clock pacing to measure how fast all 60 MB of archive payload reach the reader.

## Results

These are the midpoint runs with three archives ahead, eight paired trials per comparison. MB denotes 1,000,000 bytes.

| Build and registration | Verified status, median | Status RPC close, median | Archive goodput, median | Status by 100 ms |
| --- | ---: | ---: | ---: | ---: |
| Stock v1, shared serial | 296.178 ms | 296.245 ms | 123.778 MB/s | 0/8 |
| Stock v1, separate serial | 0.571 ms | 0.678 ms | 122.849 MB/s | 8/8 |
| Lab v1, shared two lanes | 134.125 ms | 134.489 ms | 219.197 MB/s | 0/8 |
| Lab v1, separate serial | 0.908 ms | 1.059 ms | 218.352 MB/s | 8/8 |

The 100 ms threshold is an illustrative client latency budget. On stock v1, separation improved paired median status latency by 295.478 ms and changed paired median archive goodput by −0.562 MB/s (range −2.088 to +0.306). The corresponding lab results at two total slots were 133.343 ms faster and −0.490 MB/s (range −3.626 to +1.233). Every mixed trial verified all 60 MB. With one archive ahead at midpoint and two total slots, status medians were 0.735 ms shared and 0.760 ms separate. [Full matrix, with ranges](summary.txt)

Reported goodput varies by scenario. For example, one stock shared start-phase trial with three archives ahead took 387.859 ms to verify status and achieved 112.282 MB/s. One stock separate midpoint trial with one archive ahead achieved 131.964 MB/s. Each client-side timing milestone is preserved in the logs. [Stock log](stock.log) · [Lab log](lab.log)

## Method and scope

- The fixture runs the real server and a generated gRPC client on loopback, on a single shared HTTP/2 channel. It submits valid bundles through local BPA ingress. All arms use memory storage and the same client reader policy. The client reads one archive payload at a time, paces cumulative bytes at a nominal 230 MB/s, and releases the reader before sending Ack.
- The status is offered after either 1 MB or 10 MB of the first archive is read. The first archive pauses while the fixture admits the status, and while it admits two further archives in the three-ahead arm. The three-ahead case establishes admission order. In the matched shared two-lane midpoint arm, both archive announcements had reached the fixture before status submission in 3 of 8 trials. Lane occupancy at submission was uninstrumented.
- Status timing begins at local ingress submission. The trace records Subscribe announcement, first payload, verification of the complete payload at the final chunk, and Receive RPC close after the client sends Ack. RPC close is an observable transport milestone. Archive goodput covers first archive submission through final verified and paced archive delivery, including the pause. The status clock begins after the pre-submission part of that pause. In the stock shared one-ahead runs, status RPC close followed complete status by 34.832 to 41.966 ms. That delay was measured without isolating its cause.
- Early exploratory trials stalled when the client opened extra archive Receive streams before acquiring the shared reader or explicitly waited for a second announcement while the first archive was paused. The measured fixture acquires the reader before opening an archive Receive and samples announcements already received without waiting for a second one. The results apply to that collection policy.
- Stock means #741 with the standalone fixture added. The shared serial arm has one delivery slot and the separate serial arm has two. The lab uses the same #741 v1 protobuf and service on the #810 BPA with a server-side fixture mapping for the two-lane registration. Application v1 exposes no delivery lane setting on its registration message. The lab patch assembles the two revisions for this test. The builds resolve different transport dependency versions, so all reported changes compare arms within a build. The replay characterizes loopback application delivery. It supplies no estimate of contact throughput.

## Run the demo

From a local clone of Hardy, set `DEMO` to the absolute path of this directory. The captured run used Rust 1.100.1 and protoc 37.0. All commands use the locked dependency graph, and the fixture binds an operating system-assigned loopback port. [Hardy](https://github.com/ricktaylor/hardy)

```sh
git fetch https://github.com/ricktaylor/hardy.git refs/pull/741/head refs/pull/810/head
git worktree add --detach v1-stock fb715f82fab935210cef5ac51d861d13b6393c50
cp "$DEMO/grpc_contention.rs" v1-stock/proto/tests/
(
  cd v1-stock &&
    CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_OPT_LEVEL=2 cargo test --locked \
      -p hardy-proto --all-features --test grpc_contention \
      -- --exact grpc_application_contention --nocapture
) > stock.log
python3 "$DEMO/summarize.py" stock.log
```

For the equal-slot comparison, build the separately pinned lab assembly.

```sh
git worktree add --detach v1-lanes 248f71f83675259e6369df7de90931466e2af388
mkdir v1-lanes/proto-v1
git archive fb715f82fab935210cef5ac51d861d13b6393c50:proto | tar -x -C v1-lanes/proto-v1
git -C v1-lanes apply "$DEMO/lab-assembly.patch"
cp "$DEMO/grpc_contention.rs" v1-lanes/proto-v1/tests/
(
  cd v1-lanes &&
    CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_OPT_LEVEL=2 HARDY_EXPERIMENTAL_V1_LANES=1 \
      cargo test --locked -p hardy-proto-v1 --all-features --test grpc_contention \
      -- --exact grpc_application_contention --nocapture
) > lab.log
python3 "$DEMO/summarize.py" stock.log --lab lab.log
```

The replay asserts the payload and bundle identities, checks that the client completes each expected delivery once, and bounds each trial. The summarizer requires a passing replay, all expected trial rows, valid client milestone ordering, and archive goodput consistent with the verified bytes and elapsed time.

The recorded runs passed all 72 stock and 136 lab observations. The existing Application suite at the stock revision passed 45 tests with one test marked ignored.
