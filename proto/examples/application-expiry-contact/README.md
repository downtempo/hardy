# An expired reply competes with a live reply

This manual replay runs two native Hardy Bundle Processing Agents locally and paces the emulated contact in wall-clock time. The sender queues a 20,000,000-byte reply while the return peer is unavailable. The request has a two-second lifetime and the reply waits 1.5 seconds before submission. Each of two lifetime calculations runs with and without the absolute expiry bound. The original calculation retains the two seconds. The fresh calculation allocates the reply payload first, then computes the remaining whole milliseconds immediately before calling Hardy. The replay decodes the queued primary block and records the requested and encoded lifetimes and the wire expiry relative to the request deadline.

The return peer opens about 100 ms after the older request expires. The emulated contact lasts 1.8 seconds on one nonpreemptive lane at 20 MB/s. A 4,096-byte live response is submitted 250 ms into the contact with an application deadline at 650 ms. It has the same three-second bundle lifetime in every arm, which lets the receiving application observe a late arrival. The fixture uses synthetic bundle application data and deadlines.

The adapter charges each completed transfer for its serialized BPv7 byte length. A transfer needs room to fit in the remaining window. The adapter dispatches complete bundles into the receiving Hardy BPA. Its Application callback buffers the payload and records the time. The test matches the delivered bundle ID and checks every payload byte. The same adapter runs in all arms. The measured arrival times include local processing. The pacing models a single serial link without partial transfer, physical propagation or contention from other traffic.

The live-only control checks that the deadline can be met when the lane is free. The original relative-lifetime control with a 1,650 ms deadline checks that the same contact can deliver both bundles when the live reply has enough slack. The contact opens about 100 ms after the older request's deadline. Both lifetime calculations use the same application wait. The benchmark uses the in-process Application API and measures delivery in one fixed contact schedule, with only native processing between the last lifetime calculation and bundle creation in Hardy.

## Run locally

Use Hardy [`fb715f82fab9`](https://github.com/ricktaylor/hardy/commit/fb715f82fab935210cef5ac51d861d13b6393c50) and the [v1 expiry patch](expiry.patch). From a disposable Hardy checkout at that revision, set `DEMO` to the absolute directory containing this page, then run the commands below.

```sh
git apply "$DEMO/expiry.patch"
cp "$DEMO/contact_competition.rs" bpa/tests/
cargo test --locked -p hardy-bpa --test contact_competition -- --exact contact_competition --nocapture
```

The source runs six arms and prints one CSV row per arm, followed by the test result. Times are milliseconds from modeled contact opening unless the column says otherwise. `NaN` means the live-only arm has no old reply. [Source](contact_competition.rs) · [Observed runs](results.csv)

## Recorded comparison

Three local repetitions used the same fixture. The cutoff for the four matched cases was 650 ms after contact opening.

| Lifetime submitted | Absolute bound | Live replies verified by cutoff | Stale bytes sent per run |
| --- | --- | ---: | ---: |
| Original | No | 0 of 3 | 20,000,082 |
| Original | Yes | 3 of 3 | 0 |
| Fresh | No | 3 of 3 | 0 |
| Fresh | Yes | 3 of 3 | 0 |

The bound left the freshly requested lifetime unchanged in all three fresh bounded runs. The live-only and longer-deadline controls also met their respective cutoffs in all three runs. One fresh bounded repetition was slower and still met the cutoff by 256.948 ms. Wall-clock jitter and the small sample limit this comparison to cutoff outcomes and stale bytes. An integrator case with appreciable delay after the client commits the lifetime would test where the bound adds value over refreshing the lifetime.
