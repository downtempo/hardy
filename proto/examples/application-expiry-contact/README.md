# An expired reply competes with a live reply

This manual replay runs two native Hardy Bundle Processing Agents locally and paces the emulated contact in wall-clock time. The sender queues a 20,000,000-byte reply before its request deadline, while the return peer is unavailable. It computes a two-second relative lifetime, waits 1.5 seconds before submitting the reply, and offers the same lifetime to Hardy in both cases. In the bounded case, the sender also supplies the original request deadline. The replay decodes the bytes in sender storage to verify the reply was accepted and the wire expiry differs as intended.

The return peer opens about 100 ms after the older request expires. The emulated contact lasts 1.8 seconds on one nonpreemptive lane at 20 MB/s. A 4,096-byte live response is submitted 250 ms into the contact with an application deadline at 650 ms. It has the same three-second bundle lifetime in every arm, which lets the receiving application observe a late arrival. The fixture uses synthetic bundle application data and deadlines.

The adapter charges each completed transfer for its serialized BPv7 byte length. A transfer needs room to fit in the remaining window. The adapter dispatches complete bundles into the receiving Hardy BPA. Its Application callback buffers the payload and records the time. The test matches the delivered bundle ID and checks every payload byte. The same adapter runs in all arms. The measured arrival times include local processing. The pacing models a single serial link without partial transfer, physical propagation or contention from other traffic.

The live-only control checks the deadline can be met when the lane is free. The relative-only control with a 1,650 ms deadline checks that the same contact still delivers both bundles when the live reply has enough slack. The narrow baseline checks that the stale bundle alone requires more serialization time than the live request can tolerate.

## Run locally

Use Hardy [`fb715f82fab9`](https://github.com/ricktaylor/hardy/commit/fb715f82fab935210cef5ac51d861d13b6393c50) and the [v1 expiry patch](expiry.patch). From a disposable Hardy checkout at that revision, set `DEMO` to the absolute directory containing this page, then run the commands below.

```sh
git apply "$DEMO/expiry.patch"
cp "$DEMO/contact_competition.rs" bpa/tests/
cargo test --locked -p hardy-bpa --test contact_competition -- --exact contact_competition --nocapture
```

The source runs all four arms and prints one CSV row per arm, followed by the test result. Times are milliseconds from modeled contact opening unless the column says otherwise. `NaN` means the live-only arm has no old reply whose expiry can be decoded. [Source](contact_competition.rs) · [Observed runs](results.csv)
