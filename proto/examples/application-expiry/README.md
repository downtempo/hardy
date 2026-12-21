# Application send expiry replay

Run the same synthetic request scenario through stock and capped Hardy and compare their outgoing BPv7 primary blocks. The replay tests the expiry rule in [HTTP-over-BP draft §7.4](https://www.ietf.org/archive/id/draft-taylor-dtn-http-over-bp-00.html#section-7.4) on one clocked host. It uses Binary HTTP as the payload. HTTP cache age and delivery to another node are outside this fixture.

## Run

From the Hardy repository root, use stable Rust, `protoc`, and Python 3.13. The stock worktree and the preview build use the same upstream base.

```sh
git worktree add --detach ../hardy-stock 97533b6f28f90dc7497631f9c8976ee63b868ad7
cargo build --locked --manifest-path ../hardy-stock/Cargo.toml -p hardy-bpa-server --no-default-features --features grpc
cargo build --locked -p hardy-bpa-server --no-default-features --features grpc

python3.13 -m venv proto/examples/application-expiry/.venv
proto/examples/application-expiry/.venv/bin/python -m pip install grpcio==1.85.1 protobuf==7.34.1 typing-extensions==4.13.0 cbor2==5.8.0 pyD3TN==0.15.2

protoc -I ../hardy-stock/proto --descriptor_set_out=proto/examples/application-expiry/api.pb --include_imports ../hardy-stock/proto/service.proto ../hardy-stock/proto/cla.proto
protoc -I proto --descriptor_set_out=proto/examples/application-expiry/api-cap.pb --include_imports proto/service.proto proto/cla.proto

proto/examples/application-expiry/.venv/bin/python -B proto/examples/application-expiry/cap_demo.py ../hardy-stock/target/debug/hardy-bpa-server target/debug/hardy-bpa-server > proto/examples/application-expiry/replay.json
```

## Read the capture

The harness delays the client handoff by about 500 ms in the stock and capped cases, then computes expiry from the serialized creation time and lifetime. The stock reply is expected to expire later than its request when the hold exceeds the 250 ms reserve. The capped reply must expire by the request's deadline. Timing values can vary on replay.

The capture records each synthetic request, the Application delivery and send, the result, and the CLA offer when applicable. Accepted bundle IDs are matched against the serialized primary blocks. For rejected sends, no offer was observed before the peer removal acknowledgement.

In the [saved capture](capture.json), the stock reply expires 252 ms after the request and the capped reply expires 1 ms before the request. A shorter 800 ms lifetime and an uncapped send keep their requested lifetimes. The other cases record rejection for an elapsed cap, an old server, a missing option bit, and a timestamp outside the protobuf range.

```sh
cd proto/examples/application-expiry
jq -r '.cases["cap-after-queue"].send_hex' capture.json | xxd -r -p | protoc --descriptor_set_in=api-cap.pb --decode=service.AppToBpa
jq -r '.cases["cap-after-queue"].forward_hex' capture.json | xxd -r -p | protoc --descriptor_set_in=api-cap.pb --decode=cla.BpaToCla
```

The deliberate delay belongs to this manual replay. The Rust regressions check the expiry rule through the BPA and gRPC Application paths with assertions on the serialized lifetime or the exact expiry received by the sink.
