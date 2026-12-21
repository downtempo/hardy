"""Check the prototype expiry cap through the native Application and CLA APIs."""

import argparse
import hashlib
import json
import secrets
import time
from base64 import urlsafe_b64decode
from pathlib import Path
from queue import Queue

import cbor2
import grpc
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
from pyd3tn.bundle7 import serialize_bundle7
from responder import GET, MS, require, respond, server

REQUIRE_EXPIRY = 0x40000000
DTN_EPOCH_MS = 946_684_800_000
DESTINATION = "ipn:110.45"
LOCAL = "ipn:120.46"
POOL = descriptor_pool.DescriptorPool()
for schema in descriptor_pb2.FileDescriptorSet.FromString(
    Path(__file__).with_name("api-cap.pb").read_bytes()
).file:
    POOL.Add(schema)


def message(type_name, **fields):
    cls = message_factory.GetMessageClass(POOL.FindMessageTypeByName(type_name))
    return cls(**fields)


def capture(address, case):
    app, cla = Queue(), Queue()
    timing = {}
    is_elapsed = case == "elapsed-cap"
    hold_ms = {
        "stock-after-queue": 500, "cap-after-queue": 500, "elapsed-cap": 2300,
    }.get(case, 0)
    expected_error = {
        "old-daemon": (3, "Invalid SendOptions"),
        "missing-flag": (3, "Invalid expiry option"),
        "elapsed-cap": (2, "Bundle dropped (LifetimeExpired)"),
        "before-timestamp-range": (3, "Invalid expiry timestamp"),
    }.get(case)

    def app_frames():
        for frame in iter(app.get, None):
            if message("service.AppToBpa").FromString(frame).HasField("send"):
                timing["dequeued_ns"] = time.monotonic_ns()
                if hold_ms:
                    time.sleep(hold_ms / 1000)
                timing["yielded_ns"] = time.monotonic_ns()
                timing["yielded_wall_ns"] = time.time_ns()
            yield frame

    def event(stream, message_type):
        raw = next(stream)
        return message(message_type).FromString(raw), raw.hex()

    with grpc.insecure_channel(address, options=[("grpc.enable_http_proxy", 0)]) as channel:
        try:
            grpc.channel_ready_future(channel).result(timeout=5)
            app.put(message("service.AppToBpa", register={"ipn": 46}).SerializeToString())
            apps = channel.stream_stream("/service.Application/Register")(
                app_frames(), timeout=15,
            )
            cla.put(message("cla.ClaToBpa", register={"name": "cap-demo"}).SerializeToString())
            peer = channel.stream_stream("/cla.Cla/Register")(iter(cla.get, None), timeout=15)
            require(event(apps, "service.BpaToApp")[0].register.endpoint_id == LOCAL,
                    "Unexpected application endpoint")
            require(event(peer, "cla.BpaToCla")[0].HasField("register"),
                    "CLA did not register")
            peer_address = {"address": b"return"}
            cla.put(message(
                "cla.ClaToBpa", msg_id=1,
                add_peer={"node_ids": ["ipn:110.0"], "address": peer_address},
            ).SerializeToString())
            require(event(peer, "cla.BpaToCla")[0].add_peer.added, "Peer did not register")

            correlation = secrets.token_bytes(16)
            request = serialize_bundle7(
                DESTINATION, LOCAL, cbor2.dumps([1, correlation, {}, GET]),
                creation_timestamp=int(time.time()), sequence_number=17,
                lifetime=2 if is_elapsed else 6,
            )
            primary, *request_blocks = cbor2.loads(request)
            (request_payload,) = [block[4] for block in request_blocks if block[0] == 1]
            deadline_ms = DTN_EPOCH_MS + primary[6][0] + primary[7]
            cla.put(message(
                "cla.ClaToBpa", msg_id=2, dispatch={"bundle": request},
            ).SerializeToString())
            verdict, verdict_hex = event(peer, "cla.BpaToCla")
            require(verdict.msg_id == 2 and verdict.dispatch.verdict == 1, "Request rejected")
            delivered, received_hex = event(apps, "service.BpaToApp")
            require(delivered.HasField("receive") and time.time_ns() < deadline_ms * MS,
                    "Request was not delivered while valid")
            require(
                cbor2.loads(urlsafe_b64decode(delivered.receive.bundle_id + "==="))
                == [primary[4], primary[6]]
                and delivered.receive.payload == request_payload,
                "Delivery did not match the injected request",
            )
            app.put(message(
                "service.AppToBpa", msg_id=delivered.msg_id, receive={},
            ).SerializeToString())
            reported, decision_ns, prepared = respond(delivered.receive)
            require(reported == deadline_ms * MS + primary[6][1],
                    "Callback expiry differs from Hardy's request expiry")
            lifetime = 800 if case == "shorter-ttl" else prepared.send.lifetime
            fields = {
                "destination": prepared.send.destination,
                "payload": prepared.send.payload,
                "lifetime": lifetime,
            }
            if case not in ("uncapped", "stock-after-queue"):
                # Use the callback, rounded down to the whole-millisecond BP deadline.
                cap_ms = reported // MS
                fields["expiry"] = {
                    "seconds": cap_ms // 1000,
                    "nanos": (cap_ms % 1000) * MS,
                }
                if case == "before-timestamp-range":
                    fields["expiry"] = {"seconds": -62_135_596_801}
                if case != "missing-flag":
                    fields["options"] = REQUIRE_EXPIRY
            send = message("service.AppToBpa", msg_id=52, send=fields).SerializeToString()
            timing["enqueued_ns"] = time.monotonic_ns()
            app.put(send)
            outcome, outcome_hex = event(apps, "service.BpaToApp")
            require(outcome.msg_id == 52, "Unexpected send result")
            require(timing["enqueued_ns"] <= timing["dequeued_ns"] <= timing["yielded_ns"],
                    "Unexpected handoff timestamps")
            require(timing["yielded_ns"] - timing["dequeued_ns"] >= hold_ms * MS,
                    "Requested hold did not occur")
            row = {
                "request_hex": request.hex(), "received_hex": received_hex,
                "dispatch_result_hex": verdict_hex,
                "send_hex": send.hex(), "outcome_hex": outcome_hex,
                "request_deadline_ms": deadline_ms, "callback_expiry_ns": reported,
                "decision_ns": decision_ns,
                "requested_lifetime_ms": lifetime, "target_hold_ms": hold_ms,
                **timing,
            }
            if expected_error:
                require(outcome.HasField("status"), f"{case}: expected rejection, got {outcome}")
                require((outcome.status.code, outcome.status.message) == expected_error,
                        outcome.status)
                if is_elapsed:
                    require(timing["yielded_wall_ns"] >= deadline_ms * MS,
                            "Handoff did not cross expiry")
                row.update(status=outcome.status.message, code=outcome.status.code)
            else:
                require(outcome.HasField("send"), f"{case}: expected send, got {outcome}")
                forward, forward_hex = event(peer, "cla.BpaToCla")
                require(forward.HasField("forward")
                        and forward.forward.bundle_id == outcome.send.bundle_id,
                        "Forward offer did not match accepted bundle")
                blocks = cbor2.loads(forward.forward.bundle)
                primary_reply = blocks[0]
                (payload,) = [block[4] for block in blocks[1:] if block[0] == 1]
                require(primary_reply[3:5] == primary[3:5][::-1] and payload == fields["payload"],
                        "Response endpoints or payload differ from the prepared reply")
                require(
                    cbor2.loads(urlsafe_b64decode(outcome.send.bundle_id + "==="))
                    == [primary_reply[4], primary_reply[6]],
                    "Accepted bundle ID does not match the captured primary block",
                )
                created_ms = DTN_EPOCH_MS + primary_reply[6][0]
                ttl = primary_reply[7]
                effective_end_ns = (created_ms + ttl) * MS + min(primary_reply[6][1], 999_999)
                require(created_ms < deadline_ms and 0 < ttl <= lifetime,
                        "Response did not originate while request was live")
                if case == "cap-after-queue":
                    require((created_ms + lifetime) * MS > deadline_ms * MS
                            and effective_end_ns <= deadline_ms * MS
                            and deadline_ms * MS - effective_end_ns < MS,
                            "Did not witness clipping at the actual creation timestamp")
                else:
                    require(ttl == lifetime, "The cap changed a shorter or uncapped lifetime")
                if case == "stock-after-queue":
                    require(created_ms + ttl > deadline_ms, "Stock expiry did not overshoot")
                row.update(response_hex=forward.forward.bundle.hex(), forward_hex=forward_hex,
                           response_created_ms=created_ms, wire_lifetime_ms=ttl,
                           response_expiry_ms=created_ms + ttl,
                           effective_end_ns=effective_end_ns)
                cla.put(message(
                    "cla.ClaToBpa", msg_id=forward.msg_id, forward={"sent": {}},
                ).SerializeToString())

            cla.put(message(
                "cla.ClaToBpa", msg_id=9, remove_peer={"address": peer_address},
            ).SerializeToString())
            barrier, barrier_hex = event(peer, "cla.BpaToCla")
            require(barrier.msg_id == 9 and barrier.HasField("remove_peer")
                    and barrier.remove_peer.removed, "Unexpected additional forward offer")
            row["barrier_hex"] = barrier_hex
            return row
        finally:
            app.put(None)
            cla.put(None)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stock", type=Path, help="Stock Hardy binary")
    parser.add_argument("patched", type=Path, help="Hardy with the expiry cap")
    args = parser.parse_args()
    evidence = {"cases": {}, "binary_sha256": {
        name: hashlib.sha256(getattr(args, name).read_bytes()).hexdigest()
        for name in ("stock", "patched")
    }}
    for case in ("stock-after-queue", "cap-after-queue", "shorter-ttl", "uncapped",
                 "old-daemon",
                 "elapsed-cap", "missing-flag", "before-timestamp-range"):
        binary = args.stock if case in ("stock-after-queue", "old-daemon") else args.patched
        with server(binary.resolve(), "ipn:120.0") as address:
            evidence["cases"][case] = capture(address, case)
    print(json.dumps(evidence, indent=2))


if __name__ == "__main__":
    main()
