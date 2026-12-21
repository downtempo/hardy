"""Local Application and CLA replay. Requires the Hardy schema descriptor and grpc-only server."""

import socket
import subprocess
import sys
import tempfile
import time
from base64 import urlsafe_b64decode
from contextlib import contextmanager
from email.utils import formatdate
from pathlib import Path

import cbor2
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

NS = 10**9
POOL = descriptor_pool.DescriptorPool()
for schema in descriptor_pb2.FileDescriptorSet.FromString(
    Path(__file__).with_name("api.pb").read_bytes()
).file:
    POOL.Add(schema)


def message(name, **fields):
    return message_factory.GetMessageClass(POOL.FindMessageTypeByName(name))(**fields)


def require(condition, diagnostic):
    if not condition:
        raise RuntimeError(diagnostic)


MS = 10**6
RESERVE = 250


def field(value):
    require(len(value) < 64, "Only one-octet lengths here")
    return bytes([len(value)]) + value


GET = b"\x00" + b"".join(
    map(field, (b"GET", b"http", b"terrain.example", b"/jezero/204", b"", b"", b""))
)


def respond(receive):
    source, _ = cbor2.loads(urlsafe_b64decode(receive.bundle_id + "==="))
    require(source == [2, [110, 45]], source)
    _, correlation, _, _ = cbor2.loads(receive.payload)
    require(
        type(correlation) is bytes
        and len(correlation) == 16
        and receive.payload == cbor2.dumps([1, correlation, {}, GET]),
        "Unsupported request",
    )
    require(receive.HasField("expiry"), "Missing expiry")
    deadline = receive.expiry.seconds * NS + receive.expiry.nanos
    headers = field(b"date") + field(formatdate(usegmt=True).encode())
    body = b'{"tile":"jezero-204","slope_deg":8}'
    response = b"\x01\x40\xc8" + field(headers) + field(body) + field(b"")
    payload = cbor2.dumps([1, correlation, {}, response])
    decision = time.time_ns()
    ttl = (deadline - decision) // MS - RESERVE
    require(ttl > 0, 'Insufficient budget')
    return deadline, decision, message(
        "service.AppToBpa",
        msg_id=52,
        send={
            "destination": f"ipn:{source[1][0]}.{source[1][1]}",
            "payload": payload,
            "lifetime": ttl,
        },
    )


@contextmanager
def server(binary, node_id):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = "{}:{}".format(*sock.getsockname())
    with tempfile.TemporaryDirectory(dir=".") as tmp:
        Path(tmp, "node.yaml").write_text(
            "storage:\n  metadata: {type: memory}\n  bundle: {type: memory}\n"
            f'admin-endpoints: ["{node_id}"]\ngrpc:\n'
            f'  address: "{address}"\n  services: [application, cla]\n'
        )
        with subprocess.Popen(
            [binary, "-c", "node.yaml"], cwd=tmp, stdout=sys.stderr
        ) as node:
            try:
                yield address
            finally:
                node.terminate()
                try:
                    node.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    node.kill()
                    node.wait(timeout=2)
