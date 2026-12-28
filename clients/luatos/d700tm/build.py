"""Build the LuaTools script directory from IotEngine's authoritative edge.proto."""

import argparse
import json
import re
import shutil
import ssl
import subprocess
import sys
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
OUTPUT = ROOT / "build/d700tm"
PAYLOADS = {
    "hello",
    "hello_ack",
    "enrollment_pending",
    "enrollment_rejected",
    "heartbeat",
    "heartbeat_ack",
    "capability_report",
    "device_status_report",
    "event_report",
    "config_begin",
    "config_item",
    "config_commit",
    "config_applied",
    "config_rejected",
    "telemetry_batch",
    "telemetry_ack",
    "raw_packet",
    "raw_packet_ack",
    "command_request",
    "command_progress",
    "command_result",
    "command_result_ack",
    "log_request",
    "log_result",
    "log_level_request",
    "log_level_result",
    "serial_debug_request",
    "serial_debug_event",
    "dtu_status",
    "ping",
    "pong",
    "error",
}


def generate(build):
    vcpkg = build / "vcpkg_installed/x64-windows-static"
    protoc = vcpkg / "tools/protobuf/protoc.exe"
    nanopb = build / "_deps/nanopb-src/generator/proto"
    dst = OUTPUT / "proto"
    dst.mkdir(parents=True, exist_ok=True)
    args = [
        str(protoc) if protoc.is_file() else "protoc",
        f"-I{ROOT / 'service/features/edge'}",
        f"-I{nanopb}",
        f"--python_out={dst}",
    ]
    if (vcpkg / "include").exists():
        args.append(f"-I{vcpkg / 'include'}")
    subprocess.run([*args, "nanopb.proto", "edge.proto"], check=True)
    sys.path.insert(0, str(dst))
    import edge_pb2
    import nanopb_pb2
    from google.protobuf.descriptor import FieldDescriptor as F

    types = {
        F.TYPE_STRING: "s",
        F.TYPE_BYTES: "b",
        F.TYPE_UINT64: "u",
        F.TYPE_UINT32: "n",
        F.TYPE_INT32: "i",
        F.TYPE_INT64: "l",
        F.TYPE_SINT64: "z",
        F.TYPE_ENUM: "n",
        F.TYPE_DOUBLE: "d",
        F.TYPE_BOOL: "t",
    }
    pending = [edge_pb2.Envelope.DESCRIPTOR]
    seen = set()
    lines = ["-- Generated from service/features/edge/edge.proto", "return {"]
    while pending:
        msg = pending.pop()
        if msg.name in seen:
            continue
        seen.add(msg.name)
        fields = []
        for f in msg.fields:
            if msg.name == "Envelope" and f.containing_oneof and f.name not in PAYLOADS:
                continue
            if f.message_type:
                pending.append(f.message_type)
                kind = f.message_type.name
            else:
                kind = types[f.type]
            opt = f.GetOptions().Extensions[nanopb_pb2.nanopb]
            mode = (
                "r"
                if f.is_repeated
                else "o"
                if f.containing_oneof and not f.containing_oneof.name.startswith("_")
                else "p"
                if f.has_presence
                else ""
            )
            limit = opt.max_size or opt.max_length
            fields.append(f"{f.number}:{f.name}:{kind}:{mode}:{limit}:{opt.max_count};")
        lines.append(f'{msg.name}="{"".join(fields)}",')
    return "\n".join([*lines, "}", ""])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build", type=Path, default=ROOT / "build/windows-server-release")
    parser.add_argument("--url", default="")
    parser.add_argument("--ca", type=Path)
    parser.add_argument("--allow-ws", action="store_true")
    parser.add_argument("--module", choices=["Y100E", "Air780EPM"], default="Y100E")
    args = parser.parse_args()
    if args.url and not (
        args.url.startswith("wss://") and args.ca or args.url.startswith("ws://") and args.allow_ws
    ):
        parser.error("use wss:// with --ca, or explicitly opt into lab ws:// with --allow-ws")
    if args.url:
        target = re.fullmatch(r"wss?://[A-Za-z0-9._-]+(?::(\d{1,5}))?/edge/v1/connect", args.url)
        if not target or not 0 < int(target[1] or 443) <= 65535:
            parser.error("expected ws[s]://host[:port]/edge/v1/connect")
    ca = args.ca.read_text(encoding="ascii") if args.ca else ""
    if args.ca:
        if not args.url.startswith("wss://") or "PRIVATE KEY" in ca:
            parser.error("expected public PEM CA for a wss:// endpoint")
        ssl.create_default_context(cadata=ca)
    fields = generate(args.build.resolve())
    scripts = OUTPUT / "LuaTools"
    scripts.mkdir(parents=True, exist_ok=True)
    sources = sorted(HERE.glob("*.lua"))
    for source in sources:
        shutil.copyfile(source, scripts / source.name)
    (scripts / "edge_fields.lua").write_text(fields, encoding="ascii")
    (scripts / "settings.lua").write_text(
        f"return {{url={json.dumps(args.url)}, ca={json.dumps(ca)}, module={json.dumps(args.module)}}}\n",
        encoding="ascii",
    )
    archive = OUTPUT / f"D700Tm-{args.module}-LuaTools.zip"
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as package:
        for file in [*sources, scripts / "edge_fields.lua", scripts / "settings.lua"]:
            package.write(scripts / file.name, file.name)
    print(scripts, archive, sep="\n")
