#!/usr/bin/env python3
"""Copies etcd's API protos from a checkout of go.etcd.io/etcd/api/v3 and strips what only its gateway and its
version annotations need, so that they compile without Google's and grpc-gateway's include files.
usage: vendor.py <path to etcd/api> <out dir>"""
import pathlib
import re
import sys

src, out = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
for rel in ("mvccpb/kv.proto", "authpb/auth.proto", "etcdserverpb/rpc.proto"):
    text = (src / rel).read_text()
    text = re.sub(r'^import "(google/api|protoc-gen-openapiv2|etcd/api/versionpb)[^"]*";\n', "", text, flags=re.M)
    text = re.sub(r"^\s*option \((grpc\.gateway|google\.api)[^)]*\) = \{.*?^\s*\};\n", "", text, flags=re.M | re.S)
    text = re.sub(r"^\s*option \(versionpb[^)]*\) = [^;]*;\n", "", text, flags=re.M)
    text = re.sub(r"\s*\[\s*\(versionpb[^\]]*\]", "", text)
    target = out / "etcd/api" / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text)
    left = re.findall(r"versionpb|google\.api|grpc\.gateway", text)
    print(rel, len(text.splitlines()), "lines", "LEFT: %s" % left if left else "clean")
