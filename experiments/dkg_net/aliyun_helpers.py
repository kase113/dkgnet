#!/usr/bin/env python3
"""Minimal Aliyun ECS API and SSH/SCP helpers shared by dkg_net scripts."""
import base64
import hashlib
import hmac
import json
import os
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

REGION = "cn-shenzhen"
ENDPOINT = f"https://ecs.{REGION}.aliyuncs.com/"
INFRA_PATH = os.environ.get("PVSS_INFRA_PATH", os.path.expanduser("~/.pvss_sz_infra.json"))


def pct(s):
    return urllib.parse.quote(str(s), safe="-_.~")


def load_infra():
    with open(INFRA_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def call_ecs(action, params=None):
    ak = os.environ.get("AccessKeyID", "")
    sk = os.environ.get("AccessKeySecret", "")
    if not ak or not sk:
        raise RuntimeError("Missing AccessKeyID / AccessKeySecret in environment")
    p = {
        "Format": "JSON",
        "Version": "2014-05-26",
        "AccessKeyId": ak,
        "SignatureMethod": "HMAC-SHA1",
        "Timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "SignatureVersion": "1.0",
        "SignatureNonce": str(uuid.uuid4()),
        "Action": action,
        "RegionId": REGION,
    }
    if params:
        p.update(params)
    canon = "&".join(f"{pct(k)}={pct(v)}" for k, v in sorted(p.items()))
    sig = base64.b64encode(
        hmac.new((sk + "&").encode(), ("GET&%2F&" + pct(canon)).encode(), hashlib.sha1).digest()
    ).decode()
    try:
        with urllib.request.urlopen(ENDPOINT + "?" + canon + "&Signature=" + pct(sig), timeout=30) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"ECS API {action} HTTP {e.code}: {e.read().decode(errors='replace')}") from e


def ssh_opts(pem):
    return [
        "-i", pem,
        "-o", "StrictHostKeyChecking=no",
        "-o", "UserKnownHostsFile=/dev/null",
        "-o", "ConnectTimeout=10",
        "-o", "ServerAliveInterval=15",
        "-o", "LogLevel=ERROR",
    ]


def ssh(ip, pem, cmd, timeout=180, check=True):
    r = None
    for attempt in range(3):
        r = subprocess.run(
            ["ssh"] + ssh_opts(pem) + [f"root@{ip}", cmd],
            text=True, capture_output=True, timeout=timeout, check=False
        )
        if r.returncode != 255 or attempt == 2:
            break
        time.sleep(2)
    if check and r.returncode != 0:
        raise RuntimeError(f"SSH {ip} failed ({r.returncode}): {cmd}\nstdout: {r.stdout}\nstderr: {r.stderr}")
    return r


def scp_to(ip, pem, local_paths, remote_dest, timeout=180):
    retry_tokens = ("Connection timed out", "Connection reset", "Broken pipe", "lost connection")
    r = None
    for attempt in range(3):
        r = subprocess.run(
            ["scp", "-r"] + ssh_opts(pem) + local_paths + [f"root@{ip}:{remote_dest}"],
            text=True, capture_output=True, timeout=timeout, check=False
        )
        if r.returncode == 0 or attempt == 2 or not any(tok in (r.stderr or "") for tok in retry_tokens):
            break
        time.sleep(2)
    if r.returncode != 0:
        raise RuntimeError(f"SCP to {ip} failed: {r.stdout}\n{r.stderr}")
