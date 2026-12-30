#!/usr/bin/env python3
"""Build a 20 GiB slim x86_64 worker image (pvss-x86-worker-slim-v1) on Aliyun cn-shenzhen."""
import json
import os
from pathlib import Path
import sys
import time
import uuid

DKG_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(DKG_DIR))
from aliyun_helpers import INFRA_PATH, call_ecs, load_infra, ssh
BASE_IMAGE_ID = "ubuntu_24_04_x64_20G_alibase_20261123.vhd"
IMAGE_NAME = "pvss-x86-worker-slim-v1"
ZONE = "cn-shenzhen-c"


def main():
    infra = load_infra()
    pem = infra["pem_path"]
    existing = call_ecs("DescribeImages", {"ImageOwnerAlias": "self", "ImageName": IMAGE_NAME}).get("Images", {}).get("Image", [])
    if existing:
        im = existing[0]
        print(f"EXISTING_IMAGE: {im['ImageId']} status={im.get('Status')} size={im.get('Size')}GiB")
        infra["slim_worker_image_id"] = im["ImageId"]
        infra["slim_worker_image_name"] = IMAGE_NAME
        with open(INFRA_PATH, "w", encoding="utf-8") as f:
            json.dump(infra, f, indent=2)
        return

    res = call_ecs("RunInstances", {
        "ZoneId": ZONE,
        "ImageId": BASE_IMAGE_ID,
        "InstanceType": "ecs.g8i.large",
        "SecurityGroupId": infra["ctrl_sg_id"],
        "VSwitchId": infra["vswitches"][ZONE]["id"],
        "KeyPairName": infra["key_pair_name"],
        "InstanceName": "pvss-slim-img-builder",
        "HostName": "pvss-slim-builder",
        "InstanceChargeType": "PostPaid",
        "SpotStrategy": "SpotAsPriceGo",
        "InternetChargeType": "PayByTraffic",
        "InternetMaxBandwidthOut": 50,
        "SystemDisk.Category": "cloud_essd",
        "SystemDisk.PerformanceLevel": "PL0",
        "SystemDisk.Size": 20,
        "Amount": 1,
        "ClientToken": str(uuid.uuid4()),
    })
    iid = res["InstanceIdSets"]["InstanceIdSet"][0]
    print(f"BUILDER_LAUNCHED={iid}", flush=True)

    try:
        pub = None
        deadline = time.time() + 180
        while time.time() < deadline:
            info = call_ecs("DescribeInstances", {"InstanceIds": json.dumps([iid])})["Instances"]["Instance"][0]
            ips = info.get("PublicIpAddress", {}).get("IpAddress", [])
            if info["Status"] == "Running" and ips:
                pub = ips[0]
                break
            time.sleep(4)
        if not pub:
            raise RuntimeError("Builder failed to reach Running+PublicIP")
        print(f"BUILDER_READY pub={pub}", flush=True)

        for _ in range(30):
            if ssh(pub, pem, "true", timeout=15, check=False).returncode == 0:
                break
            time.sleep(3)
        else:
            raise RuntimeError("Builder SSH timeout")

        prov = r"""
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
NTL_PKG=$(apt-cache depends libntl-dev | awk '/Depends: libntl/{print $2; exit}')
SODIUM_PKG=$(apt-cache depends libsodium-dev | awk '/Depends: libsodium/{print $2; exit}')
GMP_PKG=$(apt-cache depends libgmp-dev | awk '/Depends: libgmp[0-9]/{print $2; exit}')
echo "RESOLVED_PKGS: NTL=${NTL_PKG} SODIUM=${SODIUM_PKG} GMP=${GMP_PKG}"
test -n "$NTL_PKG" && test -n "$SODIUM_PKG" && test -n "$GMP_PKG"
apt-get install -y -qq --no-install-recommends \
  "linux-modules-extra-$(uname -r)" \
  iproute2 ethtool iperf3 python3 curl chrony \
  "$NTL_PKG" "$SODIUM_PKG" "$GMP_PKG" libgomp1 libstdc++6
modprobe sch_netem
modprobe sch_htb
modprobe sch_fq_codel
modprobe cls_u32
modprobe ifb numifbs=1
modprobe act_mirred
ip link show ifb0
tc -V
python3 --version
apt-get clean
rm -rf /var/lib/apt/lists/* /tmp/*
df -h /
echo "KERNEL=$(uname -r)"
echo "PROVISION_OK"
"""
        print(ssh(pub, pem, prov, timeout=300).stdout, flush=True)

        call_ecs("StopInstance", {"InstanceId": iid, "ForceStop": "false"})
        deadline = time.time() + 180
        while time.time() < deadline:
            info = call_ecs("DescribeInstances", {"InstanceIds": json.dumps([iid])})["Instances"]["Instance"][0]
            if info["Status"] == "Stopped":
                break
            time.sleep(4)
        else:
            raise RuntimeError("Builder failed to stop")
        print("BUILDER_STOPPED", flush=True)

        ci = call_ecs("CreateImage", {
            "InstanceId": iid,
            "ImageName": IMAGE_NAME,
            "Description": "Ubuntu 24.04 x86_64 20GiB slim PVSS/DKG worker with netem/htb/ifb/mirred and crypto runtime libs",
            "ClientToken": str(uuid.uuid4()),
        })
        new_img_id = ci["ImageId"]
        print(f"CREATE_IMAGE_STARTED={new_img_id}", flush=True)

        deadline = time.time() + 600
        while time.time() < deadline:
            imgs = call_ecs("DescribeImages", {"ImageId": new_img_id, "ShowExpired": "false"}).get("Images", {}).get("Image", [])
            if imgs:
                st = imgs[0].get("Status")
                print(f"  Image status={st} progress={imgs[0].get('Progress', '')}", flush=True)
                if st == "Available":
                    break
                if st == "CreateFailed":
                    raise RuntimeError(f"CreateImage failed: {imgs[0]}")
            time.sleep(10)
        else:
            raise RuntimeError("CreateImage timeout")

        infra["slim_worker_image_id"] = new_img_id
        infra["slim_worker_image_name"] = IMAGE_NAME
        with open(INFRA_PATH, "w", encoding="utf-8") as f:
            json.dump(infra, f, indent=2)
        print(f"SLIM_IMAGE_SAVED={new_img_id}", flush=True)
    finally:
        print(f"DESTROYING_BUILDER={iid}", flush=True)
        for _ in range(10):
            try:
                call_ecs("DeleteInstance", {"InstanceId": iid, "Force": "true"})
                break
            except Exception as e:
                print(f"  retry delete: {e}", flush=True)
                time.sleep(5)
        for _ in range(30):
            left = call_ecs("DescribeInstances", {"PageSize": 100}).get("Instances", {}).get("Instance", [])
            if not left:
                print("REGION_CHECK remaining=0", flush=True)
                break
            time.sleep(4)
        else:
            raise RuntimeError(f"Builder still remaining: {left}")


if __name__ == "__main__":
    main()
