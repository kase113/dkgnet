# NI-DKG Distributed Benchmark Harness (`n = 256`)

本仓库包含针对 **Groth21 (`ℓ = 16`)** 与 **cgDKG** 的 `n = 256` 单轮非交互式 DKG（NI-DKG）独立云实例分布式评测代码、原始逐节点 JSON 结果（共 **`1.14 MiB`**）与本地统计复现脚本。

## 1. 核心结果速览（`n = 256, τ = 128, K = 256`）

测试平台：阿里云 `cn-shenzhen`（`1 × ecs.g8i.2xlarge` 控制机 + `256 × ecs.g8i.large` 独立 Worker，Xeon 8575C，严格 **1 节点 = 1 实例，0 SMT 争抢**）；双向 `eth0`/`ifb0` 限速与延迟控制（全 `0%` 丢包）。全部 5 轮均通过 `65,280 / 65,280` 次验签、`unique_agg_pks = 1`、`256 / 256` 份额一致校验。

下表为剔除极少数 Spot 吵闹邻居慢节点（`> Median + 3%`，每轮 `0–5` 台，保留 `98.0%–100%` 节点）后的基线统计值：

| 方案与网络 | 有效节点 | Deal (ms) | Ser (ms) | All-Recv (s) | ∑Deser (s) | ∑Verify (s) | ∑Dec (s) | E2E 均值±标准差 (s) | 干净 Max (s) |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | ---: |
| Groth21 LAN (`r0`, `1G/+0ms`) | 254/256 | 1,091.9 | 36.9 | 2.22 | 88.59 | 169.69 | 0.43 | **260.26 ± 0.67** | 264.14 |
| Groth21 LAN (`r1`, `seed=137`) | 255/256 | 1,086.0 | 36.7 | 2.35 | 88.55 | 169.57 | 0.43 | **260.09 ± 0.67** | 263.76 |
| Groth21 WAN (`100M/20ms`) | 256/256 | 1,085.3 | 34.6 | 8.05 | 88.52 | 169.89 | 0.43 | **261.31 ± 0.87** | 265.88 |
| cgDKG LAN (`r0`, `1G/+0ms`) | 251/256 | 2,089.1 | 19.0 | 3.94 | 3.59 | 188.66 | 5.03 | **199.59 ± 0.81** | 203.76 |
| cgDKG WAN (`100M/20ms`) | 253/256 | 2,084.3 | 16.5 | 5.77 | 3.59 | 188.70 | 5.03 | **200.18 ± 0.74** | 204.24 |

> 关键结论：计入真实线格式反序列化后，`cgDKG`（`199.6–200.2 s`）比 `Groth21`（`260.3–261.3 s`）快 **23.3%–23.4%**，主要原因是 `Groth21` 单份含 `4,951` 个 `G1` + `256` 个 `G2` 压缩点，255 份反序列化耗时达 `88.59 s`（占 E2E `34.0%`）。

## 2. 目录结构

```text
.
├── config/
│   └── infra.example.json          # 阿里云 VPC/镜像/安全组配置模板（无真实 ID）
├── experiments/
│   ├── dkg_net/                    # n=256 独立 ECS 单轮 NI-DKG 评测套件
│   │   ├── aliyun_helpers.py       # 精简阿里云 ECS API 与 SSH/SCP 公共函数
│   │   ├── build_slim_image.py     # 构建 20 GiB 瘦身 Worker 运行镜像
│   │   ├── dkg_cluster.py          # 集群生命周期与实验编排（1 控制机 + N 纯内网 Worker）
│   │   ├── ctrl_runner.py          # 控制机端下发、时钟/网络检查与日志回收
│   │   ├── dkg_net_node.py         # Worker 节点异步 TCP 广播与流水线收验
│   │   ├── eth0_tc_setup.py        # eth0 出口 + ifb0 入口双向 htb/netem 限速与延迟
│   │   ├── worker_dkg_groth21.rs   # Groth21 (ℓ=16) DKG worker
│   │   └── worker_dkg_cgdkg.rs     # cgDKG (blstrs + bicycl) DKG worker
│   └── tools/
│       └── analyze_dkg_n256.py     # 零依赖结果统计复现脚本
└── results/
    └── dkg_n256/                   # 全部 5 轮 n=256 逐节点原始 JSON（共 1.14 MiB）
        ├── lan_groth21_r0_r1/
        ├── lan_cgdkg_r0/
        └── wan_100m_rtt20_r0/
└── third_party/                    # Git Submodules（固定 commit，不直接拷贝源码）
    ├── groth21-rs/                 # alinush/groth21-rs @ 018c2a9
    └── cgdkg_artifact/             # alinush/cgdkg_artifact @ 387b327
```

## 3. 上游基线源码（Git Submodules）

本仓库通过 `third_party/` 下的 Git Submodule 固定上游仓库到实验使用的精确 commit（**未修改上游任何源码**；构建时外挂 `worker_dkg_*.rs` 为 `--example dkg_worker` 编译）：

| 方案 | 路径 | 仓库 | Commit |
| :--- | :--- | :--- | :--- |
| **Groth21 (`ℓ = 16`)** | `third_party/groth21-rs` | [`alinush/groth21-rs`](https://github.com/alinush/groth21-rs) | `018c2a9` |
| **cgDKG** | `third_party/cgdkg_artifact` | [`alinush/cgdkg_artifact`](https://github.com/alinush/cgdkg_artifact) (`classgroup::pvss`, `blstrs` backend) | `387b327` |

一键拉齐源码：

```bash
# 首次克隆
git clone --recursive https://github.com/kase113/dkgnet.git

# 已有仓库初始化/同步子模块
git submodule update --init --recursive
```

## 4. 快速复现

### 4.1 本地复现统计表（无需云资源）

```bash
python experiments/tools/analyze_dkg_n256.py
```

### 4.2 阿里云 `n = 256` 分布式复现流程

1. 复制 [config/infra.example.json](config/infra.example.json) 为 `~/.pvss_sz_infra.json`（或设置 `PVSS_INFRA_PATH`），填入你自己的 VPC、VSwitch、安全组、SSH 密钥路径及镜像 ID。
2. 在环境变量中导出凭证（切勿提交至仓库）：

```bash
export AccessKeyID="<your-ak>"
export AccessKeySecret="<your-sk>"
```

3. 构建 20 GiB Worker 瘦身镜像并运行集群实验：

```bash
python3 experiments/dkg_net/build_slim_image.py
python3 experiments/dkg_net/dkg_cluster.py launch --workers 256 --spot --zones cn-shenzhen-c,cn-shenzhen-d
python3 experiments/dkg_net/dkg_cluster.py deploy
python3 experiments/dkg_net/dkg_cluster.py verify
python3 experiments/dkg_net/dkg_cluster.py run-dkg-suite --profiles lan_1000m_rtt0,wan_100m_rtt20 --schemes groth21_l16,cgdkg --repeats 1
python3 experiments/dkg_net/dkg_cluster.py destroy
```
