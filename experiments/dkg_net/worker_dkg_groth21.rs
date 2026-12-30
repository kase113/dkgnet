use blstrs::{G1Projective, G2Projective, Scalar};
use e2e_vss::groth21::{
    decrypt_chunks_with, random_encryption_keys, CheatingDealerDlogSolver, Groth21,
    PublicParameters, Transcript, NUM_CHUNKS,
};
use e2e_vss::pvss::{InputSecret, PvssScheme, SharingConfiguration};
use ff::Field;
use group::Group;
use rand_chacha::ChaCha20Rng;
use rand_core::SeedableRng;
use std::fs;
use std::io::{self, BufRead, Write};
use std::time::Instant;

fn parse_arg<T: std::str::FromStr>(args: &[String], flag: &str, default: T) -> T {
    args.windows(2)
        .find(|w| w[0] == flag)
        .and_then(|w| w[1].parse().ok())
        .unwrap_or(default)
}

fn to_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0xf) as usize] as char);
    }
    s
}

fn read_vm_hwm_kib() -> u64 {
    if let Ok(text) = fs::read_to_string("/proc/self/status") {
        for line in text.lines() {
            if line.starts_with("VmHWM:") {
                if let Some(tok) = line.split_whitespace().nth(1) {
                    return tok.parse().unwrap_or(0);
                }
            }
        }
    }
    0
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let n: usize = parse_arg(&args, "--n", 16);
    let t: usize = parse_arg(&args, "--t", n / 2);
    let seed: u64 = parse_arg(&args, "--seed", 42);
    let my_node_id: usize = parse_arg(&args, "--node-id", 0);

    let t0 = Instant::now();
    let mut rng = ChaCha20Rng::seed_from_u64(seed);
    let sc = SharingConfiguration::new(t, n);
    let (dks, eks) = random_encryption_keys(n, &mut rng);
    let pp = PublicParameters::new(sc.clone(), eks, b"dkg-groth21", b"e2e-vss");
    let solver = CheatingDealerDlogSolver::new_unbatched(n, NUM_CHUNKS);
    let setup_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let mut agg_coms_g1 = vec![G1Projective::identity(); n];
    let mut agg_coms_g2 = vec![G2Projective::identity(); n];
    let mut agg_share = Scalar::ZERO;
    let mut agg_h_r = G1Projective::identity();
    let mut agg_count: usize = 0;

    let ell = if cfg!(feature = "chunks-8bit") {
        8
    } else if cfg!(feature = "chunks-32bit") {
        32
    } else {
        16
    };

    let stdout = io::stdout();
    let mut out = stdout.lock();
    writeln!(
        out,
        "{{\"ready\":true,\"scheme\":\"groth21_l{ell}\",\"n\":{n},\"t\":{t},\"setup_ms\":{setup_ms:.3}}}"
    )
    .unwrap();
    out.flush().unwrap();

    let stdin = io::stdin();
    for line in stdin.lock().lines() {
        let line = match line {
            Ok(l) => l,
            Err(_) => break,
        };
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.is_empty() {
            continue;
        }
        match parts[0] {
            "DEAL" => {
                let path = parts[1];
                let dealer_idx: u64 = parts
                    .get(2)
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(my_node_id as u64);
                let dseed = seed.wrapping_add(1000)
                    ^ (dealer_idx.wrapping_add(1).wrapping_mul(0x9e3779b97f4a7c15));
                let mut deal_rng = ChaCha20Rng::seed_from_u64(dseed);
                let s = InputSecret::new_random(&sc, true, &mut deal_rng);

                let td = Instant::now();
                let trx = Groth21::deal(&pp, &s, &mut deal_rng);
                let deal_ms = td.elapsed().as_secs_f64() * 1000.0;

                let ts = Instant::now();
                let bytes = bincode::serialize(&trx).expect("bincode serialize");
                let ser_ms = ts.elapsed().as_secs_f64() * 1000.0;
                fs::write(path, &bytes).expect("write deal bytes");

                let tdec = Instant::now();
                let my_s = decrypt_chunks_with(&solver, &trx.ciphertext, dks[my_node_id], my_node_id);
                let my_hr = trx.enc_rr[my_node_id] - trx.r_bb * dks[my_node_id];
                let _self_dec_ms = tdec.elapsed().as_secs_f64() * 1000.0;

                for k in 0..n {
                    agg_coms_g1[k] += trx.coms_g1[k];
                    agg_coms_g2[k] += trx.coms_g2[k];
                }
                agg_share += my_s;
                agg_h_r += my_hr;
                agg_count += 1;

                writeln!(
                    out,
                    "{{\"ok\":true,\"deal_ms\":{deal_ms:.3},\"ser_ms\":{ser_ms:.3},\"bytes\":{}}}",
                    bytes.len()
                )
                .unwrap();
                out.flush().unwrap();
            }
            "VERIFY" => {
                let path = parts[1];
                let node_id: usize = parts
                    .get(2)
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(my_node_id);
                let bytes = fs::read(path).expect("read verify bytes");

                let td = Instant::now();
                let trx: Transcript = match bincode::deserialize(&bytes) {
                    Ok(v) => v,
                    Err(e) => {
                        writeln!(out, "{{\"ok\":false,\"err\":\"deser: {e}\"}}").unwrap();
                        out.flush().unwrap();
                        continue;
                    }
                };
                let deser_ms = td.elapsed().as_secs_f64() * 1000.0;

                let tv = Instant::now();
                let ok = Groth21::verify(&pp, &trx);
                let verify_ms = tv.elapsed().as_secs_f64() * 1000.0;

                if ok {
                    let tdec = Instant::now();
                    let s_i = decrypt_chunks_with(&solver, &trx.ciphertext, dks[node_id], node_id);
                    let hr_i = trx.enc_rr[node_id] - trx.r_bb * dks[node_id];
                    let decrypt_ms = tdec.elapsed().as_secs_f64() * 1000.0;

                    let tagg = Instant::now();
                    for k in 0..n {
                        agg_coms_g1[k] += trx.coms_g1[k];
                        agg_coms_g2[k] += trx.coms_g2[k];
                    }
                    agg_share += s_i;
                    agg_h_r += hr_i;
                    agg_count += 1;
                    let agg_step_ms = tagg.elapsed().as_secs_f64() * 1000.0;

                    writeln!(
                        out,
                        "{{\"ok\":true,\"deser_ms\":{deser_ms:.3},\"verify_ms\":{verify_ms:.3},\"decrypt_ms\":{decrypt_ms:.3},\"agg_step_ms\":{agg_step_ms:.3},\"bytes\":{}}}",
                        bytes.len()
                    )
                    .unwrap();
                } else {
                    writeln!(out, "{{\"ok\":false,\"err\":\"verify returned false\"}}").unwrap();
                }
                out.flush().unwrap();
            }
            "FINALIZE" => {
                let node_id: usize = parts
                    .get(1)
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(my_node_id);
                let tf = Instant::now();
                let mut pk_bytes = Vec::with_capacity(96);
                pk_bytes.extend_from_slice(&agg_coms_g1[0].to_compressed());
                pk_bytes.extend_from_slice(&agg_coms_g1[n - 1].to_compressed());
                let agg_pk_hex = to_hex(&pk_bytes);
                let lhs = G1Projective::generator() * agg_share + agg_h_r;
                let consistent = lhs == agg_coms_g1[node_id];
                let finalize_ms = tf.elapsed().as_secs_f64() * 1000.0;
                let peak_rss_kib = read_vm_hwm_kib();
                writeln!(
                    out,
                    "{{\"ok\":true,\"count\":{agg_count},\"agg_pk_hex\":\"{agg_pk_hex}\",\"share_consistent\":{consistent},\"finalize_ms\":{finalize_ms:.3},\"peak_rss_kib\":{peak_rss_kib}}}"
                )
                .unwrap();
                out.flush().unwrap();
            }
            "QUIT" => break,
            _ => {
                writeln!(out, "{{\"ok\":false,\"err\":\"unknown cmd\"}}").unwrap();
                out.flush().unwrap();
            }
        }
    }
}
