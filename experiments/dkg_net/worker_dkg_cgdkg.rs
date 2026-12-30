use bicycl::b_i_c_y_c_l::{Mpz, RandGen};
use bicycl::cpp_core;
use bicycl::cpp_std::VectorOfUchar;
use bicycl::{rust_vec_to_cpp, PublicKeyBox, SecretKeyBox};
use classgroup::bls12381_serde::ecp_to_bytes;
use classgroup::public_coefficients::PublicCoefficients;
use classgroup::pvss::{deal, decrypt_share, keygen, verify, PvssParams, Transcript, DEFAULT_DST};
use classgroup::rng::RAND_ChaCha20;
use classgroup::scalar_bls12381::{field_add_assign, scalar_from_isize};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::time::Instant;

fn parse_arg<T: std::str::FromStr>(args: &[String], flag: &str) -> Option<T> {
    args.windows(2)
        .find(|w| w[0] == flag)
        .and_then(|w| w[1].parse().ok())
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

fn write_keys_cache(path: &str, sks: &[SecretKeyBox], pks: &[PublicKeyBox]) -> io::Result<u64> {
    let f = File::create(path)?;
    let mut w = BufWriter::new(f);
    let count = sks.len() as u32;
    w.write_all(&count.to_le_bytes())?;
    for (sk, pk) in sks.iter().zip(pks.iter()) {
        let skb = unsafe { sk.to_bytes() };
        let pkb = unsafe { pk.to_bytes() };
        w.write_all(&(skb.len() as u32).to_le_bytes())?;
        w.write_all(&skb)?;
        w.write_all(&(pkb.len() as u32).to_le_bytes())?;
        w.write_all(&pkb)?;
    }
    w.flush()?;
    Ok(fs::metadata(path)?.len())
}

fn read_keys_cache(
    path: &str,
    n: usize,
    params: &PvssParams,
) -> Option<(Vec<SecretKeyBox>, Vec<PublicKeyBox>)> {
    let f = File::open(path).ok()?;
    let mut r = BufReader::new(f);
    let mut u32buf = [0u8; 4];
    r.read_exact(&mut u32buf).ok()?;
    let count = u32::from_le_bytes(u32buf) as usize;
    if count < n {
        return None;
    }
    let mut sks = Vec::with_capacity(n);
    let mut pks = Vec::with_capacity(n);
    for _ in 0..n {
        r.read_exact(&mut u32buf).ok()?;
        let sk_len = u32::from_le_bytes(u32buf) as usize;
        let mut skb = vec![0u8; sk_len];
        r.read_exact(&mut skb).ok()?;
        r.read_exact(&mut u32buf).ok()?;
        let pk_len = u32::from_le_bytes(u32buf) as usize;
        let mut pkb = vec![0u8; pk_len];
        r.read_exact(&mut pkb).ok()?;
        let sk = unsafe { SecretKeyBox::from_bytes(&skb, &params.c) }?;
        let pk = unsafe { PublicKeyBox::from_bytes(&pkb, &params.c) }?;
        sks.push(sk);
        pks.push(pk);
    }
    Some((sks, pks))
}

fn make_cpp_rng(seed_u64: u64) -> cpp_core::CppBox<RandGen> {
    let mut seed32 = [0u8; 32];
    seed32[..8].copy_from_slice(&seed_u64.to_le_bytes());
    seed32[8..16].copy_from_slice(&seed_u64.wrapping_mul(0x517cc1b727220a95).to_le_bytes());
    let seed_cpp = unsafe { rust_vec_to_cpp(seed32.to_vec()) };
    let ref_seed: cpp_core::Ref<VectorOfUchar> = unsafe { cpp_core::Ref::from_raw_ref(&seed_cpp) };
    let seed_mpz = unsafe { Mpz::from_vector_of_uchar(ref_seed) };
    let ref_seed_mpz: cpp_core::Ref<Mpz> = unsafe { cpp_core::Ref::from_raw_ref(&seed_mpz) };
    unsafe { RandGen::new_1a(ref_seed_mpz) }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let n: usize = parse_arg(&args, "--n").unwrap_or(16);
    let t: usize = parse_arg(&args, "--t").unwrap_or(n / 2);
    let seed: u64 = parse_arg(&args, "--seed").unwrap_or(42);
    let my_node_id: usize = parse_arg(&args, "--node-id").unwrap_or(0);
    let gen_keys_path: Option<String> = parse_arg(&args, "--gen-keys");
    let keys_cache_path: Option<String> = parse_arg(&args, "--keys-cache");

    let t0 = Instant::now();
    let params = PvssParams::new(DEFAULT_DST);
    let mut rng_cpp = make_cpp_rng(seed);
    let ad = Vec::new();

    if let Some(out_path) = gen_keys_path {
        let mut sks = Vec::with_capacity(n);
        let mut pks = Vec::with_capacity(n);
        for _ in 0..n {
            let (sk, pk, _pop) = keygen(&params, &mut rng_cpp, &ad);
            sks.push(sk);
            pks.push(pk);
        }
        let bytes = write_keys_cache(&out_path, &sks, &pks).expect("write keys cache");
        let setup_ms = t0.elapsed().as_secs_f64() * 1000.0;
        println!("{{\"gen_keys_ok\":true,\"n\":{n},\"setup_ms\":{setup_ms:.3},\"bytes\":{bytes}}}");
        return;
    }

    let (sks, pks) = if let Some(cache_path) = keys_cache_path
        .as_deref()
        .filter(|p| Path::new(p).exists())
    {
        read_keys_cache(cache_path, n, &params)
            .unwrap_or_else(|| panic!("failed to load {n} keys from cache {cache_path}"))
    } else {
        let mut sks = Vec::with_capacity(n);
        let mut pks = Vec::with_capacity(n);
        for _ in 0..n {
            let (sk, pk, _pop) = keygen(&params, &mut rng_cpp, &ad);
            sks.push(sk);
            pks.push(pk);
        }
        (sks, pks)
    };
    let setup_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let zero_pt = params.g - params.g;
    let mut agg_poly = vec![zero_pt; t];
    let mut agg_share = scalar_from_isize(0);
    let mut agg_count: usize = 0;

    let stdout = io::stdout();
    let mut out = stdout.lock();
    writeln!(
        out,
        "{{\"ready\":true,\"scheme\":\"cgdkg\",\"n\":{n},\"t\":{t},\"setup_ms\":{setup_ms:.3}}}"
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
                let mut seed32 = [0u8; 32];
                seed32[..8].copy_from_slice(&dseed.to_le_bytes());
                seed32[8..16].copy_from_slice(&dealer_idx.to_le_bytes());
                let mut deal_rng = RAND_ChaCha20::new(seed32);
                let mut deal_rng_cpp = make_cpp_rng(dseed ^ 0xa5a5a5a55a5a5a5a);

                let td = Instant::now();
                let (trx, dealt) = deal(&params, &pks, t, &mut deal_rng, &mut deal_rng_cpp);
                let deal_ms = td.elapsed().as_secs_f64() * 1000.0;

                let ts = Instant::now();
                let bytes = trx.to_bytes();
                let ser_ms = ts.elapsed().as_secs_f64() * 1000.0;
                fs::write(path, &bytes).expect("write deal bytes");

                for k in 0..t {
                    agg_poly[k] = agg_poly[k] + trx.public_coefficients[k];
                }
                field_add_assign(&mut agg_share, &dealt.shares[my_node_id]);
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
                let trx = match Transcript::from_bytes(&bytes, &params) {
                    Some(v) => v,
                    None => {
                        writeln!(out, "{{\"ok\":false,\"err\":\"deser returned None\"}}").unwrap();
                        out.flush().unwrap();
                        continue;
                    }
                };
                let deser_ms = td.elapsed().as_secs_f64() * 1000.0;

                let tv = Instant::now();
                let ok = verify(&params, &pks, &trx);
                let verify_ms = tv.elapsed().as_secs_f64() * 1000.0;

                if ok {
                    let tdec = Instant::now();
                    let s_i = decrypt_share(&params, node_id, &sks[node_id], &trx);
                    let decrypt_ms = tdec.elapsed().as_secs_f64() * 1000.0;

                    let tagg = Instant::now();
                    for k in 0..t {
                        agg_poly[k] = agg_poly[k] + trx.public_coefficients[k];
                    }
                    field_add_assign(&mut agg_share, &s_i);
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
                let agg_pk_hex = to_hex(&ecp_to_bytes(&agg_poly[0]));
                let pub_eval = PublicCoefficients {
                    g: params.g,
                    coefficients: agg_poly.clone(),
                }
                .evaluate_at(&scalar_from_isize((node_id + 1) as isize));
                let consistent = (params.g * agg_share) == pub_eval;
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
