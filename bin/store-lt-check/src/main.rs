use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use bm_replay::bankhash::{AccountsLtHash, account_lt_hash, bank_hash};
use rocksdb::{DB, Direction, IteratorMode, Options};
use solana_account::ReadableAccount;
use solana_hash::Hash;
use solana_lattice_hash::lt_hash::LtHash;
use solana_pubkey::Pubkey;
use std::str::FromStr;

const CF_ACCOUNTS: &str = "accounts";
const CF_META: &str = "meta";
const META_BANK_SLOT: &[u8] = b"bank_slot";
const META_LEN: &[u8] = b"len";

fn main() -> Result<()> {
    let mut raw_args: Vec<_> = std::env::args_os().skip(1).collect();
    let meta_only = matches!(
        raw_args.first().and_then(|s| s.to_str()),
        Some("--meta-only")
    );
    if meta_only {
        raw_args.remove(0);
    }
    let blockhash_window = matches!(
        raw_args.first().and_then(|s| s.to_str()),
        Some("--blockhash-window")
    );
    if blockhash_window {
        raw_args.remove(0);
    }
    let probe_hash = if matches!(
        raw_args.first().and_then(|s| s.to_str()),
        Some("--probe-hash")
    ) {
        raw_args.remove(0);
        let h = raw_args
            .first()
            .and_then(|s| s.to_str())
            .context("--probe-hash requires a hash")?;
        let hash = Hash::from_str(h).with_context(|| format!("parse hash {h}"))?;
        raw_args.remove(0);
        Some(hash)
    } else {
        None
    };
    let get_key = if matches!(raw_args.first().and_then(|s| s.to_str()), Some("--get")) {
        raw_args.remove(0);
        let key = raw_args
            .first()
            .and_then(|s| s.to_str())
            .context("--get requires a pubkey")?;
        let pubkey = Pubkey::from_str(key).with_context(|| format!("parse pubkey {key}"))?;
        raw_args.remove(0);
        Some(pubkey)
    } else {
        None
    };
    let mut args = raw_args.into_iter();
    let db_dir = PathBuf::from(
        args.next()
            .context("usage: store-lt-check <db-dir> <incremental-archive>")?,
    );
    let archive = PathBuf::from(
        args.next()
            .context("usage: store-lt-check <db-dir> <incremental-archive>")?,
    );
    if args.next().is_some() {
        bail!("usage: store-lt-check <db-dir> <incremental-archive>");
    }

    let seed = bm_snapshot::parse_manifest_seed(&archive)
        .with_context(|| format!("parse manifest {}", archive.display()))?;

    if blockhash_window {
        let q = &seed.blockhash_queue;
        println!("last_hash_index={}", q.last_hash_index);
        println!("max_age={}", q.max_age);
        println!("queue_entries={}", q.hashes.len());
        println!("last_hash={:?}", q.last_hash);
        const MAX_PROCESSING_AGE: u64 = 150;
        let mut entries: Vec<_> = q.hashes.iter().collect();
        entries.sort_by(|a, b| b.hash_index.cmp(&a.hash_index));
        let mut window_count = 0u64;
        for e in &entries {
            let age = q.last_hash_index.saturating_sub(e.hash_index);
            let in_window = age <= MAX_PROCESSING_AGE;
            if in_window {
                window_count += 1;
            }
            if let Some(probe) = probe_hash {
                if e.hash == probe {
                    println!(
                        "PROBE hash={} age={} hash_index={} in_window={}",
                        e.hash, age, e.hash_index, in_window
                    );
                }
            }
        }
        println!("valid_window_entries(age<=150)={window_count}");
        if let Some(probe) = probe_hash {
            let found = entries.iter().any(|e| e.hash == probe);
            if !found {
                println!("PROBE hash={probe} NOT in queue");
            }
        }
        return Ok(());
    }

    let mut opts = Options::default();
    opts.create_if_missing(false);
    let cf_names = DB::list_cf(&opts, &db_dir)
        .with_context(|| format!("list column families {}", db_dir.display()))?;
    let db = DB::open_cf_for_read_only(&opts, &db_dir, cf_names.clone(), false)
        .with_context(|| format!("open rocksdb {}", db_dir.display()))?;
    let meta_cf = db.cf_handle(CF_META).context("missing meta CF")?;

    let store_slot = read_meta_u64(&db, &meta_cf, META_BANK_SLOT)?.unwrap_or(0);
    let store_len = read_meta_u64(&db, &meta_cf, META_LEN)?.unwrap_or(0);

    if let Some(pubkey) = get_key {
        let accounts_cf = db.cf_handle(CF_ACCOUNTS).context("missing accounts CF")?;
        let Some(bytes) = db.get_cf(&accounts_cf, pubkey.as_ref())? else {
            println!("pubkey={pubkey}");
            println!("exists=false");
            return Ok(());
        };
        let record = decode_record(&bytes)?;
        println!("pubkey={pubkey}");
        println!("exists=true");
        println!("store_slot={store_slot}");
        println!("lamports={}", record.lamports);
        println!("rent_epoch={}", record.rent_epoch);
        println!("owner={}", record.owner);
        println!("executable={}", record.executable);
        println!("data_len={}", record.data.len());
        println!(
            "lt_checksum={}",
            Hash::new_from_array(account_lt_hash(&pubkey, &record).checksum().0)
        );
        let prefix_len = record.data.len().min(16);
        println!("data_prefix={:02x?}", &record.data[..prefix_len]);
        return Ok(());
    }

    if meta_only {
        println!("store_slot={store_slot}");
        println!("manifest_slot={}", seed.bank_slot);
        println!("store_len={store_len}");
        println!("manifest_bank_hash={}", seed.bank_hash);
        println!(
            "manifest_lt_checksum={}",
            Hash::new_from_array(AccountsLtHash::from_seed(seed.accounts_lt_hash.0).checksum())
        );
        return Ok(());
    }

    let (actual_lt_hash, count) = scan_accounts_parallel(db_dir.clone(), cf_names)?;
    let acc = AccountsLtHash::from_seed(actual_lt_hash.0);

    let expected_acc = AccountsLtHash::from_seed(seed.accounts_lt_hash.0);
    let actual_checksum = acc.checksum();
    let expected_checksum = expected_acc.checksum();
    let actual_bank_hash = bank_hash(
        &seed.parent_hash,
        seed.signature_count,
        &seed.blockhash_queue.last_hash.unwrap_or_default(),
        &acc,
    );

    println!("store_slot={store_slot}");
    println!("manifest_slot={}", seed.bank_slot);
    println!("store_len={store_len}");
    println!("iterated_accounts={count}");
    println!("manifest_is_delta={}", seed.is_delta);
    println!(
        "expected_lt_checksum={}",
        Hash::new_from_array(expected_checksum)
    );
    println!(
        "actual_lt_checksum={}",
        Hash::new_from_array(actual_checksum)
    );
    println!("lt_checksum_match={}", actual_checksum == expected_checksum);
    println!("manifest_bank_hash={}", seed.bank_hash);
    println!("actual_bank_hash={actual_bank_hash}");
    println!("bank_hash_match={}", actual_bank_hash == seed.bank_hash);

    Ok(())
}

fn scan_accounts_parallel(db_dir: PathBuf, cf_names: Vec<String>) -> Result<(LtHash, u64)> {
    let mut opts = Options::default();
    opts.create_if_missing(false);
    let db = Arc::new(
        DB::open_cf_for_read_only(&opts, &db_dir, cf_names, false)
            .with_context(|| format!("open rocksdb {}", db_dir.display()))?,
    );
    let workers = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(8)
        .min(16);
    let mut handles = Vec::with_capacity(workers);
    for worker in 0..workers {
        let db = db.clone();
        handles.push(std::thread::spawn(move || scan_worker(worker, workers, db)));
    }

    let mut combined = LtHash::identity();
    let mut count = 0u64;
    for handle in handles {
        let (partial, partial_count) = handle.join().expect("checker worker panicked")?;
        combined.mix_in(&partial);
        count += partial_count;
    }
    Ok((combined, count))
}

fn scan_worker(worker: usize, workers: usize, db: Arc<DB>) -> Result<(LtHash, u64)> {
    let accounts_cf = db.cf_handle(CF_ACCOUNTS).context("missing accounts CF")?;

    let mut acc = LtHash::identity();
    let mut total = 0u64;
    for shard in (worker..256).step_by(workers) {
        let start = [shard as u8];
        let mut shard_count = 0u64;
        let iter = db.iterator_cf(&accounts_cf, IteratorMode::From(&start, Direction::Forward));
        for item in iter {
            let (key, value) = item?;
            if key.len() != 32 {
                bail!("account key length {} != 32", key.len());
            }
            if key[0] != start[0] {
                break;
            }
            let pubkey = Pubkey::new_from_array(key.as_ref().try_into().expect("len checked"));
            let record = decode_record(&value)?;
            acc.mix_in(&account_lt_hash(&pubkey, &record));
            shard_count += 1;
        }
        total += shard_count;
        eprintln!(
            "worker={worker} shard={shard} shard_accounts={shard_count} total_accounts={total}"
        );
    }
    Ok((acc, total))
}

fn read_meta_u64(db: &DB, cf: &rocksdb::ColumnFamily, key: &[u8]) -> Result<Option<u64>> {
    let Some(bytes) = db.get_cf(cf, key)? else {
        return Ok(None);
    };
    if bytes.len() != 8 {
        bail!("meta key {:?} has length {}, expected 8", key, bytes.len());
    }
    Ok(Some(u64::from_le_bytes(
        bytes.as_slice().try_into().expect("len checked"),
    )))
}

struct Record<'a> {
    lamports: u64,
    rent_epoch: u64,
    owner: Pubkey,
    executable: bool,
    data: &'a [u8],
}

impl ReadableAccount for Record<'_> {
    fn lamports(&self) -> u64 {
        self.lamports
    }

    fn data(&self) -> &[u8] {
        self.data
    }

    fn owner(&self) -> &Pubkey {
        &self.owner
    }

    fn executable(&self) -> bool {
        self.executable
    }

    fn rent_epoch(&self) -> u64 {
        self.rent_epoch
    }
}

fn decode_record(bytes: &[u8]) -> Result<Record<'_>> {
    if bytes.len() < 56 {
        bail!("record shorter than 56-byte header");
    }
    let lamports = u64::from_le_bytes(bytes[0..8].try_into().expect("len checked"));
    let rent_epoch = u64::from_le_bytes(bytes[8..16].try_into().expect("len checked"));
    let owner = Pubkey::new_from_array(bytes[16..48].try_into().expect("len checked"));
    let executable = bytes[48] != 0;
    let data_len = u32::from_le_bytes(bytes[52..56].try_into().expect("len checked")) as usize;
    if bytes.len() != 56 + data_len {
        bail!(
            "record length {} disagrees with data_len {data_len}",
            bytes.len()
        );
    }
    Ok(Record {
        lamports,
        rent_epoch,
        owner,
        executable,
        data: &bytes[56..],
    })
}
