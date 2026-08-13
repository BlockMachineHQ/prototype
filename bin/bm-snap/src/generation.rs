use anyhow::{Context, bail};
use bm_snapshot::{parse_full_snapshot_name, parse_incremental_snapshot_name};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

const META_FILE: &str = "generation.meta";
const POINTER_FILE: &str = "current";
const VERSION: &str = "bm-snap-generation-v2";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mount {
    A,
    B,
}

impl Mount {
    fn as_str(self) -> &'static str {
        match self {
            Self::A => "A",
            Self::B => "B",
        }
    }
    fn parse(value: &str) -> Option<Self> {
        match value {
            "A" => Some(Self::A),
            "B" => Some(Self::B),
            _ => None,
        }
    }
    pub fn other(self) -> Self {
        match self {
            Self::A => Self::B,
            Self::B => Self::A,
        }
    }
}

#[derive(Debug)]
pub struct Generation {
    pub mount: Mount,
    pub dir: PathBuf,
    pub full_name: String,
    pub full_slot: u64,
    pub full_len: u64,
    pub full_digest: [u8; 32],
    pub incremental_name: String,
    pub incremental_slot: u64,
    pub incremental_len: u64,
    pub incremental_digest: [u8; 32],
}

impl Generation {
    pub fn archive_path(&self, name: &str) -> Option<(PathBuf, u64)> {
        if name == self.full_name {
            Some((self.dir.join(&self.full_name), self.full_len))
        } else if name == self.incremental_name {
            Some((self.dir.join(&self.incremental_name), self.incremental_len))
        } else {
            None
        }
    }
}

#[derive(Default)]
pub struct Published {
    pub active: Option<Arc<Generation>>,
    pub retired: Option<Arc<Generation>>,
}

pub type Publication = Arc<RwLock<Published>>;

#[derive(Clone, Debug)]
pub struct Pointer {
    pub active_mount: Mount,
    pub active_dir: String,
    pub retired_mount: Option<Mount>,
    pub retired_dir: Option<String>,
    pub retired_at: u64,
}

pub struct Layout {
    pub a: PathBuf,
    pub b: PathBuf,
    pub state: PathBuf,
}

impl Layout {
    pub fn mount(&self, mount: Mount) -> &Path {
        match mount {
            Mount::A => &self.a,
            Mount::B => &self.b,
        }
    }

    pub fn prepare(&self) -> anyhow::Result<()> {
        for dir in [&self.a, &self.b, &self.state] {
            fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
            sync_dir(dir.parent().unwrap_or(dir))?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn recover(&self) -> anyhow::Result<(Published, Option<Pointer>)> {
        self.recover_inner(None)
    }

    pub fn recover_interruptible(
        &self,
        exit: &AtomicBool,
    ) -> anyhow::Result<(Published, Option<Pointer>)> {
        self.recover_inner(Some(exit))
    }

    fn recover_inner(
        &self,
        exit: Option<&AtomicBool>,
    ) -> anyhow::Result<(Published, Option<Pointer>)> {
        let path = self.state.join(POINTER_FILE);
        if !path.exists() {
            return Ok((Published::default(), None));
        }
        let mut pointer =
            parse_pointer(&fs::read_to_string(&path).context("read current pointer")?)?;
        let dir = safe_child(self.mount(pointer.active_mount), &pointer.active_dir)?;
        let active = Some(Arc::new(load_generation_inner(
            pointer.active_mount,
            &dir,
            exit,
        )?));
        let retired = match (pointer.retired_mount, pointer.retired_dir.as_deref()) {
            (Some(mount), Some(name)) => {
                let dir = safe_child(self.mount(mount), name)?;
                match load_generation_inner(mount, &dir, exit) {
                    Ok(generation) => Some(Arc::new(generation)),
                    Err(error) => {
                        tracing::warn!(dir = %dir.display(), %error, "retired snapshot generation is unavailable; dropping it");
                        if let Err(clear_error) = self.clear_retired(&mut pointer) {
                            tracing::warn!(%clear_error, "could not durably clear retired pointer; mount reuse will retry");
                        }
                        None
                    }
                }
            }
            (None, None) => None,
            _ => unreachable!("pointer parser validates retired fields"),
        };
        Ok((Published { active, retired }, Some(pointer)))
    }

    pub fn partial_dir(&self, mount: Mount) -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        self.mount(mount)
            .join(format!(".partial-{}-{nonce}", std::process::id()))
    }

    pub fn finalize_partial(&self, mut generation: Generation) -> anyhow::Result<Generation> {
        write_metadata(&generation)?;
        sync_dir(&generation.dir)?;
        let name = format!("generation-{}-{}", generation.incremental_slot, now_secs());
        let final_dir = self.mount(generation.mount).join(name);
        fs::rename(&generation.dir, &final_dir).with_context(|| {
            format!(
                "finalize generation {} to {}",
                generation.dir.display(),
                final_dir.display()
            )
        })?;
        sync_dir(self.mount(generation.mount))?;
        generation.dir = final_dir;
        Ok(generation)
    }

    pub fn publish_generation(
        &self,
        generation: &Generation,
        old: Option<&Generation>,
    ) -> anyhow::Result<Pointer> {
        write_metadata(generation)?;
        sync_dir(&generation.dir)?;
        sync_dir(self.mount(generation.mount))?;
        let pointer = Pointer {
            active_mount: generation.mount,
            active_dir: file_name(&generation.dir)?,
            retired_mount: old.map(|value| value.mount),
            retired_dir: old.map(|value| file_name(&value.dir)).transpose()?,
            retired_at: now_secs(),
        };
        atomic_write(&self.state, POINTER_FILE, pointer_body(&pointer).as_bytes())?;
        Ok(pointer)
    }

    pub fn clear_retired(&self, pointer: &mut Pointer) -> anyhow::Result<()> {
        let cleared = Pointer {
            active_mount: pointer.active_mount,
            active_dir: pointer.active_dir.clone(),
            retired_mount: None,
            retired_dir: None,
            retired_at: 0,
        };
        atomic_write(&self.state, POINTER_FILE, pointer_body(&cleared).as_bytes())?;
        *pointer = cleared;
        Ok(())
    }
}

fn load_generation_inner(
    mount: Mount,
    dir: &Path,
    exit: Option<&AtomicBool>,
) -> anyhow::Result<Generation> {
    let text = fs::read_to_string(dir.join(META_FILE)).context("read generation metadata")?;
    let body = verify(&text)?;
    let mut lines = body.lines();
    anyhow::ensure!(
        lines.next() == Some(VERSION),
        "unsupported generation metadata"
    );
    let full_name = value(&mut lines, "full")?.to_owned();
    let full_len = value(&mut lines, "full_len")?.parse()?;
    let full_digest = parse_digest(value(&mut lines, "full_blake3")?)?;
    let incremental_name = value(&mut lines, "incremental")?.to_owned();
    let incremental_len = value(&mut lines, "incremental_len")?.parse()?;
    let incremental_digest = parse_digest(value(&mut lines, "incremental_blake3")?)?;
    anyhow::ensure!(
        lines.next().is_none(),
        "unexpected generation metadata field"
    );
    let full = parse_full_snapshot_name(&full_name).context("invalid full snapshot filename")?;
    let incremental = parse_incremental_snapshot_name(&incremental_name)
        .context("invalid incremental snapshot filename")?;
    anyhow::ensure!(
        incremental.base_slot == full.slot,
        "incompatible snapshot pair"
    );
    exact_len(&dir.join(&full_name), full_len)?;
    exact_len(&dir.join(&incremental_name), incremental_len)?;
    exact_digest(&dir.join(&full_name), full_digest, exit)?;
    exact_digest(&dir.join(&incremental_name), incremental_digest, exit)?;
    Ok(Generation {
        mount,
        dir: dir.to_owned(),
        full_name,
        full_slot: full.slot,
        full_len,
        full_digest,
        incremental_name,
        incremental_slot: incremental.slot,
        incremental_len,
        incremental_digest,
    })
}

fn write_metadata(generation: &Generation) -> anyhow::Result<()> {
    let body = format!(
        "{VERSION}\nfull={}\nfull_len={}\nfull_blake3={}\nincremental={}\nincremental_len={}\nincremental_blake3={}\n",
        generation.full_name,
        generation.full_len,
        blake3::Hash::from_bytes(generation.full_digest),
        generation.incremental_name,
        generation.incremental_len,
        blake3::Hash::from_bytes(generation.incremental_digest),
    );
    atomic_write(&generation.dir, META_FILE, body.as_bytes())
}

fn parse_pointer(text: &str) -> anyhow::Result<Pointer> {
    let body = verify(text)?;
    let mut lines = body.lines();
    anyhow::ensure!(
        lines.next() == Some("bm-snap-current-v1"),
        "unsupported current pointer"
    );
    let active_mount =
        Mount::parse(value(&mut lines, "active_mount")?).context("invalid active mount")?;
    let active_dir = value(&mut lines, "active_dir")?.to_owned();
    let retired = value(&mut lines, "retired_mount")?;
    let retired_mount = if retired == "-" {
        None
    } else {
        Some(Mount::parse(retired).context("invalid retired mount")?)
    };
    let retired_dir_value = value(&mut lines, "retired_dir")?;
    let retired_dir = (retired_dir_value != "-").then(|| retired_dir_value.to_owned());
    let retired_at = value(&mut lines, "retired_at")?.parse()?;
    anyhow::ensure!(
        retired_mount.is_some() == retired_dir.is_some(),
        "incomplete retired pointer"
    );
    anyhow::ensure!(
        retired_mount.is_none_or(|mount| mount != active_mount),
        "active and retired generations use the same mount"
    );
    anyhow::ensure!(lines.next().is_none(), "unexpected current pointer field");
    safe_name(&active_dir)?;
    if let Some(name) = &retired_dir {
        safe_name(name)?;
    }
    Ok(Pointer {
        active_mount,
        active_dir,
        retired_mount,
        retired_dir,
        retired_at,
    })
}

fn pointer_body(pointer: &Pointer) -> String {
    format!(
        "bm-snap-current-v1\nactive_mount={}\nactive_dir={}\nretired_mount={}\nretired_dir={}\nretired_at={}\n",
        pointer.active_mount.as_str(),
        pointer.active_dir,
        pointer.retired_mount.map(Mount::as_str).unwrap_or("-"),
        pointer.retired_dir.as_deref().unwrap_or("-"),
        pointer.retired_at
    )
}

fn atomic_write(dir: &Path, name: &str, body: &[u8]) -> anyhow::Result<()> {
    let checksum = blake3::hash(body).to_hex();
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let tmp = dir.join(format!(".{name}.{}-{nonce}.tmp", std::process::id()));
    let path = dir.join(name);
    let result = (|| {
        let mut file = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
        file.write_all(body)?;
        writeln!(file, "checksum={checksum}")?;
        file.sync_all()?;
        fs::rename(&tmp, &path)?;
        sync_dir(dir)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

fn verify(text: &str) -> anyhow::Result<&str> {
    let (body, checksum_line) = text
        .rsplit_once("checksum=")
        .context("missing metadata checksum")?;
    let expected = checksum_line.trim_end_matches(['\r', '\n']);
    anyhow::ensure!(
        expected.len() == 64 && blake3::hash(body.as_bytes()).to_hex().as_str() == expected,
        "metadata checksum mismatch"
    );
    Ok(body)
}

fn value<'a>(lines: &mut impl Iterator<Item = &'a str>, key: &str) -> anyhow::Result<&'a str> {
    lines
        .next()
        .and_then(|line| line.strip_prefix(&format!("{key}=")))
        .with_context(|| format!("missing {key}"))
}

fn exact_len(path: &Path, expected: u64) -> anyhow::Result<()> {
    let actual = fs::metadata(path)
        .with_context(|| format!("stat {}", path.display()))?
        .len();
    anyhow::ensure!(
        actual == expected,
        "{} length mismatch: expected {expected}, got {actual}",
        path.display()
    );
    Ok(())
}

fn parse_digest(value: &str) -> anyhow::Result<[u8; 32]> {
    value
        .parse::<blake3::Hash>()
        .map(|hash| *hash.as_bytes())
        .context("invalid BLAKE3 digest")
}

fn exact_digest(path: &Path, expected: [u8; 32], exit: Option<&AtomicBool>) -> anyhow::Result<()> {
    let mut file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0u8; 1024 * 1024];
    loop {
        anyhow::ensure!(
            !exit.is_some_and(|flag| flag.load(Ordering::Relaxed)),
            "snapshot recovery interrupted"
        );
        let read = file
            .read(&mut buffer)
            .with_context(|| format!("hash {}", path.display()))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    anyhow::ensure!(
        hasher.finalize().as_bytes() == &expected,
        "{} digest mismatch",
        path.display()
    );
    Ok(())
}

fn safe_child(parent: &Path, name: &str) -> anyhow::Result<PathBuf> {
    safe_name(name)?;
    Ok(parent.join(name))
}
fn safe_name(name: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !name.is_empty()
            && Path::new(name).file_name().and_then(|v| v.to_str()) == Some(name)
            && name != "."
            && name != "..",
        "unsafe generation name"
    );
    Ok(())
}
fn file_name(path: &Path) -> anyhow::Result<String> {
    path.file_name()
        .and_then(|v| v.to_str())
        .map(str::to_owned)
        .context("generation directory has no UTF-8 name")
}
pub fn sync_dir(path: &Path) -> anyhow::Result<()> {
    File::open(path)
        .and_then(|file| file.sync_all())
        .with_context(|| format!("sync directory {}", path.display()))
}
pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn remove_generation(path: &Path) -> anyhow::Result<()> {
    match fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => bail!(error),
    }
}

pub fn clear_mount(path: &Path) -> anyhow::Result<()> {
    for entry in fs::read_dir(path).with_context(|| format!("read {}", path.display()))? {
        let entry = entry?;
        if entry.file_name() == "lost+found" {
            continue;
        }
        let file_type = entry.file_type()?;
        if file_type.is_dir() {
            fs::remove_dir_all(entry.path())?;
        } else {
            fs::remove_file(entry.path())?;
        }
    }
    sync_dir(path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_hash::Hash;

    fn fixture(layout: &Layout, mount: Mount, slot: u64) -> Generation {
        let dir = layout.mount(mount).join(format!("generation-{slot}"));
        fs::create_dir_all(&dir).unwrap();
        let full_name = format!("snapshot-10-{}.tar.zst", Hash::new_unique());
        let incremental_name = format!(
            "incremental-snapshot-10-{slot}-{}.tar.zst",
            Hash::new_unique()
        );
        fs::write(dir.join(&full_name), b"full").unwrap();
        fs::write(dir.join(&incremental_name), b"incremental").unwrap();
        Generation {
            mount,
            dir,
            full_name,
            full_slot: 10,
            full_len: 4,
            full_digest: *blake3::hash(b"full").as_bytes(),
            incremental_name,
            incremental_slot: slot,
            incremental_len: 11,
            incremental_digest: *blake3::hash(b"incremental").as_bytes(),
        }
    }

    #[test]
    fn recovers_only_complete_checksummed_generation() {
        let temp = tempfile::tempdir().unwrap();
        let layout = Layout {
            a: temp.path().join("a"),
            b: temp.path().join("b"),
            state: temp.path().join("state"),
        };
        layout.prepare().unwrap();
        let generation = fixture(&layout, Mount::A, 20);
        layout.publish_generation(&generation, None).unwrap();
        assert_eq!(
            layout.recover().unwrap().0.active.unwrap().incremental_slot,
            20
        );
        fs::write(generation.dir.join(META_FILE), b"corrupt").unwrap();
        assert!(layout.recover().is_err());
    }

    #[test]
    fn incomplete_partial_is_ignored_without_pointer() {
        let temp = tempfile::tempdir().unwrap();
        let layout = Layout {
            a: temp.path().join("a"),
            b: temp.path().join("b"),
            state: temp.path().join("state"),
        };
        layout.prepare().unwrap();
        fs::create_dir(layout.partial_dir(Mount::A)).unwrap();
        assert!(layout.recover().unwrap().0.active.is_none());
    }

    #[test]
    fn pointer_switch_selects_new_generation_and_records_old() {
        let temp = tempfile::tempdir().unwrap();
        let layout = Layout {
            a: temp.path().join("a"),
            b: temp.path().join("b"),
            state: temp.path().join("state"),
        };
        layout.prepare().unwrap();
        let old = fixture(&layout, Mount::A, 20);
        layout.publish_generation(&old, None).unwrap();
        let new = fixture(&layout, Mount::B, 30);
        let pointer = layout.publish_generation(&new, Some(&old)).unwrap();
        assert_eq!(
            pointer.retired_dir.as_deref(),
            old.dir.file_name().and_then(|v| v.to_str())
        );
        let recovered = layout.recover().unwrap().0;
        assert_eq!(recovered.active.unwrap().incremental_slot, 30);
        assert_eq!(recovered.retired.unwrap().incremental_slot, 20);
    }

    #[test]
    fn valid_active_recovers_and_clears_missing_retired() {
        let temp = tempfile::tempdir().unwrap();
        let layout = Layout {
            a: temp.path().join("a"),
            b: temp.path().join("b"),
            state: temp.path().join("state"),
        };
        layout.prepare().unwrap();
        let old = fixture(&layout, Mount::A, 20);
        let active = fixture(&layout, Mount::B, 30);
        layout.publish_generation(&active, Some(&old)).unwrap();
        fs::remove_dir_all(&old.dir).unwrap();

        let (published, pointer) = layout.recover().unwrap();
        assert_eq!(published.active.unwrap().incremental_slot, 30);
        assert!(published.retired.is_none());
        let pointer = pointer.unwrap();
        assert!(pointer.retired_mount.is_none());
        assert!(pointer.retired_dir.is_none());
        assert!(layout.recover().unwrap().0.active.is_some());
    }

    #[test]
    fn archive_digest_corruption_is_rejected() {
        let temp = tempfile::tempdir().unwrap();
        let layout = Layout {
            a: temp.path().join("a"),
            b: temp.path().join("b"),
            state: temp.path().join("state"),
        };
        layout.prepare().unwrap();
        let generation = fixture(&layout, Mount::A, 20);
        layout.publish_generation(&generation, None).unwrap();
        fs::write(generation.dir.join(&generation.full_name), b"fail").unwrap();
        assert!(layout.recover().is_err());
    }

    #[test]
    fn clear_mount_preserves_filesystem_lost_and_found() {
        let temp = tempfile::tempdir().unwrap();
        let mount = temp.path();
        fs::create_dir(mount.join("lost+found")).unwrap();
        fs::create_dir(mount.join("stale-generation")).unwrap();
        fs::write(mount.join("stale-file"), b"stale").unwrap();

        clear_mount(mount).unwrap();

        assert!(mount.join("lost+found").is_dir());
        assert!(!mount.join("stale-generation").exists());
        assert!(!mount.join("stale-file").exists());
    }
}
