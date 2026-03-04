use anyhow::{Result, anyhow};
use clap::{Parser, ValueEnum};
use crossbeam_channel::{Receiver, Sender, bounded};
use jwalk::WalkDir;
use rayon::prelude::*;
use std::ffi::OsStr;
use std::fs;
use std::io::{self, Write};
use std::os::windows::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::thread;
use std::thread::JoinHandle;
use std::time::Duration;

use windows::Win32::Foundation::*;
use windows::Win32::Storage::FileSystem::*;
use windows::core::PCWSTR;

#[derive(Default)]
struct DeleteStats {
    deleted: AtomicU64,
    deferred: AtomicU64,
    failed: AtomicU64,
    discovered: AtomicU64,
    locked_paths: Mutex<Vec<PathBuf>>,
}

const MAX_LOCKED_REPORT: usize = 200;

#[derive(Parser)]
struct Cli {
    path: String,

    #[arg(long)]
    threads: Option<usize>,

    #[arg(long, default_value = "100000")]
    queue: usize,

    #[arg(long)]
    no_progress: bool,

    #[arg(long)]
    instant: bool,

    #[arg(long, hide = true)]
    skip_rename: bool,

    #[arg(long, value_enum, default_value = "bilingual")]
    lang: Language,
}

#[derive(Copy, Clone, Debug, ValueEnum)]
enum Language {
    #[value(name = "zh-cn", alias = "zh")]
    ZhCn,
    En,
    Bilingual,
}

fn text(lang: Language, zh: &str, en: &str) -> String {
    match lang {
        Language::ZhCn => zh.to_string(),
        Language::En => en.to_string(),
        Language::Bilingual => format!("{} / {}", zh, en),
    }
}

fn to_wide(path: &Path) -> Vec<u16> {
    let mut s = path.to_string_lossy().to_string();
    if !s.starts_with(r"\\?\") {
        s = format!(r"\\?\{}", s);
    }
    OsStr::new(&s).encode_wide().chain(Some(0)).collect()
}

fn schedule_delete_on_reboot(path: &Path) -> bool {
    let wide = to_wide(path);
    unsafe {
        MoveFileExW(
            PCWSTR(wide.as_ptr()),
            PCWSTR::null(),
            MOVE_FILE_FLAGS(MOVEFILE_DELAY_UNTIL_REBOOT.0),
        )
        .is_ok()
    }
}

fn delete_native_fast(path: &Path, stats: &Arc<DeleteStats>) {
    let wide = to_wide(path);

    unsafe {
        if DeleteFileW(PCWSTR(wide.as_ptr())).is_ok()
            || RemoveDirectoryW(PCWSTR(wide.as_ptr())).is_ok()
        {
            stats.deleted.fetch_add(1, Ordering::Relaxed);
            return;
        }

        let code = std::io::Error::last_os_error().raw_os_error().unwrap_or(0) as u32;

        // 自动清除只读并重试
        if code == ERROR_ACCESS_DENIED.0 {
            let _ = SetFileAttributesW(
                PCWSTR(wide.as_ptr()),
                FILE_FLAGS_AND_ATTRIBUTES(FILE_ATTRIBUTE_NORMAL.0),
            );
            if DeleteFileW(PCWSTR(wide.as_ptr())).is_ok()
                || RemoveDirectoryW(PCWSTR(wide.as_ptr())).is_ok()
            {
                stats.deleted.fetch_add(1, Ordering::Relaxed);
                return;
            }
        }

        // 锁定文件或仍无法删除
        if code == ERROR_SHARING_VIOLATION.0
            || code == ERROR_LOCK_VIOLATION.0
            || code == ERROR_USER_MAPPED_FILE.0
            || code == ERROR_ACCESS_DENIED.0
        {
            if schedule_delete_on_reboot(path) {
                stats.deferred.fetch_add(1, Ordering::Relaxed);
            } else {
                stats.failed.fetch_add(1, Ordering::Relaxed);
                if let Ok(mut locked) = stats.locked_paths.lock() {
                    if locked.len() < MAX_LOCKED_REPORT {
                        locked.push(path.to_path_buf());
                    }
                }
            }
            return;
        }

        // 其他错误
        stats.failed.fetch_add(1, Ordering::Relaxed);
    }
}

fn worker(rx: Receiver<PathBuf>, stats: Arc<DeleteStats>) {
    while let Ok(path) = rx.recv() {
        delete_native_fast(&path, &stats);
    }
}

fn start_workers(
    threads: usize,
    rx: Receiver<PathBuf>,
    stats: Arc<DeleteStats>,
) -> Vec<JoinHandle<()>> {
    let mut handles = Vec::with_capacity(threads);
    for _ in 0..threads {
        let r = rx.clone();
        let s = stats.clone();
        handles.push(thread::spawn(move || worker(r, s)));
    }
    handles
}

fn scanner(root: PathBuf, tx: Sender<PathBuf>, stats: &Arc<DeleteStats>) {
    WalkDir::new(&root)
        .skip_hidden(false)
        .into_iter()
        .par_bridge()
        .for_each(|entry| {
            if let Ok(e) = entry {
                let path = e.path().to_path_buf();
                let _ = tx.send(path.clone());
                stats.discovered.fetch_add(1, Ordering::Relaxed);
            }
        });
}

fn rename_fast(path: &Path) -> Result<PathBuf> {
    let parent = path.parent().ok_or(anyhow!("invalid path"))?;
    let tmp = parent.join(format!(".__delete_tmp_{}", rand::random::<u64>()));
    fs::rename(path, &tmp)?;
    Ok(tmp)
}

fn make_progress_bar(width: usize, processed: u64, discovered: u64) -> String {
    if discovered == 0 {
        return format!("[{}]", " ".repeat(width));
    }
    let filled = ((processed.saturating_mul(width as u64)) / discovered).min(width as u64) as usize;
    format!("[{}{}]", "#".repeat(filled), "-".repeat(width - filled))
}

fn progress(stats: Arc<DeleteStats>, done: Arc<AtomicBool>, lang: Language) {
    let mut last = 0;
    while !done.load(Ordering::Relaxed) {
        thread::sleep(Duration::from_secs(1));
        let processed = stats.deleted.load(Ordering::Relaxed)
            + stats.deferred.load(Ordering::Relaxed)
            + stats.failed.load(Ordering::Relaxed);
        let discovered = stats.discovered.load(Ordering::Relaxed);
        let speed = processed.saturating_sub(last);
        let bar = make_progress_bar(28, processed, discovered);
        let percent = if discovered > 0 {
            ((processed * 100) / discovered).min(100)
        } else {
            0
        };
        print!(
            "\r{} {} {:>3}% {}/{} {:>8}/s",
            text(lang, "删除中", "Deleting"),
            bar,
            percent,
            processed,
            discovered,
            speed
        );
        let _ = io::stdout().flush();
        last = processed;
    }
    println!();
}

fn fast_delete(
    path: &Path,
    threads: usize,
    queue: usize,
    progress_enabled: bool,
    skip_rename: bool,
    lang: Language,
) -> Result<()> {
    if !path.exists() {
        return Err(anyhow!("path not found"));
    }

    let target = if skip_rename {
        path.to_path_buf()
    } else {
        rename_fast(path)?
    };

    let (tx, rx) = bounded::<PathBuf>(queue);
    let stats = Arc::new(DeleteStats::default());
    let done = Arc::new(AtomicBool::new(false));

    let workers = start_workers(threads, rx, stats.clone());

    let progress_handle = if progress_enabled {
        let s = stats.clone();
        let d = done.clone();
        Some(thread::spawn(move || progress(s, d, lang)))
    } else {
        None
    };

    scanner(target.clone(), tx.clone(), &stats);
    drop(tx);

    for w in workers {
        let _ = w.join();
    }
    done.store(true, Ordering::Relaxed);
    if let Some(h) = progress_handle {
        let _ = h.join();
    }

    println!(
        "{}: {} deleted, {} deferred, {} failed",
        text(lang, "删除结果", "Deletion result"),
        stats.deleted.load(Ordering::Relaxed),
        stats.deferred.load(Ordering::Relaxed),
        stats.failed.load(Ordering::Relaxed),
    );

    if let Ok(locked) = stats.locked_paths.lock() {
        if !locked.is_empty() {
            println!(
                "{}",
                text(
                    lang,
                    "被占用文件列表（重启后删除）:",
                    "Locked files (will delete on reboot):"
                )
            );
            for p in locked.iter() {
                println!("{}", p.display());
            }
        }
    }

    Ok(())
}

fn auto_threads_from_cpu(cpu_count: usize) -> usize {
    (cpu_count * 2).clamp(1, 32)
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let lang = cli.lang;

    let threads = cli
        .threads
        .unwrap_or(auto_threads_from_cpu(num_cpus::get()));
    let queue = cli.queue;

    println!(
        "{}: {} threads, queue {}",
        text(lang, "配置", "Config"),
        threads,
        queue
    );

    fast_delete(
        Path::new(&cli.path),
        threads,
        queue,
        !cli.no_progress,
        cli.skip_rename,
        lang,
    )?;

    println!("{}", text(lang, "删除完成", "Deletion completed"));

    Ok(())
}
