use anyhow::{Result, anyhow};
use clap::Parser;
use crossbeam_channel::{Receiver, Sender, bounded};
use jwalk::WalkDir;
use std::ffi::OsStr;
use std::fs;
use std::os::windows::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::thread;
use std::thread::JoinHandle;
use std::time::Duration;

use windows::Win32::Storage::FileSystem::*;
use windows::core::PCWSTR;

#[derive(Parser)]
struct Cli {
    path: String,

    #[arg(long)]
    threads: Option<usize>,

    #[arg(long, default_value = "20000")]
    queue: usize,

    #[arg(long)]
    no_progress: bool,
}

fn to_wide(path: &Path) -> Vec<u16> {
    let mut s = path.to_string_lossy().to_string();

    if !s.starts_with(r"\\?\") {
        s = format!(r"\\?\{}", s);
    }

    OsStr::new(&s).encode_wide().chain(Some(0)).collect()
}

fn delete_native(path: &Path) {
    let wide = to_wide(path);

    unsafe {
        if !DeleteFileW(PCWSTR(wide.as_ptr())).is_ok() {
            let _ = RemoveDirectoryW(PCWSTR(wide.as_ptr()));
        }
    }
}

fn worker(rx: Receiver<PathBuf>, counter: Arc<AtomicU64>) {
    while let Ok(path) = rx.recv() {
        delete_native(&path);

        counter.fetch_add(1, Ordering::Relaxed);
    }
}

fn scanner(root: PathBuf, tx: Sender<PathBuf>) {
    let mut dirs = Vec::new();

    for entry in WalkDir::new(root) {
        if let Ok(e) = entry {
            let path = e.path().to_path_buf();

            if e.file_type().is_dir() {
                dirs.push(path);
            } else {
                let _ = tx.send(path);
            }
        }
    }

    dirs.sort_by_key(|p| std::cmp::Reverse(p.components().count()));

    for dir in dirs {
        let _ = tx.send(dir);
    }
}

fn rename_fast(path: &Path) -> Result<PathBuf> {
    let parent = path.parent().ok_or(anyhow!("invalid path"))?;

    let tmp = parent.join(format!(".__delete_tmp_{}", rand::random::<u64>()));

    fs::rename(path, &tmp)?;

    Ok(tmp)
}

fn auto_threads_from_cpu(cpu_count: usize) -> usize {
    (cpu_count * 2).clamp(1, 16)
}

fn progress(counter: Arc<AtomicU64>, done: Arc<AtomicBool>) {
    let mut last = 0;

    while !done.load(Ordering::Relaxed) {
        thread::sleep(Duration::from_secs(1));

        let now = counter.load(Ordering::Relaxed);

        let speed = now - last;

        println!("已删除 {:>12} 项  {:>10}/秒", now, speed);

        last = now;
    }
}

fn start_workers(
    threads: usize,
    rx: Receiver<PathBuf>,
    counter: Arc<AtomicU64>,
) -> Vec<JoinHandle<()>> {
    let mut handles = Vec::with_capacity(threads);

    for _ in 0..threads {
        let r = rx.clone();
        let c = counter.clone();

        handles.push(thread::spawn(move || worker(r, c)));
    }

    handles
}

fn fast_delete(path: &Path, threads: usize, queue: usize, progress_enabled: bool) -> Result<()> {
    if !path.exists() {
        return Err(anyhow!("path not found"));
    }

    println!("重命名阶段...");

    let renamed = rename_fast(path)?;

    println!("目标已移动到 {}", renamed.display());

    let (tx, rx) = bounded::<PathBuf>(queue);

    let counter = Arc::new(AtomicU64::new(0));
    let done = Arc::new(AtomicBool::new(false));

    let workers = start_workers(threads, rx, counter.clone());

    if progress_enabled {
        let c = counter.clone();
        let d = done.clone();

        thread::spawn(move || progress(c, d));
    }

    println!("扫描与删除已开始");

    scanner(renamed.clone(), tx.clone());

    drop(tx);

    for worker in workers {
        let _ = worker.join();
    }

    done.store(true, Ordering::Relaxed);

    Ok(())
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    let auto_threads = auto_threads_from_cpu(num_cpus::get());
    let threads = cli.threads.unwrap_or(auto_threads);

    println!("线程数(自动计算): {}", auto_threads);
    if cli.threads.is_some() {
        println!("线程数(实际生效): {}（手动覆盖）", threads);
    } else {
        println!("线程数(实际生效): {}", threads);
    }
    println!("队列长度: {}", cli.queue);

    fast_delete(Path::new(&cli.path), threads, cli.queue, !cli.no_progress)?;

    println!("删除完成");

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn make_temp_dir(prefix: &str) -> PathBuf {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("{}_{}_{}", prefix, std::process::id(), stamp));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn 自动线程数会被限制() {
        assert_eq!(auto_threads_from_cpu(0), 1);
        assert_eq!(auto_threads_from_cpu(1), 2);
        assert_eq!(auto_threads_from_cpu(8), 16);
        assert_eq!(auto_threads_from_cpu(20), 16);
    }

    #[test]
    fn 宽字符路径会自动补前缀() {
        let path = Path::new(r"C:\temp\demo");
        let wide = to_wide(path);
        assert_eq!(wide.last().copied(), Some(0));

        let decoded = String::from_utf16(&wide[..wide.len() - 1]).unwrap();
        assert!(decoded.starts_with(r"\\?\"));
    }

    #[test]
    fn 宽字符路径不会重复补前缀() {
        let path = Path::new(r"\\?\C:\temp\demo");
        let wide = to_wide(path);
        let decoded = String::from_utf16(&wide[..wide.len() - 1]).unwrap();

        assert_eq!(decoded.matches(r"\\?\").count(), 1);
    }

    #[test]
    fn 快速重命名会移动到临时目录名() {
        let root = make_temp_dir("blitz_del_test");
        let source = root.join("victim");

        fs::create_dir_all(&source).unwrap();
        fs::write(source.join("a.txt"), b"x").unwrap();

        let moved = rename_fast(&source).unwrap();

        assert!(!source.exists());
        assert!(moved.exists());
        assert!(
            moved
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap()
                .starts_with(".__delete_tmp_")
        );

        fs::remove_dir_all(&moved).unwrap();
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    #[ignore = "性能测试；按需手动运行"]
    fn 删除性能冒烟测试() {
        let root_parent = make_temp_dir("blitz_del_perf");
        let target = root_parent.join("target");
        fs::create_dir_all(&target).unwrap();

        let dirs = 100;
        let files_per_dir = 100;

        for d in 0..dirs {
            let dir = target.join(format!("d{d}"));
            fs::create_dir_all(&dir).unwrap();

            for f in 0..files_per_dir {
                fs::write(dir.join(format!("f{f}.tmp")), b"x").unwrap();
            }
        }

        let start = Instant::now();
        fast_delete(&target, 16, 20_000, false).unwrap();
        let elapsed = start.elapsed();

        assert!(!target.exists());
        assert!(elapsed.as_secs() < 60, "性能冒烟测试过慢: {elapsed:?}");

        let items = (dirs * files_per_dir) as f64;
        let throughput = items / elapsed.as_secs_f64();

        println!(
            "删除性能冒烟测试: 已删除 {} 个文件, 耗时 {:?}（{:.0} 文件/秒）",
            dirs * files_per_dir,
            elapsed,
            throughput
        );

        fs::remove_dir_all(&root_parent).unwrap();
    }
}
