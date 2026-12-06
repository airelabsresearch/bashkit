//! SPIKE (not for upstream): peak heap allocated on top of the caller's own bytes while one step runs, with a ceiling for a
//! 16 MiB file so a copy added back to the step path fails here. Native heap only: this is not the
//! deployed Worker's isolate memory, which is unmeasured.
//! Run with `cargo test -p bashkit-workspace --test step_memory_probe -- --nocapture`.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let now = LIVE.fetch_add(layout.size(), Ordering::SeqCst) + layout.size();
        PEAK.fetch_max(now, Ordering::SeqCst);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::SeqCst);
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if new_size > layout.size() {
            let now = LIVE.fetch_add(new_size - layout.size(), Ordering::SeqCst) + new_size
                - layout.size();
            PEAK.fetch_max(now, Ordering::SeqCst);
        } else {
            LIVE.fetch_sub(layout.size() - new_size, Ordering::SeqCst);
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

use async_trait::async_trait;
use bashkit::{
    Bash, ExecutionLimits, FileSystem, FsLimits, LazyDirEntry, LazyFileContent, LazyFs,
    LazyProvider, OverlayFs, PosixFs,
};
use std::path::Path;

const MIB: usize = 1024 * 1024;

/// One 16 MiB file, produced on demand and never held by the provider.
struct Blob;
#[async_trait]
impl LazyProvider for Blob {
    async fn read_dir(
        &self,
        path: &Path,
        _max: usize,
    ) -> bashkit::Result<Option<Vec<LazyDirEntry>>> {
        Ok((path == Path::new("/"))
            .then(|| vec![LazyDirEntry::file("big.bin").with_size(16 * MIB as u64)]))
    }
    async fn read_file(&self, path: &Path, _max: u64) -> bashkit::Result<Option<LazyFileContent>> {
        Ok((path == Path::new("/big.bin"))
            .then(|| LazyFileContent::Bytes(block().repeat(16 * MIB / 64))))
    }
    async fn read_chunks(
        &self,
        path: &Path,
    ) -> bashkit::Result<Option<Box<dyn bashkit::SequentialRead>>> {
        Ok((path == Path::new("/big.bin"))
            .then(|| Box::new(Gen { left: 16 * MIB }) as Box<dyn bashkit::SequentialRead>))
    }
}

/// 64-byte lines, so `grep` sees many short lines.
fn block() -> Vec<u8> {
    let mut b = vec![b'x'; 63];
    b.push(b'\n');
    b
}

struct Gen {
    left: usize,
}

#[async_trait]
impl bashkit::SequentialRead for Gen {
    async fn next_chunk(&mut self) -> bashkit::Result<Vec<u8>> {
        let n = self.left.min(64 * 1024);
        self.left -= n;
        Ok(block().repeat(n / 64))
    }
}

async fn peak_of<F: std::future::Future>(work: F) -> (F::Output, usize) {
    let start = LIVE.load(Ordering::SeqCst);
    PEAK.store(start, Ordering::SeqCst);
    let out = work.await;
    (out, PEAK.load(Ordering::SeqCst).saturating_sub(start))
}

fn limits() -> FsLimits {
    FsLimits::new()
        .max_file_size(64 * MIB as u64)
        .max_total_bytes(64 * MIB as u64)
}

#[tokio::test]
async fn lazy_under_empty_overlay_memory() {
    let held = 16 * MIB;
    for (label, cmd) in [
        ("stat only            ", "stat -c %s /big.bin"),
        ("wc -c < file (read)  ", "wc -c < /big.bin"),
        ("cat | wc -c          ", "cat /big.bin | wc -c"),
        ("cat (sink)           ", "cat /big.bin"),
        ("grep -c (sink)       ", "grep -c x /big.bin"),
        ("append (copy-up)     ", "echo x >> /big.bin"),
        ("overwrite            ", "echo x > /big.bin"),
    ] {
        let lazy = LazyFs::with_limits(Blob, limits()).without_content_cache();
        let overlay = Arc::new(OverlayFs::with_empty_upper(
            Arc::new(PosixFs::new(lazy)),
            limits(),
        ));
        let mut bash = Bash::builder()
            .fs(overlay.clone())
            .limits(ExecutionLimits::default().max_live_intermediate_bytes(512 * MIB as u64))
            .build();
        let (r, p) = peak_of(async {
            bash.execute(cmd)
                .stdout_fn(|_| async { Ok(()) })
                .await
                .unwrap()
        })
        .await;
        println!(
            "{label} exit={} extra peak = {:.2}x the file",
            r.exit_code,
            p as f64 / held as f64
        );
        let _ = overlay.read_file(Path::new("/big.bin")).await;
    }
}
