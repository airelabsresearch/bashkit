//! `FileSystem::read_chunks`: `cat` and `grep` read a file operand through a
//! backend's sequential reader in bounded chunks and never call `read`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::SystemTime;

use async_trait::async_trait;
use bashkit::{
    Bash, DirEntry, FileSystem, FileSystemExt, FsBackend, FsLimits, FsUsage, InMemoryFs, Metadata,
    PosixFs, Result, SequentialRead,
};

const LINES: usize = 20_000;

fn line(i: usize) -> String {
    format!("line {i:06}\n")
}

/// One file, `/big`, that can only be read in chunks.
struct Streaming {
    inner: InMemoryFs,
    whole_reads: Arc<AtomicUsize>,
    chunks: Arc<AtomicUsize>,
}

struct Chunks {
    data: Vec<u8>,
    at: usize,
    chunks: Arc<AtomicUsize>,
}

#[async_trait]
impl SequentialRead for Chunks {
    async fn next_chunk(&mut self) -> Result<Vec<u8>> {
        let end = (self.at + 10_000).min(self.data.len());
        let chunk = self.data[self.at..end].to_vec();
        self.at = end;
        self.chunks.fetch_add(1, Ordering::SeqCst);
        Ok(chunk)
    }
}

#[async_trait]
impl FsBackend for Streaming {
    async fn read_chunks(&self, path: &Path) -> Result<Option<Box<dyn SequentialRead>>> {
        if path != Path::new("/big") {
            return Ok(None);
        }
        let data = self.inner.read_file(path).await?;
        Ok(Some(Box::new(Chunks {
            data,
            at: 0,
            chunks: self.chunks.clone(),
        })))
    }
    async fn read(&self, path: &Path) -> Result<Vec<u8>> {
        if path == Path::new("/big") {
            self.whole_reads.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.read_file(path).await
    }
    async fn write(&self, p: &Path, c: &[u8]) -> Result<()> {
        self.inner.write_file(p, c).await
    }
    async fn append(&self, p: &Path, c: &[u8]) -> Result<()> {
        self.inner.append_file(p, c).await
    }
    async fn mkdir(&self, p: &Path, r: bool) -> Result<()> {
        self.inner.mkdir(p, r).await
    }
    async fn remove(&self, p: &Path, r: bool) -> Result<()> {
        self.inner.remove(p, r).await
    }
    async fn stat(&self, p: &Path) -> Result<Metadata> {
        self.inner.stat(p).await
    }
    async fn read_dir(&self, p: &Path) -> Result<Vec<DirEntry>> {
        self.inner.read_dir(p).await
    }
    async fn exists(&self, p: &Path) -> Result<bool> {
        self.inner.exists(p).await
    }
    async fn rename(&self, a: &Path, b: &Path) -> Result<()> {
        self.inner.rename(a, b).await
    }
    async fn copy(&self, a: &Path, b: &Path) -> Result<()> {
        self.inner.copy(a, b).await
    }
    async fn symlink(&self, t: &Path, l: &Path) -> Result<()> {
        self.inner.symlink(t, l).await
    }
    async fn read_link(&self, p: &Path) -> Result<PathBuf> {
        self.inner.read_link(p).await
    }
    async fn chmod(&self, p: &Path, m: u32) -> Result<()> {
        self.inner.chmod(p, m).await
    }
    async fn set_modified_time(&self, p: &Path, t: SystemTime) -> Result<()> {
        self.inner.set_modified_time(p, t).await
    }
    fn usage(&self) -> FsUsage {
        self.inner.usage()
    }
    fn limits(&self) -> FsLimits {
        self.inner.limits()
    }
}

async fn bash() -> (Bash, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let inner = InMemoryFs::new();
    let text: String = (0..LINES).map(line).collect();
    inner
        .write_file(Path::new("/big"), text.as_bytes())
        .await
        .unwrap();
    inner
        .write_file(Path::new("/small"), b"tiny\n")
        .await
        .unwrap();
    let whole = Arc::new(AtomicUsize::new(0));
    let chunks = Arc::new(AtomicUsize::new(0));
    let fs = PosixFs::new(Streaming {
        inner,
        whole_reads: whole.clone(),
        chunks: chunks.clone(),
    });
    (Bash::builder().fs(Arc::new(fs)).build(), whole, chunks)
}

#[tokio::test]
async fn cat_reads_a_file_operand_in_chunks() {
    let (mut bash, whole, chunks) = bash().await;
    // `cat` streams only when the run has an output sink.
    let got = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
    let sink = got.clone();
    bash.execute("cat /big")
        .stdout_fn(move |bytes| {
            let sink = sink.clone();
            async move {
                sink.lock().unwrap().extend_from_slice(&bytes);
                Ok(())
            }
        })
        .await
        .unwrap();
    let expected: String = (0..LINES).map(line).collect();
    assert_eq!(
        String::from_utf8(got.lock().unwrap().clone()).unwrap(),
        expected
    );
    assert_eq!(whole.load(Ordering::SeqCst), 0, "cat read the whole file");
    assert!(chunks.load(Ordering::SeqCst) > 10);
}

#[tokio::test]
async fn grep_scans_a_file_operand_in_chunks_across_chunk_boundaries() {
    let (mut bash, whole, _) = bash().await;
    let out = bash
        .exec("grep -c line /big; grep 'line 019999' /big")
        .await
        .unwrap();
    assert_eq!(out.stdout, format!("{LINES}\nline 019999\n"));
    assert_eq!(whole.load(Ordering::SeqCst), 0, "grep read the whole file");
}

#[tokio::test]
async fn a_backend_without_a_reader_keeps_the_whole_file_path() {
    let (mut bash, whole, chunks) = bash().await;
    let out = bash.exec("cat /small").await.unwrap();
    assert_eq!(out.stdout, "tiny\n");
    assert_eq!(whole.load(Ordering::SeqCst), 0);
    assert_eq!(chunks.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_missing_file_reports_like_cat_without_a_reader() {
    let (mut bash, _, _) = bash().await;
    let out = bash.exec("cat /nope; echo $?").await.unwrap();
    assert!(out.stderr.contains("/nope"));
    assert!(out.stdout.ends_with("1\n"));
}
