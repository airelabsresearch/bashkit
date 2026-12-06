//! Appending to a lower-layer file copies it up. The copy must not reserve
//! double the file's size: peak heap is the lower file, the copy-up buffer and
//! the upper layer's stored copy.

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bashkit::{FileSystem, InMemoryFs, OverlayFs};

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grow(by: usize) {
    let now = LIVE.fetch_add(by, Ordering::SeqCst) + by;
    PEAK.fetch_max(now, Ordering::SeqCst);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grow(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::SeqCst);
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if new_size > layout.size() {
            grow(new_size - layout.size());
        } else {
            LIVE.fetch_sub(layout.size() - new_size, Ordering::SeqCst);
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

#[tokio::test]
async fn append_to_a_lower_file_does_not_double_the_copy_up_buffer() {
    const FILE: usize = 8 * 1024 * 1024;
    let lower = Arc::new(InMemoryFs::new());
    lower
        .write_file(Path::new("/big"), &vec![b'x'; FILE])
        .await
        .unwrap();
    let overlay = OverlayFs::new(lower);

    let start = LIVE.load(Ordering::SeqCst);
    PEAK.store(start, Ordering::SeqCst);
    overlay.append_file(Path::new("/big"), b"y").await.unwrap();
    let extra = PEAK.load(Ordering::SeqCst) - start;

    // The copy-up buffer plus the upper layer's copy; allow a little slack.
    assert!(
        extra < FILE * 5 / 2,
        "append peaked at {extra} bytes above the start for a {FILE} byte file"
    );
}
