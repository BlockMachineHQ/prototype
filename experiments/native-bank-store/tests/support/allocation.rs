use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
};
struct Counted;
thread_local! {
    static ENABLED: Cell<bool> = const { Cell::new(false) };
    static LARGEST: Cell<usize> = const { Cell::new(0) };
    static TOTAL: Cell<usize> = const { Cell::new(0) };
}
fn count(size: usize) {
    let _ = ENABLED.try_with(|flag| {
        if flag.get() {
            LARGEST.set(LARGEST.get().max(size));
            TOTAL.set(TOTAL.get() + size);
        }
    });
}
unsafe impl GlobalAlloc for Counted {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let value = unsafe { System.alloc(layout) };
        if !value.is_null() {
            count(layout.size());
        }
        value
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe {
            System.dealloc(ptr, layout);
        }
    }
}
#[global_allocator]
static ALLOCATOR: Counted = Counted;
pub fn measure<R>(f: impl FnOnce() -> R) -> (R, usize, usize) {
    LARGEST.set(0);
    TOTAL.set(0);
    ENABLED.set(true);
    let result = f();
    ENABLED.set(false);
    (result, LARGEST.get(), TOTAL.get())
}
