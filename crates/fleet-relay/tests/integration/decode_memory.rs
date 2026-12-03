//! A decode never holds more heap than it reserved from the peer's budget.
//!
//! A counting allocator measures the decoding thread's live heap; its peak
//! during `codec::read_reserving` must stay within the bytes the reader asked
//! for. References make a small message expand into many nodes, so these
//! inputs are the shapes a peer would send to outgrow its reservation.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use fleet_relay::codec::read_reserving;

struct Counting;

thread_local! {
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
}

fn record(size: usize, sign: isize) {
    let delta = size.cast_signed() * sign;
    // `try_with`: the allocator also runs while a thread's locals are torn down.
    let _ = LIVE.try_with(|live| {
        let now = live.get() + delta;
        live.set(now);
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(now)));
    });
}

// SAFETY: every method forwards to `System` with the caller's arguments and
// only counts around it, in thread-locals that never allocate.
#[expect(unsafe_code, reason = "a counting global allocator")]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: forwarded unchanged.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            record(layout.size(), 1);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: forwarded unchanged; `ptr` came from this allocator.
        unsafe { System.dealloc(ptr, layout) };
        record(layout.size(), -1);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // Counted as if the old and new blocks were both live for the copy.
        record(new_size, 1);
        // SAFETY: forwarded unchanged; `ptr` came from this allocator.
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        record(
            if new.is_null() {
                new_size
            } else {
                layout.size()
            },
            -1,
        );
        new
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

fn varint(mut value: usize, out: &mut Vec<u8>) {
    loop {
        let [low, ..] = value.to_le_bytes();
        if value < 0x80 {
            out.push(low);
            return;
        }
        out.push(low | 0x80);
        value >>= 7;
    }
}

/// The first value is a 1-byte buffer; every later one references it.
fn buffer_or_reference(first: bool, out: &mut Vec<u8>) {
    if first {
        out.extend([0x5c, 0x01, 0x01, 0x00]);
    } else {
        out.extend([0x5e, 0x01]);
    }
}

/// `{k0: buffer, k1: ^buffer, …}`.
fn referenced_object(entries: usize) -> Vec<u8> {
    let mut bytes = vec![0xff, 0x0f, 0x6f];
    for i in 0..entries {
        let key = format!("k{i}");
        bytes.push(0x22);
        varint(key.len(), &mut bytes);
        bytes.extend_from_slice(key.as_bytes());
        buffer_or_reference(i == 0, &mut bytes);
    }
    bytes.push(0x7b);
    varint(entries, &mut bytes);
    bytes
}

/// `Map { 0 => buffer, 1 => ^buffer, … }`.
fn referenced_map(entries: usize) -> Vec<u8> {
    let mut bytes = vec![0xff, 0x0f, 0x3b];
    for i in 0..entries {
        bytes.push(0x49);
        varint(i * 2, &mut bytes);
        buffer_or_reference(i == 0, &mut bytes);
    }
    bytes.push(0x3a);
    varint(entries * 2, &mut bytes);
    bytes
}

/// `[buffer, ^buffer, …]`.
fn referenced_array(items: usize) -> Vec<u8> {
    let mut bytes = vec![0xff, 0x0f, 0x41];
    varint(items, &mut bytes);
    for i in 0..items {
        buffer_or_reference(i == 0, &mut bytes);
    }
    bytes.extend([0x24, 0x00]);
    varint(items, &mut bytes);
    bytes
}

#[test]
fn decoding_never_holds_more_than_it_reserved() {
    // 11 bytes: a sparse array of 65,536 holes.
    let sparse = vec![
        0xff, 0x0f, 0x61, 0x80, 0x80, 0x04, 0x40, 0x00, 0x80, 0x80, 0x04,
    ];
    let inputs = [
        ("object of 3,500 references", referenced_object(3_500)),
        ("map of 2,000 references", referenced_map(2_000)),
        ("array of 3,500 references", referenced_array(3_500)),
        ("sparse array", sparse),
    ];
    for (shape, input) in inputs {
        let mut granted = 0_usize;
        LIVE.with(|live| live.set(0));
        PEAK.with(|peak| peak.set(0));
        let value = read_reserving(&input, &mut |more| {
            granted += more;
            true
        });
        let peak = PEAK.with(Cell::get);
        assert!(value.is_ok(), "{shape}: {:?}", value.err());
        drop(value);
        assert!(
            peak <= granted.cast_signed(),
            "{shape}: {peak} bytes live, {granted} reserved"
        );
    }
}
