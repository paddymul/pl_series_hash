#![allow(clippy::unused_unit)]
use std::borrow::Cow;
use std::hash::Hasher;

use polars::prelude::*;
use polars_arrow::array::{Array, PrimitiveArray, Utf8ViewArray, View};
use polars_arrow::bitmap::utils::BitmapIter;
use polars_arrow::bitmap::Bitmap;
use polars_arrow::buffer::Buffer;
use polars_arrow::types::NativeType;
use pyo3_polars::derive::polars_expr;
use twox_hash::XxHash3_64;

// String records are hashed straight out of the memory polars keeps them in,
// which is only the byte stream described below on a little endian machine.
#[cfg(target_endian = "big")]
compile_error!("pl-series-hash only supports little endian targets");

const SEED: u64 = 1234;

// XXH3 only uses its 192 byte secret for more than 240 bytes of input, and
// with a seed the secret has to be derived from it first.
const SHORT_STREAM: usize = 240;

// The byte stream of a series, described below for each kind of dtype, is
// hashed with the 64 bit XXH3.
//
// A streaming XXH3 hasher derives and allocates its secret when it is made.
// That is nothing next to a column, but an array hashes one short series for
// every row. So the first 240 bytes are kept here, and the streaming hasher is
// only made if more turn up. A stream that stays short is hashed in one call,
// which gives the same hash as streaming it.
struct StreamHasher {
    short: [u8; SHORT_STREAM],
    short_len: usize,
    long: Option<XxHash3_64>,
}

fn new_hasher() -> StreamHasher {
    StreamHasher {
        short: [0; SHORT_STREAM],
        short_len: 0,
        long: None,
    }
}

impl Hasher for StreamHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        if let Some(long) = self.long.as_mut() {
            long.write(bytes);
        } else if self.short_len + bytes.len() <= SHORT_STREAM {
            self.short[self.short_len..self.short_len + bytes.len()].copy_from_slice(bytes);
            self.short_len += bytes.len();
        } else {
            let mut long = XxHash3_64::with_seed(SEED);
            long.write(&self.short[..self.short_len]);
            long.write(bytes);
            self.long = Some(long);
        }
    }

    #[inline]
    fn finish(&self) -> u64 {
        match &self.long {
            Some(long) => long.finish(),
            None => XxHash3_64::oneshot_with_seed(SEED, &self.short[..self.short_len]),
        }
    }
}
fn hardcode_bytes(i: u8) -> [u8; 1] {
    i.to_le_bytes()
}

// Bytes are collected in a local buffer and written to the hasher in batches.
// Many tiny writes are several times slower than a few large ones. XXH3 is a
// streaming hash, so the result is the same as writing every piece
// separately.
const BATCH_SIZE: usize = 16 * 1024;

// Numeric, temporal and boolean columns hash as two streams, all of the values
// and then the null mask, rather than interleaving a value and a position for
// every element:
//
//   type id (1 byte)
//   length (u64, little endian)
//   every value, little endian, with 0 in place of nulls (bools are bit packed)
//   0x00 if there are no nulls, otherwise 0x01 followed by the validity mask,
//   one bit per element, set when the element is not null, bit packed
//
// Nulls are written as 0 so the (undefined) bytes underneath a null can't
// change the hash. The mask is bit packed across chunk boundaries, so the hash
// doesn't depend on how the series is chunked.
//
// A series of nothing but nulls, of any dtype, stops after the length:
//
//   type id (1 byte)
//   length (u64, little endian)
//   0x02

// Packs bits, least significant bit first, and hashes them in batches. Bits go
// in 64 at a time, so a bitmap that doesn't start on a byte boundary, or a
// packer that is part way through a byte, costs a shift instead of a push per bit.
struct BitPacker {
    buf: Vec<u8>,
    // bits waiting for the rest of their byte, fewer than 8
    acc: u8,
    nbits: u32,
}

impl BitPacker {
    fn new() -> Self {
        BitPacker {
            // a word is 8 bytes and is written while buf is below BATCH_SIZE
            buf: Vec::with_capacity(BATCH_SIZE + 8),
            acc: 0,
            nbits: 0,
        }
    }

    #[inline]
    fn flush_if_full(&mut self, hasher: &mut StreamHasher) {
        if self.buf.len() >= BATCH_SIZE {
            hasher.write(&self.buf);
            self.buf.clear();
        }
    }

    // Appends 64 bits. bit 0 of the word comes first.
    #[inline]
    fn push_word(&mut self, word: u64, hasher: &mut StreamHasher) {
        // the chunk iterator reads bytes in native order
        let word = word.to_le();
        if self.nbits == 0 {
            self.buf.extend_from_slice(&word.to_le_bytes());
        } else {
            // the pending bits go first, so the top nbits bits of the word don't fit
            let low = (self.acc as u64) | (word << self.nbits);
            self.buf.extend_from_slice(&low.to_le_bytes());
            self.acc = (word >> (64 - self.nbits)) as u8;
        }
        self.flush_if_full(hasher);
    }

    // Appends the low `n` bits of `bits`, n < 64. Any higher bits are ignored.
    fn push_bits(&mut self, mut bits: u64, mut n: usize, hasher: &mut StreamHasher) {
        while n > 0 {
            let take = n.min(8 - self.nbits as usize);
            self.acc |= ((bits & ((1u64 << take) - 1)) as u8) << self.nbits;
            self.nbits += take as u32;
            bits >>= take;
            n -= take;
            if self.nbits == 8 {
                self.buf.push(self.acc);
                self.acc = 0;
                self.nbits = 0;
                self.flush_if_full(hasher);
            }
        }
    }

    // Appends `n` copies of a bit.
    fn push_run(&mut self, bit: bool, n: usize, hasher: &mut StreamHasher) {
        let word = if bit { u64::MAX } else { 0 };
        for _ in 0..n / 64 {
            self.push_word(word, hasher);
        }
        let rest = n % 64;
        if rest > 0 {
            self.push_bits(if bit { (1u64 << rest) - 1 } else { 0 }, rest, hasher);
        }
    }

    // Appends every bit of a bitmap, or of a bitmap anded with a second one.
    fn push_bitmap(&mut self, bitmap: &Bitmap, and: Option<&Bitmap>, hasher: &mut StreamHasher) {
        match and {
            None => {
                let (bytes, offset, len) = bitmap.as_slice();
                if self.nbits == 0 && offset == 0 {
                    // everything is byte aligned, so hash the bytes where they are
                    let whole_bytes = len / 8;
                    hasher.write(&self.buf);
                    self.buf.clear();
                    hasher.write(&bytes[..whole_bytes]);
                    let rest = len % 8;
                    if rest > 0 {
                        self.push_bits(bytes[whole_bytes] as u64, rest, hasher);
                    }
                    return;
                }
                let mut words = bitmap.chunks::<u64>();
                for word in words.by_ref() {
                    self.push_word(word, hasher);
                }
                self.push_bits(words.remainder().to_le(), words.remainder_len(), hasher);
            },
            Some(and) => {
                let mut words = bitmap.chunks::<u64>();
                let mut and_words = and.chunks::<u64>();
                for (word, and_word) in words.by_ref().zip(and_words.by_ref()) {
                    self.push_word(word & and_word, hasher);
                }
                let rest = words.remainder() & and_words.remainder();
                self.push_bits(rest.to_le(), words.remainder_len(), hasher);
            },
        }
    }

    // writes out everything, padding the last byte with zeros
    fn finish(mut self, hasher: &mut StreamHasher) {
        if self.nbits > 0 {
            self.buf.push(self.acc);
        }
        hasher.write(&self.buf);
    }
}

type ChunkValidity<'a> = (usize, Option<&'a Bitmap>);

// A series of nothing but nulls is its type and its length. This byte is
// written straight after the length, where the values would start, and the
// values and the null mask are left out. It takes the place of the 0x00 or
// 0x01 that comes before a null mask, so it can't be either of those.
const ALL_NULL: u8 = 2;

// An empty series has no nulls. It is hashed like any series without them.
#[inline]
fn all_null(len: usize, null_count: usize) -> bool {
    len > 0 && null_count == len
}

fn write_validity_mask(hasher: &mut StreamHasher, null_count: usize, chunks: &[ChunkValidity]) {
    if null_count == 0 {
        hasher.write(&[0u8]);
        return;
    }
    hasher.write(&[1u8]);
    let mut packer = BitPacker::new();
    for (len, validity) in chunks {
        match validity {
            Some(validity) => packer.push_bitmap(validity, None, hasher),
            None => packer.push_run(true, *len, hasher),
        }
    }
    packer.finish(hasher);
}

// The values as the bytes that are hashed, which are little endian. On a little
// endian machine that is the memory the values are already in.
fn le_bytes<N: NativeType>(values: &[N]) -> Cow<'_, [u8]> {
    if cfg!(target_endian = "little") {
        Cow::Borrowed(bytemuck::cast_slice(values))
    } else {
        let mut bytes = Vec::with_capacity(std::mem::size_of_val(values));
        for val in values {
            bytes.extend_from_slice(val.to_le_bytes().as_ref());
        }
        Cow::Owned(bytes)
    }
}

// The validity mask of a chunk, if any of the chunk is null.
fn chunk_nulls<N: NativeType>(arr: &PrimitiveArray<N>) -> Option<&Bitmap> {
    arr.validity().filter(|validity| validity.unset_bits() > 0)
}

fn hash_primitive<N: NativeType>(
    type_id: u8,
    // written after the type id, for what the values mean beyond their dtype
    extra: &[u8],
    len: usize,
    null_count: usize,
    chunks: &[&PrimitiveArray<N>],
) -> u64 {
    let width = std::mem::size_of::<N>();
    let per_batch = BATCH_SIZE / width;
    let mut hasher = new_hasher();
    hasher.write(&hardcode_bytes(type_id));
    hasher.write(extra);
    hasher.write(&(len as u64).to_le_bytes());
    if all_null(len, null_count) {
        hasher.write(&[ALL_NULL]);
        return hasher.finish();
    }

    // Only a chunk with nulls is copied, to write 0 over them. The buffer is
    // no bigger than the longest of those needs: arrays hash one short series
    // per row, and zeroing a whole batch for each of them costs more than the
    // hash
    let longest_chunk = chunks
        .iter()
        .filter(|arr| chunk_nulls(arr).is_some())
        .map(|arr| arr.len())
        .max()
        .unwrap_or(0);
    let mut buf = vec![0u8; per_batch.min(longest_chunk) * width];
    for arr in chunks {
        let values = arr.values().as_slice();
        match chunk_nulls(arr) {
            None => hasher.write(&le_bytes(values)),
            Some(validity) => {
                // The mask is read 64 elements at a time. A batch is a whole
                // number of words, so only the last word of a chunk is short,
                // and that one is the remainder.
                let mut words = validity.chunks::<u64>();
                for batch in values.chunks(per_batch) {
                    let out = &mut buf[..std::mem::size_of_val(batch)];
                    for (dst, vals) in out.chunks_mut(64 * width).zip(batch.chunks(64)) {
                        let word = match vals.len() {
                            64 => words.next().unwrap(),
                            _ => words.remainder(),
                        };
                        write_zeroing_nulls(dst, vals, word.to_le());
                    }
                    hasher.write(out);
                }
            },
        }
    }

    let validity: Vec<ChunkValidity> = chunks.iter().map(|a| (a.len(), a.validity())).collect();
    write_validity_mask(&mut hasher, null_count, &validity);
    hasher.finish()
}

// Writes up to 64 values, little endian, with 0 in place of the nulls. Bit i of
// the word is set when value i is not null. Whichever there are fewer of is
// handled one at a time: the nulls are zeroed after a straight copy of all of
// the values, or the values that aren't null are copied into zeros. Either way
// the per element work is a loop over the set bits of a word, not a branch on
// every element.
#[inline]
fn write_zeroing_nulls<N: NativeType>(dst: &mut [u8], vals: &[N], word: u64) {
    let width = std::mem::size_of::<N>();
    let in_use = if vals.len() < 64 {
        (1u64 << vals.len()) - 1
    } else {
        u64::MAX
    };
    let mut nulls = !word & in_use;
    if nulls.count_ones() as usize * 2 <= vals.len() {
        for (out, val) in dst.chunks_exact_mut(width).zip(vals) {
            out.copy_from_slice(val.to_le_bytes().as_ref());
        }
        while nulls != 0 {
            let i = nulls.trailing_zeros() as usize;
            dst[i * width..(i + 1) * width].fill(0);
            nulls &= nulls - 1;
        }
    } else {
        dst.fill(0);
        let mut valid = word & in_use;
        while valid != 0 {
            let i = valid.trailing_zeros() as usize;
            dst[i * width..(i + 1) * width].copy_from_slice(vals[i].to_le_bytes().as_ref());
            valid &= valid - 1;
        }
    }
}

macro_rules! hash_func {
    ($a:ident, $b:ty, $type_num:expr) => {
        fn $a(cb: &$b) -> u64 {
            let chunks: Vec<_> = cb.downcast_iter().collect();
            hash_primitive($type_num, &[], cb.len(), cb.null_count(), &chunks)
        }
    };
}

hash_func!(hash_i64_chunked, Int64Chunked, 1);
hash_func!(hash_i32_chunked, Int32Chunked, 2);
hash_func!(hash_i16_chunked, Int16Chunked, 3);
hash_func!(hash_i8_chunked, Int8Chunked, 4);
hash_func!(hash_u64_chunked, UInt64Chunked, 5);
hash_func!(hash_u32_chunked, UInt32Chunked, 6);
hash_func!(hash_u16_chunked, UInt16Chunked, 7);
hash_func!(hash_u8_chunked, UInt8Chunked, 8);
hash_func!(hash_f64_chunked, Float64Chunked, 9);
hash_func!(hash_f32_chunked, Float32Chunked, 10);
hash_func!(hash_time_chunked, TimeChunked, 15);
hash_func!(hash_date_chunked, DateChunked, 16);

// The same integers are a different length of time in each unit. Written out
// here so the byte doesn't depend on how polars numbers the enum.
fn time_unit_byte(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Nanoseconds => 0,
        TimeUnit::Microseconds => 1,
        TimeUnit::Milliseconds => 2,
    }
}

fn hash_duration_chunked(cb: &DurationChunked) -> u64 {
    let chunks: Vec<_> = cb.downcast_iter().collect();
    hash_primitive(
        14,
        &[time_unit_byte(cb.time_unit())],
        cb.len(),
        cb.null_count(),
        &chunks,
    )
}

// The time unit, then 0 for no time zone or 1, the length of the zone as a u64
// and the zone. The same integers are a different instant in each zone.
fn hash_datetime_chunked(cb: &DatetimeChunked) -> u64 {
    let mut extra = vec![time_unit_byte(cb.time_unit())];
    match cb.time_zone().as_ref() {
        None => extra.push(0),
        Some(zone) => {
            extra.push(1);
            extra.extend_from_slice(&(zone.len() as u64).to_le_bytes());
            extra.extend_from_slice(zone.as_bytes());
        },
    }
    let chunks: Vec<_> = cb.downcast_iter().collect();
    hash_primitive(13, &extra, cb.len(), cb.null_count(), &chunks)
}
hash_func!(hash_i128_chunked, Int128Chunked, 21);

// A decimal is its integers scaled by 10 ** scale, so the same integers are a
// different number at a different scale. The extra bytes are the precision, 0
// when there isn't one (a real precision is at least 1), then the scale.
fn hash_decimal_chunked(cb: &DecimalChunked) -> u64 {
    let extra = [cb.precision().map_or(0, |precision| precision as u8), cb.scale() as u8];
    let chunks: Vec<_> = cb.downcast_iter().collect();
    hash_primitive(17, &extra, cb.len(), cb.null_count(), &chunks)
}

// String, categorical and enum columns hash as one 16 byte record for every
// element, followed by the null mask:
//
//   type id (1 byte)
//   length (u64, little endian)
//   a 16 byte record for every element
//   0x00 if there are no nulls, otherwise 0x01 followed by the validity mask,
//   one bit per element, set when the element is not null, bit packed
//
// The record depends on the length of the string in bytes:
//
//   null            16 zero bytes
//   12 or shorter   length (u32, little endian), then the string, zero padded
//                   to 12 bytes
//   longer          length (u32, little endian), the first 4 bytes of the
//                   string, then the XXH3 64 hash of the whole string (u64,
//                   little endian)
//
// This is the view polars already keeps for every string, with the position of
// a long string in its data buffer replaced by a hash of the string. A run of
// short strings with no nulls is hashed straight out of the views buffer.
// Categoricals and enums write the record of the string each element stands
// for, so they only differ from the same strings in a String column by the
// type id.
const RECORDS_PER_BATCH: usize = BATCH_SIZE / std::mem::size_of::<View>();

// Parquet dictionary pages are read as a small data buffer that many views
// point into, so the same long string can turn up millions of times. The memo
// remembers the hash of a string by where it is stored. It is direct mapped: a
// position that lands on a slot in use replaces what was there.
const MEMO_SLOTS_LOG2: u32 = 14;

// length is 0 in an unused slot, which no long string has
#[derive(Clone, Copy, Default)]
struct MemoSlot {
    buffer_idx: u32,
    offset: u32,
    length: u32,
    hash: u64,
}

// Turns the views of one array into records.
struct RecordWriter<'a> {
    buffers: &'a [Buffer<u8>],
    // how many bytes the data buffers hold
    buffer_len: usize,
    // how many bytes of long strings have been hashed so far
    hashed_len: usize,
    // empty until the memo is switched on
    memo: Vec<MemoSlot>,
}

impl<'a> RecordWriter<'a> {
    fn new(arr: &'a Utf8ViewArray) -> Self {
        RecordWriter {
            buffers: arr.data_buffers(),
            buffer_len: arr.total_buffer_len(),
            hashed_len: 0,
            memo: Vec::new(),
        }
    }

    #[inline]
    fn long_string_hash(&self, view: &View) -> u64 {
        let start = view.offset as usize;
        let bytes = &self.buffers[view.buffer_idx as usize][start..start + view.length as usize];
        XxHash3_64::oneshot(bytes)
    }

    #[inline]
    fn record(&self, view: &View) -> View {
        if view.length <= View::MAX_INLINE_SIZE {
            return *view;
        }
        long_string_record(view, self.long_string_hash(view))
    }

    #[inline]
    fn memoized_record(&mut self, view: &View) -> View {
        if view.length <= View::MAX_INLINE_SIZE {
            return *view;
        }
        let position = ((view.buffer_idx as u64) << 32) | view.offset as u64;
        let slot_idx = position.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (64 - MEMO_SLOTS_LOG2);
        let slot = self.memo[slot_idx as usize];
        if slot.length == view.length
            && slot.offset == view.offset
            && slot.buffer_idx == view.buffer_idx
        {
            return long_string_record(view, slot.hash);
        }
        let hash = self.long_string_hash(view);
        self.memo[slot_idx as usize] = MemoSlot {
            buffer_idx: view.buffer_idx,
            offset: view.offset,
            length: view.length,
            hash,
        };
        long_string_record(view, hash)
    }

    // Writes the records of a batch of views to out. is_valid is left out for
    // an array with no nulls.
    fn write_batch(&mut self, batch: &[View], is_valid: Option<&mut BitmapIter>, out: &mut [View]) {
        if !self.memo.is_empty() {
            fill_records(batch, is_valid, out, |view| self.memoized_record(view));
            return;
        }
        fill_records(batch, is_valid, out, |view| self.record(view));

        // Once more bytes have been hashed than the buffers hold, some of them
        // must have been hashed twice, so views share strings and the memo is
        // switched on for the rest of the array.
        self.hashed_len += long_string_len(batch);
        if self.hashed_len > self.buffer_len {
            self.memo = vec![MemoSlot::default(); 1 << MEMO_SLOTS_LOG2];
        }
    }
}

#[inline]
fn long_string_record(view: &View, hash: u64) -> View {
    View {
        length: view.length,
        prefix: view.prefix,
        buffer_idx: hash as u32,
        offset: (hash >> 32) as u32,
    }
}

// how many bytes the strings too long to be kept in their view add up to
fn long_string_len(views: &[View]) -> usize {
    views
        .iter()
        .map(|view| {
            if view.length > View::MAX_INLINE_SIZE {
                view.length as usize
            } else {
                0
            }
        })
        .sum()
}

#[inline]
fn fill_records<F: FnMut(&View) -> View>(
    batch: &[View],
    is_valid: Option<&mut BitmapIter>,
    out: &mut [View],
    mut record_of: F,
) {
    match is_valid {
        None => {
            for (dst, view) in out.iter_mut().zip(batch) {
                *dst = record_of(view);
            }
        },
        Some(is_valid) => {
            // the view underneath a null is never looked at
            for ((dst, view), valid) in out.iter_mut().zip(batch).zip(is_valid) {
                *dst = if valid {
                    record_of(view)
                } else {
                    View::default()
                };
            }
        },
    }
}

// the validity of an array, if it has any nulls
fn nulls_of(validity: Option<&Bitmap>) -> Option<&Bitmap> {
    validity.filter(|validity| validity.unset_bits() > 0)
}

fn write_string_records(hasher: &mut StreamHasher, arr: &Utf8ViewArray, records: &mut [View]) {
    let mut writer = RecordWriter::new(arr);
    let mut is_valid = nulls_of(arr.validity()).map(|validity| validity.iter());
    for batch in arr.views().as_slice().chunks(RECORDS_PER_BATCH) {
        // short strings with no nulls are their own records
        if is_valid.is_none() && long_string_len(batch) == 0 {
            hasher.write(bytemuck::cast_slice(batch));
            continue;
        }
        let out = &mut records[..batch.len()];
        writer.write_batch(batch, is_valid.as_mut(), out);
        hasher.write(bytemuck::cast_slice(out));
    }
}

fn hash_string_chunked(cb: &StringChunked) -> u64 {
    let mut hasher = new_hasher();
    hasher.write(&hardcode_bytes(11));
    hasher.write(&(cb.len() as u64).to_le_bytes());
    if all_null(cb.len(), cb.null_count()) {
        hasher.write(&[ALL_NULL]);
        return hasher.finish();
    }

    let chunks: Vec<_> = cb.downcast_iter().collect();
    let longest_chunk = chunks.iter().map(|arr| arr.len()).max().unwrap_or(0);
    let mut records = vec![View::default(); RECORDS_PER_BATCH.min(longest_chunk)];
    for arr in &chunks {
        write_string_records(&mut hasher, arr, &mut records);
    }

    let validity: Vec<ChunkValidity> = chunks.iter().map(|a| (a.len(), a.validity())).collect();
    write_validity_mask(&mut hasher, cb.null_count(), &validity);
    hasher.finish()
}

// Binary can hold any byte, so unlike a string there is no byte to use as a
// separator. Each element is written as its length (u64) and then its bytes, a
// null as a length of 0, and then the null mask tells a null from an empty value.
fn hash_binary_values<'a>(
    type_id: u8,
    len: usize,
    null_count: usize,
    values: impl Iterator<Item = Option<&'a [u8]>>,
    validity: &[ChunkValidity],
) -> u64 {
    let mut hasher = new_hasher();
    hasher.write(&hardcode_bytes(type_id));
    hasher.write(&(len as u64).to_le_bytes());
    if all_null(len, null_count) {
        hasher.write(&[ALL_NULL]);
        return hasher.finish();
    }

    let mut buf: Vec<u8> = Vec::with_capacity(BATCH_SIZE + 256);
    for val in values {
        let val = val.unwrap_or(&[]);
        buf.extend_from_slice(&(val.len() as u64).to_le_bytes());
        if val.len() >= BATCH_SIZE {
            // too big to copy through the buffer
            hasher.write(&buf);
            buf.clear();
            hasher.write(val);
        } else {
            buf.extend_from_slice(val);
            if buf.len() >= BATCH_SIZE {
                hasher.write(&buf);
                buf.clear();
            }
        }
    }
    hasher.write(&buf);

    write_validity_mask(&mut hasher, null_count, validity);
    hasher.finish()
}

fn hash_binary_chunked(cb: &BinaryChunked) -> u64 {
    let validity: Vec<ChunkValidity> = cb.downcast_iter().map(|a| (a.len(), a.validity())).collect();
    hash_binary_values(22, cb.len(), cb.null_count(), cb.iter(), &validity)
}

fn hash_binary_offset_chunked(cb: &BinaryOffsetChunked) -> u64 {
    let validity: Vec<ChunkValidity> = cb.downcast_iter().map(|a| (a.len(), a.validity())).collect();
    hash_binary_values(23, cb.len(), cb.null_count(), cb.iter(), &validity)
}

fn hash_bool_chunked(cb: &BooleanChunked) -> u64 {
    let mut hasher = new_hasher();
    hasher.write(&hardcode_bytes(12));
    hasher.write(&(cb.len() as u64).to_le_bytes());
    if all_null(cb.len(), cb.null_count()) {
        hasher.write(&[ALL_NULL]);
        return hasher.finish();
    }

    let chunks: Vec<_> = cb.downcast_iter().collect();
    let mut packer = BitPacker::new();
    for arr in &chunks {
        // a null is written as false
        packer.push_bitmap(arr.values(), arr.validity(), &mut hasher);
    }
    packer.finish(&mut hasher);

    let validity: Vec<ChunkValidity> = chunks.iter().map(|a| (a.len(), a.validity())).collect();
    write_validity_mask(&mut hasher, cb.null_count(), &validity);
    hasher.finish()
}

fn hash_struct_series(cb: &StructChunked) -> Option<u64> {
    let mut hasher = new_hasher();
    hasher.write(&hardcode_bytes(18));
    let mut count: u64 = 0;
    for ser in cb.fields_as_series() {
        let maybe_hash = hash_single_series(&ser);
        count += 1;
        match maybe_hash {
            Some(maybe_hash) => {
                hasher.write(&maybe_hash.to_le_bytes());
                hasher.write(&count.to_le_bytes());
            },
            _ => return None
        }
    }
    Some(hasher.finish())
}

fn hash_array_series(cb: &ArrayChunked) -> Option<u64> {
    let mut hasher = new_hasher();
    hasher.write(&hardcode_bytes(19));
    let mut count: u64 = 0;
    let num_columns = cb.len();
    // get_as_series gives the stored integers of a temporal type, which would
    // hash like an integer array and lose the unit and the time zone
    let inner = cb.inner_dtype();
    let restore_dtype = matches!(
        inner,
        DataType::Date | DataType::Datetime(_, _) | DataType::Duration(_) | DataType::Time
    );
    for i in 0..num_columns {
        let mut ser = cb.get_as_series(i)?;
        if restore_dtype {
            ser = ser.cast(inner).ok()?;
        }
        let maybe_hash = hash_single_series(&ser);
        count += 1;
        match maybe_hash {
            Some(maybe_hash) => {
                hasher.write(&maybe_hash.to_le_bytes());
                hasher.write(&count.to_le_bytes());
            },
            _ => return None
        }
    }
    Some(hasher.finish())
}

// Writes the record of the category every element stands for. record_of takes
// the physical value of an element that isn't null.
fn write_category_records<F: Fn(u32) -> View>(
    hasher: &mut StreamHasher,
    physical: &UInt32Chunked,
    record_of: F,
) {
    let longest_chunk = physical
        .downcast_iter()
        .map(|arr| arr.len())
        .max()
        .unwrap_or(0);
    let mut records = vec![View::default(); RECORDS_PER_BATCH.min(longest_chunk)];
    for arr in physical.downcast_iter() {
        let mut is_valid = nulls_of(arr.validity()).map(|validity| validity.iter());
        for batch in arr.values().as_slice().chunks(RECORDS_PER_BATCH) {
            let out = &mut records[..batch.len()];
            match is_valid.as_mut() {
                None => {
                    for (dst, category) in out.iter_mut().zip(batch) {
                        *dst = record_of(*category);
                    }
                },
                Some(is_valid) => {
                    for ((dst, category), valid) in out.iter_mut().zip(batch).zip(is_valid.by_ref())
                    {
                        *dst = if valid {
                            record_of(*category)
                        } else {
                            View::default()
                        };
                    }
                },
            }
            hasher.write(bytemuck::cast_slice(out));
        }
    }
}

fn hash_categorical_chunked(cb: &CategoricalChunked) -> u64 {
    let physical = cb.physical();
    let mut hasher = new_hasher();
    hasher.write(&hardcode_bytes(20));
    hasher.write(&(physical.len() as u64).to_le_bytes());
    if all_null(physical.len(), physical.null_count()) {
        hasher.write(&[ALL_NULL]);
        return hasher.finish();
    }

    // every category is turned into a record once, the elements then only
    // have to look theirs up
    let rev_map = cb.get_rev_map();
    let categories = rev_map.get_categories();
    let writer = RecordWriter::new(categories);
    let category_records: Vec<View> = categories
        .views()
        .iter()
        .map(|view| writer.record(view))
        .collect();
    match &**rev_map {
        RevMapping::Local(_, _) => {
            write_category_records(&mut hasher, physical, |category| {
                category_records[category as usize]
            });
        },
        // with the global string cache the physical values are ids in the
        // cache, which are mapped to a position in the categories
        RevMapping::Global(local_idx, _, _) => {
            write_category_records(&mut hasher, physical, |category| {
                category_records[local_idx[&category] as usize]
            });
        },
    }

    let validity: Vec<ChunkValidity> = physical
        .downcast_iter()
        .map(|a| (a.len(), a.validity()))
        .collect();
    write_validity_mask(&mut hasher, physical.null_count(), &validity);
    hasher.finish()
}

// A Null column is nothing but nulls whatever its length, so it is hashed the
// way any other series of nothing but nulls is.
fn hash_null_series(s: &Series) -> Option<u64> {
    let mut hasher = new_hasher();
    hasher.write(&hardcode_bytes(26));
    hasher.write(&(s.len() as u64).to_le_bytes());
    hasher.write(&[if s.is_empty() { 0 } else { ALL_NULL }]);
    Some(hasher.finish())
}

fn hash_single_series(s:&Series) -> Option<u64> {
    // this match statement was reorderd to coincide with
    // https://docs.rs/polars/0.49.1/polars/datatypes/enum.DataType.html
    match s.dtype() {
        DataType::Boolean => Some(hash_bool_chunked(s.bool().ok()?)),

        DataType::UInt8 => Some(hash_u8_chunked(s.u8().ok()?)),
        DataType::UInt16 => Some(hash_u16_chunked(s.u16().ok()?)),
        DataType::UInt32 => Some(hash_u32_chunked(s.u32().ok()?)),
        DataType::UInt64 => Some(hash_u64_chunked(s.u64().ok()?)),

        DataType::Int8 => Some(hash_i8_chunked(s.i8().ok()?)),
        DataType::Int16 => Some(hash_i16_chunked(s.i16().ok()?)),
        DataType::Int32 => Some(hash_i32_chunked(s.i32().ok()?)),
        DataType::Int64 => Some(hash_i64_chunked(s.i64().ok()?)),
        DataType::Int128 => Some(hash_i128_chunked(s.i128().ok()?)),

        DataType::Float32 => Some(hash_f32_chunked(s.f32().ok()?)),
        DataType::Float64 => Some(hash_f64_chunked(s.f64().ok()?)),

        DataType::Decimal(_, _) => Some(hash_decimal_chunked(s.decimal().ok()?)),

        DataType::String => Some(hash_string_chunked(s.str().ok()?)),

        DataType::Binary => Some(hash_binary_chunked(s.binary().ok()?)),
        DataType::BinaryOffset => Some(hash_binary_offset_chunked(s.binary_offset().ok()?)),

        DataType::Date => Some(hash_date_chunked(s.date().ok()?)),
        DataType::Datetime(_, _) => Some(hash_datetime_chunked(s.datetime().ok()?)),
        DataType::Duration(_) => Some(hash_duration_chunked(s.duration().ok()?)),
        DataType::Time => Some(hash_time_chunked(s.time().ok()?)),

        DataType::Array(_,_) => hash_array_series(s.array().ok()?),
        //DataType::List => Some(hash_list_chunked(s.list().ok()?)),

        //Object  skipped
        DataType::Null => hash_null_series(s),
        DataType::Categorical(_, _) => Some(hash_categorical_chunked(s.categorical().ok()?)),
        DataType::Enum(_, _) => Some(hash_categorical_chunked(s.categorical().ok()?)),
        DataType::Struct(_) => hash_struct_series(s.struct_().ok()?),
        //once again why?
        //DataType::Unknown(_) => None,
        _ => None,
    }
}

#[polars_expr(output_type=UInt64)]
fn hash_series(inputs: &[Series]) -> PolarsResult<Series> {
    let chunks = &inputs[0];
    let maybe_hash = hash_single_series(chunks);
    match maybe_hash {
        Some(maybe_hash) => Ok(Series::new("hash".into(), vec![maybe_hash])),
        _ => Err(PolarsError::ComputeError("couldn't compute hash for column type".into()))
    }
}

#[polars_expr(output_type=UInt64)]
fn crash_period(_inputs: &[Series]) -> PolarsResult<Series> {
  // Causes a segmentation fault by dereferencing a null pointer (undefined behavior).
    let p: *const i32 = std::ptr::null();
    unsafe {
        println!("{}", *p);
    }
    Ok(Series::new("hash".into(), vec![0u64]))
}
