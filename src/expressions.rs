#![allow(clippy::unused_unit)]
use std::hash::Hasher;

use polars::prelude::*;
use polars_arrow::array::{Array, PrimitiveArray};
use polars_arrow::bitmap::Bitmap;
use polars_arrow::types::NativeType;
use pyo3_polars::derive::polars_expr;
use twox_hash::XxHash64;

const SEED: u64 = 1234;
fn hardcode_bytes(i: u8) -> [u8; 1] {
    i.to_le_bytes()
}

//according to my tests these are both unrepresentable utf8
// characters, which means they can't come up in a string which should prohibit hash collisions.
const STRING_SEPERATOR: &[u8; 2] = &128u16.to_le_bytes();
const NAN_SEPERATOR: &[u8; 2] = &129u16.to_le_bytes();

// Bytes are collected in a local buffer and written to the hasher in batches.
// Many tiny writes are several times slower than a few large ones. XxHash64 is
// a streaming hash, so the result is the same as writing every piece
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
    fn flush_if_full(&mut self, hasher: &mut XxHash64) {
        if self.buf.len() >= BATCH_SIZE {
            hasher.write(&self.buf);
            self.buf.clear();
        }
    }

    // Appends 64 bits. bit 0 of the word comes first.
    #[inline]
    fn push_word(&mut self, word: u64, hasher: &mut XxHash64) {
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
    fn push_bits(&mut self, mut bits: u64, mut n: usize, hasher: &mut XxHash64) {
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
    fn push_run(&mut self, bit: bool, n: usize, hasher: &mut XxHash64) {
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
    fn push_bitmap(&mut self, bitmap: &Bitmap, and: Option<&Bitmap>, hasher: &mut XxHash64) {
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
    fn finish(mut self, hasher: &mut XxHash64) {
        if self.nbits > 0 {
            self.buf.push(self.acc);
        }
        hasher.write(&self.buf);
    }
}

type ChunkValidity<'a> = (usize, Option<&'a Bitmap>);

fn write_validity_mask(hasher: &mut XxHash64, null_count: usize, chunks: &[ChunkValidity]) {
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
    let mut hasher = XxHash64::with_seed(SEED);
    hasher.write(&hardcode_bytes(type_id));
    hasher.write(extra);
    hasher.write(&(len as u64).to_le_bytes());

    // no bigger than the longest chunk needs: arrays hash one short series per
    // row, and zeroing a whole batch for each of them costs more than the hash
    let longest_chunk = chunks.iter().map(|arr| arr.len()).max().unwrap_or(0);
    let mut buf = vec![0u8; per_batch.min(longest_chunk) * width];
    for arr in chunks {
        let values = arr.values().as_slice();
        match arr.validity() {
            None => {
                for batch in values.chunks(per_batch) {
                    let out = &mut buf[..std::mem::size_of_val(batch)];
                    for (dst, val) in out.chunks_exact_mut(width).zip(batch) {
                        dst.copy_from_slice(val.to_le_bytes().as_ref());
                    }
                    hasher.write(out);
                }
            },
            Some(validity) => {
                let mut is_valid = validity.iter();
                for batch in values.chunks(per_batch) {
                    let out = &mut buf[..std::mem::size_of_val(batch)];
                    for ((dst, val), valid) in out
                        .chunks_exact_mut(width)
                        .zip(batch)
                        .zip(is_valid.by_ref())
                    {
                        let val = if valid { *val } else { N::default() };
                        dst.copy_from_slice(val.to_le_bytes().as_ref());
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

fn hash_string_chunked(cb: &StringChunked) -> u64 {
    let mut hasher = XxHash64::with_seed(SEED);
    hasher.write(&hardcode_bytes(11));
    let mut buf: Vec<u8> = Vec::with_capacity(BATCH_SIZE + 256);
    let mut count: u64 = 0;
    for val in cb.iter() {
        count += 1;
        match val {
            Some(val) => buf.extend_from_slice(val.as_bytes()),
            _ => buf.extend_from_slice(NAN_SEPERATOR),
        }
        buf.extend_from_slice(STRING_SEPERATOR);
        if buf.len() >= BATCH_SIZE {
            hasher.write(&buf);
            buf.clear();
        }
    }
    hasher.write(&buf);
    hasher.write(&count.to_le_bytes());
    //find_invalid_utf8();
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
    let mut hasher = XxHash64::with_seed(SEED);
    hasher.write(&hardcode_bytes(type_id));
    hasher.write(&(len as u64).to_le_bytes());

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
    let mut hasher = XxHash64::with_seed(SEED);
    hasher.write(&hardcode_bytes(12));
    hasher.write(&(cb.len() as u64).to_le_bytes());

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
    let mut hasher = XxHash64::with_seed(SEED);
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
    let mut hasher = XxHash64::with_seed(SEED);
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

fn hash_categorical_chunked(cb: &CategoricalChunked) -> u64 {
    let mut hasher = XxHash64::with_seed(SEED);
    hasher.write(&hardcode_bytes(20));
    let mut count: u64 = 0;
    for val in cb.iter_str() {
        count += 1;
        match val {
            Some(val) => {
                hasher.write(val.as_bytes());
                hasher.write(STRING_SEPERATOR);
                hasher.write(&count.to_le_bytes());
            },
            _ => hasher.write(NAN_SEPERATOR)
        }
    }
    hasher.finish()
}

fn hash_null_series(_s:&Series) -> Option<u64> {
    // fine, i guess, maybe I should return the length of the series here
    // it all seems silly

    Some(0)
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


/*
fn demo<T, const N: usize>(v: Vec<T>) -> [T; N] {
    v.try_into()
        .unwrap_or_else(|v: Vec<T>| panic!("Expected a Vec of length {} but it was {}", N, v.len()))
}

fn vec_loop(input: &[u8]) -> [u8; 2]{
    let mut output = Vec::new();
    for element in input {
        output.push(*element);
    }
    demo(output)
}

fn is_invalid_utf8(sep:u16) -> bool {
    let sparkle_heart = vec_loop(&sep.to_le_bytes());
    let _sparkle_heart2 = str::from_utf8(&sparkle_heart);
    match _sparkle_heart2 {
        Ok(_sparkle_heart2) => {
            return false; },
        _ => { return true; }
    }
}

fn find_invalid_utf8() -> u64 {
    // 128u16 is invalid u16
    // so is 129u16
    //for i in 0u16..5000u16 {
    for i in 129u16..5000u16 {
        if is_invalid_utf8(i) {
            println!("{}", i);
            return 2u64;
        }
    }
    return 1u64;
}
*/
