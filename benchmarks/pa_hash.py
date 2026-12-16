# The pyarrow and xxhash column hash from
# https://gist.github.com/paddymul/652ce463767ba387f322ee5d154d4eaa (pa_hash.py), unchanged below this
# comment. bench.py --impl pyarrow times it next to hash_xx.
"""Hash a pyarrow Array or ChunkedArray with xxhash, without copying the data.

The hash depends on: the type, the values, the order, and which slots are null.
It does NOT depend on: how the data is split into chunks, whether the array is
a slice of a bigger one, or the garbage bytes that Arrow leaves under null slots.

To get that, we feed three separate streams into three separate hashers and
combine the digests at the end:

    values    the data bytes (null slots zeroed out)
    lengths   string/binary only: the length of each element
    validity  one byte per element: 1 = valid, 0 = null

Why separate streams? If we interleaved them chunk by chunk, splitting the same
data into different chunks would change the hash.
"""
import numpy as np
import pyarrow as pa
import xxhash

SEED = 1234


# --- helpers -----------------------------------------------------------------

def as_bytes(buffer, start_byte, n_bytes):
    """A zero-copy uint8 view of part of an Arrow buffer."""
    if n_bytes == 0:
        return np.empty(0, dtype=np.uint8)
    return np.frombuffer(buffer, dtype=np.uint8, count=n_bytes, offset=start_byte)


def validity_mask(chunk):
    """Boolean numpy array: True where the element is not null."""
    if chunk.null_count == 0:
        return np.ones(len(chunk), dtype=np.bool_)
    return np.asarray(chunk.is_valid())


def is_variable_length(arrow_type):
    return (pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type)
            or pa.types.is_binary(arrow_type) or pa.types.is_large_binary(arrow_type))


# --- one feeder per kind of array ---------------------------------------------

def feed_fixed_width(chunk, valid, values_hasher):
    """ints, floats, dates, timestamps, decimals: every element is the same size."""
    width = chunk.type.bit_width // 8
    data_buffer = chunk.buffers()[1]
    # chunk.offset matters when this chunk is a slice of a larger array
    raw = as_bytes(data_buffer, chunk.offset * width, len(chunk) * width)
    raw = raw.reshape(len(chunk), width)
    if not valid.all():
        # Arrow doesn't say what bytes sit under a null, so zero those rows
        raw = np.where(valid[:, None], raw, 0).astype(np.uint8)
    values_hasher.update(raw.tobytes())


def feed_boolean(chunk, values_hasher):
    """Booleans are bit-packed in Arrow, so let pyarrow unpack them."""
    as_uint8 = np.asarray(chunk.fill_null(False).to_numpy(zero_copy_only=False), dtype=np.uint8)
    values_hasher.update(as_uint8.tobytes())


def feed_variable_length(chunk, valid, values_hasher, lengths_hasher):
    """strings and binary: an offsets buffer plus one big data buffer."""
    offset_dtype = np.int32 if chunk.type in (pa.string(), pa.binary()) else np.int64
    _validity_buf, offsets_buf, data_buf = chunk.buffers()

    # Offsets are positions in the shared data buffer. They change if the array
    # is sliced, so hash the lengths (differences between offsets) instead.
    offsets = np.frombuffer(offsets_buf, dtype=offset_dtype)
    offsets = offsets[chunk.offset : chunk.offset + len(chunk) + 1].astype(np.int64)
    lengths = np.diff(offsets)
    lengths = np.where(valid, lengths, 0)  # a null has length 0
    lengths_hasher.update(lengths.tobytes())

    if valid.all():
        # Fast path: the element bytes are one contiguous run
        values_hasher.update(as_bytes(data_buf, int(offsets[0]), int(offsets[-1] - offsets[0])))
    else:
        # Skip whatever bytes happen to sit under the null slots
        for i in np.flatnonzero(valid):
            values_hasher.update(as_bytes(data_buf, int(offsets[i]), int(lengths[i])))


# --- public entry point -------------------------------------------------------

def hash_array(array):
    chunks = array.chunks if isinstance(array, pa.ChunkedArray) else [array]

    values_hasher = xxhash.xxh64(seed=SEED)
    lengths_hasher = xxhash.xxh64(seed=SEED)
    validity_hasher = xxhash.xxh64(seed=SEED)

    # Different types must not collide, e.g. int64 vs int32 holding the same numbers.
    # Note this also makes string vs large_string, and dictionary vs plain, differ.
    values_hasher.update(str(array.type).encode())

    total_length = 0
    for chunk in chunks:
        if pa.types.is_dictionary(chunk.type):
            chunk = chunk.dictionary_decode()

        valid = validity_mask(chunk)
        validity_hasher.update(valid.tobytes())
        total_length += len(chunk)

        if is_variable_length(chunk.type):
            feed_variable_length(chunk, valid, values_hasher, lengths_hasher)
        elif pa.types.is_boolean(chunk.type):
            feed_boolean(chunk, values_hasher)
        else:
            feed_fixed_width(chunk, valid, values_hasher)

    combined = (values_hasher.digest() + lengths_hasher.digest()
                + validity_hasher.digest() + total_length.to_bytes(8, "little"))
    return xxhash.xxh64(combined, seed=SEED).intdigest()


# --- a whole table -------------------------------------------------------------

def table_hash(table):
    """md5 over the column names and the per-column hashes, in column order."""
    import hashlib

    m = hashlib.md5()
    for name, col in zip(table.column_names, table.columns):
        m.update(name.encode())
        m.update(hash_array(col).to_bytes(8, "little"))
    return m.hexdigest()


# --- checks -------------------------------------------------------------------

if __name__ == "__main__":
    import time

    def check(description, condition):
        print(f"{'ok  ' if condition else 'FAIL'}  {description}")

    h = hash_array
    ints = pa.array([1, 2, 3, 4], pa.int64())
    strings = pa.array(["ab", "c", None, "def"])

    check("row order changes the hash", h(ints) != h(pa.array([4, 3, 2, 1], pa.int64())))
    check("dtype changes the hash", h(ints) != h(ints.cast(pa.int32())))
    check("chunking does not change the hash", h(ints) == h(pa.chunked_array([[1, 2], [3, 4]], pa.int64())))
    check("a slice hashes like a fresh copy", h(pa.array([0, 1, 2, 3, 4], pa.int64()).slice(1)) == h(ints))

    with_null = pa.array([1, None, 3], pa.int64())
    check("null position changes the hash", h(with_null) != h(pa.array([1, 3, None], pa.int64())))
    check("null differs from a real value", h(with_null) != h(pa.array([1, 9, 3], pa.int64())))

    check("string chunking does not change the hash", h(strings) == h(pa.chunked_array([["ab", "c"], [None, "def"]])))
    check("string boundaries matter ('ab','c' vs 'a','bc')", h(pa.array(["ab", "c"])) != h(pa.array(["a", "bc"])))
    check("string slice hashes like a fresh copy", h(pa.array(["z", "ab", "c"]).slice(1)) == h(pa.array(["ab", "c"])))
    check("string differs from large_string (by design)",
          h(pa.array(["ab", "c"])) != h(pa.array(["ab", "c"], pa.large_string())))
    check("dictionary differs from plain (by design)", h(strings.dictionary_encode()) != h(strings))

    big_ints = pa.array(np.arange(5_000_000, dtype=np.int64))
    start = time.perf_counter()
    h(big_ints)
    print(f"\n5M int64:    {(time.perf_counter() - start) * 1e3:.1f} ms")
    big_strings = pa.array([f"row-{i}" for i in range(1_000_000)])
    start = time.perf_counter()
    h(big_strings)
    print(f"1M strings:  {(time.perf_counter() - start) * 1e3:.1f} ms")
