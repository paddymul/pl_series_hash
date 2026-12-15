import struct
from typing import Any

import polars as pl
import pytest
import xxhash
from pl_series_hash import hash_xx

SEED = 1234

# type id byte and struct format of the little endian physical value
REFERENCE_TYPES: dict[Any, tuple[int, str | None]] = {
    pl.Int64: (1, "q"),
    pl.Int32: (2, "i"),
    pl.Int16: (3, "h"),
    pl.Int8: (4, "b"),
    pl.UInt64: (5, "Q"),
    pl.UInt32: (6, "I"),
    pl.UInt16: (7, "H"),
    pl.UInt8: (8, "B"),
    pl.Float64: (9, "d"),
    pl.Float32: (10, "f"),
    pl.Boolean: (12, None),
    pl.Datetime: (13, "q"),
    pl.Duration: (14, "q"),
    pl.Time: (15, "q"),
    pl.Date: (16, "i"),
}


def pack_bits(bits):
    """bit i of the output is bits[i], least significant bit first, zero padded"""
    out = bytearray((len(bits) + 7) // 8)
    for i, bit in enumerate(bits):
        if bit:
            out[i // 8] |= 1 << (i % 8)
    return bytes(out)


def reference_hash(ser: pl.Series) -> int:
    """
    Independent python implementation of the byte stream for numeric, temporal
    and boolean series. This is the spec the rust code has to match:

      type id (1 byte)
      length (u64, little endian)
      every value, little endian, with 0 in place of nulls (bools are bit packed)
      0x00 if there are no nulls, otherwise 0x01 followed by the validity mask,
      one bit per element, set when the element is not null, bit packed
    """
    type_id, fmt = REFERENCE_TYPES[ser.dtype.base_type()]
    valid = ser.is_not_null().to_list()
    values = ser.to_physical().to_list()
    hasher = xxhash.xxh64(seed=SEED)
    hasher.update(bytes([type_id]))
    hasher.update(struct.pack("<Q", len(ser)))
    if fmt is None:
        hasher.update(pack_bits([bool(v) for v in values]))
    else:
        zero = 0.0 if fmt in "df" else 0
        hasher.update(
            b"".join(struct.pack("<" + fmt, zero if v is None else v) for v in values)
        )
    if all(valid):
        hasher.update(b"\x00")
    else:
        hasher.update(b"\x01" + pack_bits(valid))
    return hasher.intdigest()


def hash_series(ser: pl.Series) -> int:
    return pl.DataFrame({"raw": ser}).select(hash_col=hash_xx("raw"))["hash_col"][0]


U64_5_3_20_HASH = 3916866820294260261



def test_hash_u64():
    """
      This test is written without any syntatic sugar so it is easy to understand what is going on
    """
    df_1 = pl.DataFrame({"u64": pl.Series([5, 3, 20], dtype=pl.UInt64)})

    result_1 = df_1.select(hash_col=hash_xx("u64"))

    expected_df1 = pl.DataFrame({"hash_col": [U64_5_3_20_HASH]})

    assert result_1.equals(expected_df1)

def hash_sequence(vals, dtype=None) -> int:
    if dtype:
        ser = pl.Series(vals, dtype=dtype)
    else:
        ser = pl.Series(vals)

    df = pl.DataFrame({'raw':ser})
    return df.select(hash_col=hash_xx('raw'))['hash_col'][0]

I64_5_3_20_HASH = 17304372951229673401

    
def test_hash_i64_same_u64():
    # verify that the exact same values as a different type result in a different hash
    actual = hash_sequence([5, 3, 20], pl.Int64)
    assert actual == I64_5_3_20_HASH
    assert not U64_5_3_20_HASH == I64_5_3_20_HASH


def test_hash_i64():
    # explicityly tests negative values
    assert 14088442466514665777 == hash_sequence([-5, 3, 20], dtype=pl.Int64)


def test_hash_u64_two_chunks():
    s = pl.Series([5, 3], dtype=pl.UInt64)

    s_two_chunks = s.append(pl.Series([20], dtype=pl.UInt64))

    assert len(s_two_chunks.get_chunks()) == 2

    df_1 = pl.DataFrame({"u64": s_two_chunks})

    result_1 = df_1.select(hash_col=hash_xx("u64"))

    expected_df1 = pl.DataFrame({"hash_col": [U64_5_3_20_HASH]})

    assert result_1.equals(expected_df1)

    assert len(df_1["u64"].get_chunks()) == 2

    # the same elements in a single chunk must give the same hash
    s_one_chunk = pl.Series([5, 3, 20], dtype=pl.UInt64)

    assert len(s_one_chunk.get_chunks()) == 1

    df_2 = pl.DataFrame({"u64": s_one_chunk})

    assert len(df_2["u64"].get_chunks()) == 1

    result_2 = df_2.select(hash_col=hash_xx("u64"))

    assert result_2.equals(expected_df1)
    assert result_2.equals(result_1)


def test_hash_i32():
    assert 1434420431965879678 == hash_sequence([-5, 3, 20], dtype=pl.Int32)


def test_hash_u64_nan():
    result_1 = hash_sequence([5, 3, None, 20], dtype=pl.UInt64)

    hash_1 = 6911110973630512504
    assert result_1 == hash_1
    assert not hash_1 == U64_5_3_20_HASH  # make sure adding a nan changes the hash

    result_2 = hash_sequence([5, 3, 20, None], dtype=pl.UInt64)
    hash_2 = 12473649204421038925
    assert result_2 == hash_2
    assert (
        not hash_2 == hash_1
    )

    # make sure changing the position of the nan changes the result
    assert not hash_2 == U64_5_3_20_HASH


def test_hash_null_str():
    result_1 = hash_sequence(["this", None, "is", "not", "pig", "latin"])
    hash_1 = 4106027340556122483
    assert hash_1 == result_1

    result_2 = hash_sequence(["this", "is", "not", "pig", "latin"])

    hash_2 = 13508961007917248260
    assert hash_2 == result_2
    assert not hash_1 == hash_2


def test_hash_str():
    """
    Basic test of the string hashing
    """
    result_1 = hash_sequence(["this", "is", "not"])
    hash_1 = 5568711240597014937
    assert hash_1 == result_1

    # Note the concatenation of this-is
    result_2 = hash_sequence(["thisis", "not", "pig", "latin"])

    hash_2 = 13996995000229945778
    assert hash_2 == result_2
    assert not hash_1 == hash_2

def test_enum():
    bears_enum = pl.Enum(["Polar", "Panda", "Brown"])

    vals = ["Polar", "Panda", "Brown", "Brown", "Polar"]
    enum_result = hash_sequence(vals, dtype=bears_enum)
    assert enum_result == 9667549460406375702

    #we should get a different answer if this was strings
    assert not enum_result == hash_sequence(vals)

def test_categorical():
    #categorical and enum are treated the same on the rust side
    # I'm not sure if this is a mistake
    # further I'm not sure if this should all be treated like strings
    vals = ["Polar", "Panda", "Brown", "Brown", "Polar"]
    enum_result = hash_sequence(vals, dtype=pl.Categorical)
    assert enum_result == 9667549460406375702

    #we should get a different answer if this was strings
    assert not enum_result == hash_sequence(vals)


def test_namespaced_function():
    """
      Verify that pl.all() works for this
    """
    df_1 = pl.DataFrame({"u64": pl.Series([5, 3, 20], dtype=pl.UInt64)})

    result_1 = df_1.select(pl.col('u64').pl_series_hash.hash_xx())

    expected_df1 = pl.DataFrame({"u64": [U64_5_3_20_HASH]})

    assert result_1.equals(expected_df1)

    df_2 = pl.DataFrame({
        "u64": pl.Series([5, 3, 20], dtype=pl.UInt64),
        'i64': pl.Series([5, 3, 20], dtype=pl.Int64)})
    result_2 = df_2.select(pl.all().pl_series_hash.hash_xx())

    expected_df2 = pl.DataFrame({"u64": [U64_5_3_20_HASH], 'i64':[I64_5_3_20_HASH]})

    assert result_2.equals(expected_df2)


def test_hash_i8():
    assert 16355387174049678184 == hash_sequence([-5, 3, 20], dtype=pl.Int8)


def test_hash_i16():
    assert 12724362423103321298 == hash_sequence([-5, 3, 20], dtype=pl.Int16)


def test_hash_u8():
    assert 583990390271130319 == hash_sequence([5, 3, 20], dtype=pl.UInt8)


def test_hash_u16():
    assert 12063467163984811126 == hash_sequence([5, 3, 20], dtype=pl.UInt16)


def test_hash_small_int_nulls():
    assert 7909817766092362855 == hash_sequence([5, 3, None, 20], dtype=pl.UInt8)
    assert 9677744788979938805 == hash_sequence([-5, 3, None, 20], dtype=pl.Int16)


def test_hash_small_int_dtypes_differ():
    # same values in different widths must hash differently
    hashes = {
        dtype: hash_sequence([5, 3, 20], dtype=dtype)
        for dtype in (pl.UInt8, pl.UInt16, pl.UInt32, pl.UInt64)
    }
    assert len(set(hashes.values())) == 4


# The tests below cover inputs larger than the 3-6 element ones above. The
# numeric pinned values (here and above) were computed with reference_hash,
# the python implementation of the byte stream. The string ones were computed
# with the original rust implementation and cross-checked against an
# independent python xxhash implementation. They guard any implementation that
# batches writes: the strings are bigger than the 16 KB batch, and 1024 i64
# values is exactly 16 KB of values.


def test_hash_i64_batch_boundary():
    assert 5611367757053173227 == hash_sequence(list(range(1023)), dtype=pl.Int64)
    assert 10440082026870489004 == hash_sequence(list(range(1024)), dtype=pl.Int64)
    assert 16972657332294129089 == hash_sequence(list(range(1025)), dtype=pl.Int64)


def test_hash_i64_large():
    assert 12726463970400046953 == hash_sequence(list(range(-5000, 5000)), dtype=pl.Int64)


def test_hash_i64_large_nulls():
    vals = [None if i % 7 == 0 else i for i in range(5000)]
    assert 6038347491491637373 == hash_sequence(vals, dtype=pl.Int64)


def test_hash_u32_large():
    assert 17532526761970709514 == hash_sequence(list(range(3000)), dtype=pl.UInt32)


def test_hash_f64_large_nulls():
    vals = [None if i % 5 == 0 else i / 3 for i in range(5000)]
    assert 11024200434014010501 == hash_sequence(vals, dtype=pl.Float64)


def test_hash_str_large():
    vals = [None if i % 11 == 0 else f"value_{i % 997}" for i in range(5000)]
    assert 3094550443925357785 == hash_sequence(vals)


def test_hash_str_longer_than_batch():
    assert 11270512369364777496 == hash_sequence(["x" * 40000, "y", None, "z" * 20000])
    assert 1722736321995709060 == hash_sequence(["a" * 16383, "b", "c" * 16384, "d"])


def test_hash_large_same_across_chunks():
    whole = pl.Series(list(range(3000)), dtype=pl.Int64)
    chunked = pl.concat([whole[:1000], whole[1000:1024], whole[1024:]], rechunk=False)
    assert whole.n_chunks() == 1
    assert chunked.n_chunks() == 3

    assert hash_series(whole) == hash_series(chunked)


# The tests below check the numeric, temporal and boolean byte stream (all the
# values, then the null mask) against reference_hash above.

REFERENCE_DTYPES = [
    pl.Int64,
    pl.Int32,
    pl.Int16,
    pl.Int8,
    pl.UInt64,
    pl.UInt32,
    pl.UInt16,
    pl.UInt8,
    pl.Float64,
    pl.Float32,
    pl.Boolean,
    pl.Datetime("us"),
    pl.Duration("ms"),
    pl.Time,
    pl.Date,
]


def dtype_id(dtype):
    return str(dtype)


def make_series(dtype, n, null_every=0) -> pl.Series:
    """n values for dtype, element i is null when null_every divides i"""

    def is_null(i):
        return null_every != 0 and i % null_every == 0

    if dtype == pl.Boolean:
        return pl.Series(
            [None if is_null(i) else i % 3 == 0 for i in range(n)], dtype=dtype
        )
    if dtype in (pl.Float64, pl.Float32):
        floats = [None if is_null(i) else i / 3 for i in range(n)]
        return pl.Series(floats, dtype=pl.Float64).cast(dtype)
    signed = dtype in (pl.Int64, pl.Int32, pl.Int16, pl.Int8)
    offset = 100 if signed else 0
    ints = [None if is_null(i) else (i * 37) % 200 - offset for i in range(n)]
    return pl.Series(ints, dtype=pl.Int64).cast(dtype)


@pytest.mark.parametrize("dtype", REFERENCE_DTYPES, ids=dtype_id)
@pytest.mark.parametrize("n", [0, 1, 7, 8, 9, 17, 1023, 1025, 5000])
@pytest.mark.parametrize("null_every", [0, 3, 1])
def test_hash_matches_reference(dtype, n, null_every):
    ser = make_series(dtype, n, null_every)
    assert hash_series(ser) == reference_hash(ser)


@pytest.mark.parametrize("dtype", REFERENCE_DTYPES, ids=dtype_id)
def test_hash_nulls_are_not_zero(dtype):
    # a null is not the same as a zero value, and the position of the null matters
    all_valid = make_series(dtype, 4, 0)
    null_first = all_valid.scatter([0], None)
    null_second = all_valid.scatter([1], None)
    assert null_first.null_count() == null_second.null_count() == 1
    assert hash_series(all_valid) != hash_series(null_first)
    assert hash_series(null_first) != hash_series(null_second)
    assert hash_series(null_first) == reference_hash(null_first)
    assert hash_series(null_second) == reference_hash(null_second)


@pytest.mark.parametrize(
    "dtype", [pl.Int64, pl.UInt8, pl.Float32, pl.Boolean, pl.Date], ids=dtype_id
)
def test_hash_chunks_with_and_without_nulls(dtype):
    # chunk lengths that are not multiples of 8, some with nulls, some without
    parts = [
        make_series(dtype, 5, 0),
        make_series(dtype, 3, 2),
        make_series(dtype, 11, 0),
        make_series(dtype, 3, 1),
        make_series(dtype, 13, 4),
    ]
    chunked = pl.concat(parts, rechunk=False)
    whole = chunked.rechunk()
    assert chunked.n_chunks() == len(parts)
    assert whole.n_chunks() == 1
    expected = reference_hash(whole)
    assert hash_series(whole) == expected
    assert hash_series(chunked) == expected


@pytest.mark.parametrize("dtype", [pl.Int64, pl.UInt8, pl.Float64, pl.Boolean])
@pytest.mark.parametrize("offset,length", [(0, 61), (3, 61), (5, 85), (7, 1), (8, 40)])
def test_hash_sliced_series(dtype, offset, length):
    # a slice shares the buffers of the original, with a bit offset into the null mask
    ser = make_series(dtype, 100, 3)
    sliced = ser.slice(offset, length)
    assert hash_series(sliced) == reference_hash(sliced)
    assert hash_series(sliced) == hash_series(pl.Series(sliced.to_list(), dtype=dtype))


def test_hash_ignores_values_under_nulls():
    # polars keeps the old value in the buffer underneath a null. It must not
    # change the hash
    clean = pl.Series([5, None, 20, 7], dtype=pl.Int64)
    dirty_3 = pl.Series([5, 3, 20, 7], dtype=pl.Int64).scatter([1], None)
    dirty_99 = pl.Series([5, 99, 20, 7], dtype=pl.Int64).scatter([1], None)
    assert hash_series(clean) == reference_hash(clean)
    assert hash_series(clean) == hash_series(dirty_3) == hash_series(dirty_99)

    clean_f = pl.Series([1.5, None, 2.5], dtype=pl.Float64)
    dirty_f = pl.Series([1.5, 123.0, 2.5], dtype=pl.Float64).scatter([1], None)
    assert hash_series(clean_f) == hash_series(dirty_f)


def test_hash_float_nan_is_not_null():
    nan = float("nan")
    with_nan = pl.Series([1.0, nan, 3.0], dtype=pl.Float64)
    with_null = pl.Series([1.0, None, 3.0], dtype=pl.Float64)
    assert with_nan.null_count() == 0
    assert hash_series(with_nan) != hash_series(with_null)
    assert hash_series(with_nan) == reference_hash(with_nan)


def test_hash_null_is_not_zero():
    # nulls are written as 0 in the value stream, only the mask tells them apart
    assert hash_sequence([5, 0, 20], pl.Int64) != hash_sequence([5, None, 20], pl.Int64)
    assert hash_sequence([True, False], pl.Boolean) != hash_sequence(
        [True, None], pl.Boolean
    )
    assert hash_sequence([0.0, 0.0], pl.Float64) != hash_sequence(
        [0.0, None], pl.Float64
    )
