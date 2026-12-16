import warnings
from decimal import Decimal

import polars as pl
import pytest

import pl_series_hash
from pl_series_hash import hash_xx


def hash_series(ser: pl.Series) -> int:
    return pl.DataFrame({"raw": ser}).select(hash_col=hash_xx("raw"))["hash_col"][0]


# polars 1.17, the oldest version this supports, has no Int128
requires_int128 = pytest.mark.skipif(
    not hasattr(pl, "Int128"), reason="this polars has no Int128"
)
INT128 = pytest.param(getattr(pl, "Int128", None), id="Int128", marks=requires_int128)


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
    assert U64_5_3_20_HASH != I64_5_3_20_HASH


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
    assert hash_1 != U64_5_3_20_HASH  # make sure adding a nan changes the hash

    result_2 = hash_sequence([5, 3, 20, None], dtype=pl.UInt64)
    hash_2 = 12473649204421038925
    assert result_2 == hash_2
    assert (
        hash_2 != hash_1
    )

    # make sure changing the position of the nan changes the result
    assert hash_2 != U64_5_3_20_HASH


def test_hash_null_str():
    result_1 = hash_sequence(["this", None, "is", "not", "pig", "latin"])
    hash_1 = 16583233918056338405
    assert hash_1 == result_1

    result_2 = hash_sequence(["this", "is", "not", "pig", "latin"])

    hash_2 = 11667259496183506825
    assert hash_2 == result_2
    assert hash_1 != hash_2


def test_hash_str():
    """
    Basic test of the string hashing
    """
    result_1 = hash_sequence(["this", "is", "not"])
    hash_1 = 5932560877475614155
    assert hash_1 == result_1

    # Note the concatenation of this-is
    result_2 = hash_sequence(["thisis", "not", "pig", "latin"])

    hash_2 = 11368569206900496696
    assert hash_2 == result_2
    assert hash_1 != hash_2

def test_enum():
    bears_enum = pl.Enum(["Polar", "Panda", "Brown"])

    vals = ["Polar", "Panda", "Brown", "Brown", "Polar"]
    enum_result = hash_sequence(vals, dtype=bears_enum)
    assert enum_result == 7500711248923869805

    #we should get a different answer if this was strings
    assert enum_result != hash_sequence(vals)

def test_categorical():
    #categorical and enum are treated the same on the rust side
    # I'm not sure if this is a mistake
    # further I'm not sure if this should all be treated like strings
    vals = ["Polar", "Panda", "Brown", "Brown", "Polar"]
    enum_result = hash_sequence(vals, dtype=pl.Categorical)
    assert enum_result == 7500711248923869805

    #we should get a different answer if this was strings
    assert enum_result != hash_sequence(vals)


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


def frame_of_many_dtypes() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "u64": pl.Series([5, 3, 20], dtype=pl.UInt64),
            "i64": pl.Series([5, 3, 20], dtype=pl.Int64),
            "f64": pl.Series([1.5, None, 3.5], dtype=pl.Float64),
            "bool": pl.Series([True, None, False], dtype=pl.Boolean),
            "str": pl.Series(["a", None, "a string of more than twelve bytes"], dtype=pl.String),
            "date": pl.Series([0, 1, None], dtype=pl.Date),
            "cat": pl.Series(["x", "y", "x"], dtype=pl.Categorical),
        }
    )


def test_hash_frame():
    df = frame_of_many_dtypes()
    hashes = pl_series_hash.hash_frame(df)
    assert list(hashes) == df.columns
    assert hashes == {name: hash_series(df[name]) for name in df.columns}
    assert hashes["u64"] == U64_5_3_20_HASH
    assert hashes["i64"] == I64_5_3_20_HASH
    assert all(type(val) is int for val in hashes.values())


def test_hash_frame_lazy():
    df = frame_of_many_dtypes()
    doubled = pl.col("i64") * 2
    hashes = pl_series_hash.hash_frame(df.lazy().with_columns(doubled=doubled))
    assert list(hashes) == df.columns + ["doubled"]
    assert hashes == pl_series_hash.hash_frame(df.with_columns(doubled=doubled))


def test_hash_frame_many_columns_and_chunks():
    # 40 columns of 3 chunks each, longer than a batch
    part = pl.DataFrame({f"c{i}": pl.int_range(i, 3000 + i, eager=True) for i in range(40)})
    df = pl.concat([part, part.reverse(), part], rechunk=False)
    assert df.n_chunks() == 3
    hashes = pl_series_hash.hash_frame(df)
    assert hashes == {name: hash_series(df[name]) for name in df.columns}
    assert len(set(hashes.values())) == 40


def test_hash_frame_empty():
    assert pl_series_hash.hash_frame(pl.DataFrame()) == {}
    no_rows = pl.DataFrame({"a": pl.Series([], dtype=pl.Int64), "b": pl.Series([], dtype=pl.String)})
    assert pl_series_hash.hash_frame(no_rows) == {name: hash_series(no_rows[name]) for name in no_rows.columns}


def test_hash_frame_unsupported_dtype():
    df = pl.DataFrame({"a": [1, 2], "list": [[1], [2, 3]]})
    with pytest.raises(pl.exceptions.ComputeError):
        pl_series_hash.hash_frame(df)


@pytest.mark.skipif(
    not hasattr(pl.Config, "set_engine_affinity"), reason="this polars has one engine"
)
@pytest.mark.parametrize("affinity", ["in-memory", "streaming"])
def test_hash_frame_whatever_the_engine_affinity(affinity):
    df = frame_of_many_dtypes()
    expected = {name: hash_series(df[name]) for name in df.columns}
    with pl.Config() as cfg:
        cfg.set_engine_affinity(affinity)
        assert pl_series_hash.hash_frame(df) == expected
        assert pl_series_hash.hash_frame(df.lazy()) == expected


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


@requires_int128
def test_hash_i128():
    result = hash_sequence([-5, 3, 20], dtype=pl.Int128)
    assert 8343674235058727872 == result
    # the same values as an Int64 give a different hash
    assert hash_sequence([-5, 3, 20], dtype=pl.Int64) != result


@requires_int128
def test_hash_i128_beyond_64_bits():
    # all 16 bytes of a value are hashed, not just the low 8
    assert 5954148370628933785 == hash_sequence([2**100, -(2**100), 1], dtype=pl.Int128)


@requires_int128
def test_hash_i128_nulls():
    assert 10042786628918108452 == hash_sequence([5, 3, None, 20], dtype=pl.Int128)


# a decimal is stored as an integer scaled by 10 ** scale. 1.50, 2.25 and -3.00
# are 150, 225 and -300 at a scale of 2
DECIMAL_10_2_HASH = 3370874161175845474
DECIMAL_10_2_NULL_AT_1 = 8556096264729533046
DECIMAL_10_3_HASH = 5146658677092499902
DECIMAL_12_2_HASH = 10307947418313379373
I128_150_225_NEG300_HASH = 17302006650134541861


def decimal_series(vals, precision=10, scale=2) -> pl.Series:
    vals = [None if v is None else Decimal(v) for v in vals]
    return pl.Series(vals, dtype=pl.Decimal(precision, scale))


def test_hash_decimal():
    assert DECIMAL_10_2_HASH == hash_series(decimal_series(["1.50", "2.25", "-3.00"]))
    assert DECIMAL_10_2_NULL_AT_1 == hash_series(decimal_series(["1.50", None, "-3.00"]))
    assert DECIMAL_10_2_HASH != DECIMAL_10_2_NULL_AT_1


@requires_int128
def test_hash_decimal_scale_and_precision_differ():
    # the stored integers are 150, 225 and -300 in every one of these
    scale_3 = decimal_series(["0.150", "0.225", "-0.300"], 10, 3)
    precision_12 = decimal_series(["1.50", "2.25", "-3.00"], 12, 2)
    assert DECIMAL_10_3_HASH == hash_series(scale_3)
    assert DECIMAL_12_2_HASH == hash_series(precision_12)
    assert I128_150_225_NEG300_HASH == hash_sequence([150, 225, -300], dtype=pl.Int128)

    all_hashes = [
        DECIMAL_10_2_HASH,
        DECIMAL_10_3_HASH,
        DECIMAL_12_2_HASH,
        I128_150_225_NEG300_HASH,
    ]
    assert len(set(all_hashes)) == len(all_hashes)


# The tests below cover inputs larger than the 3-6 element ones above. They
# guard any implementation that batches writes: the strings are bigger than the
# 16 KB batch, and 1024 i64 values is exactly 16 KB of values.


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
    assert 2323825039335564868 == hash_sequence(vals)


def test_hash_str_longer_than_batch():
    assert 7841345218540142229 == hash_sequence(["x" * 40000, "y", None, "z" * 20000])
    assert 10764569774481490753 == hash_sequence(["a" * 16383, "b", "c" * 16384, "d"])


def test_hash_categorical_large():
    vals = [None if i % 11 == 0 else f"value_{i % 997}" for i in range(5000)]
    assert 11764290187541752932 == hash_sequence(vals, dtype=pl.Categorical)

    categories = sorted({val for val in vals if val is not None})
    assert 11764290187541752932 == hash_sequence(vals, dtype=pl.Enum(categories))


def test_hash_categorical_longer_than_batch():
    vals = ["x" * 40000, "y", None, "z" * 20000]
    assert 10205641141395228901 == hash_sequence(vals, dtype=pl.Categorical)


# Binary can hold any byte, so each element is written with its length rather than
# a separator, and a null is told apart from an empty value by the null mask
BINARY_NO_NULLS = 14443559152126493409
BINARY_NULL_AT_1 = 16305436514339160492
BINARY_EMPTY_AT_1 = 12271996591527045639


def test_hash_binary_null_positions():
    assert BINARY_NO_NULLS == hash_sequence([b"a", b"bc", b"", b"def"], pl.Binary)
    assert BINARY_NULL_AT_1 == hash_sequence([b"a", None, b"", b"def"], pl.Binary)
    assert BINARY_EMPTY_AT_1 == hash_sequence([b"a", b"", b"", b"def"], pl.Binary)

    all_hashes = [BINARY_NO_NULLS, BINARY_NULL_AT_1, BINARY_EMPTY_AT_1]
    assert len(set(all_hashes)) == len(all_hashes)


BINARY_AB_C = 9277853937060587018
BINARY_A_BC = 9532657290561482184
BINARY_SEPARATOR_BYTES_1 = 1881370505868128765
BINARY_SEPARATOR_BYTES_2 = 18274685028134772145


def test_hash_binary_element_boundaries():
    # the same bytes split in a different place, including the bytes 128 and 129
    # that the string hash uses as separators
    assert BINARY_AB_C == hash_sequence([b"ab", b"c"], pl.Binary)
    assert BINARY_A_BC == hash_sequence([b"a", b"bc"], pl.Binary)
    assert BINARY_SEPARATOR_BYTES_1 == hash_sequence([b"a\x80", b"b"], pl.Binary)
    assert BINARY_SEPARATOR_BYTES_2 == hash_sequence([b"a", b"\x80b"], pl.Binary)

    all_hashes = [
        BINARY_AB_C,
        BINARY_A_BC,
        BINARY_SEPARATOR_BYTES_1,
        BINARY_SEPARATOR_BYTES_2,
    ]
    assert len(set(all_hashes)) == len(all_hashes)


def test_hash_binary_all_byte_values():
    assert 2616601765965212077 == hash_sequence([bytes(range(256))], pl.Binary)


def test_hash_binary_differs_from_string():
    # verify that the same bytes as a different type result in a different hash
    assert hash_sequence(["a", "bc", "", "def"]) != BINARY_NO_NULLS


def test_hash_binary_longer_than_batch():
    vals = [b"x" * 40000, b"y", None, b"z" * 20000]
    assert 2763198559318805829 == hash_sequence(vals, pl.Binary)


def test_hash_binary_large():
    vals = [None if i % 11 == 0 else f"value_{i % 997}".encode() * (1 + i % 5) for i in range(5000)]
    assert 12212235551610365331 == hash_sequence(vals, pl.Binary)


BINARY_CHUNKS = 1935248635943729345


def test_hash_binary_chunks_same_as_whole():
    parts = [
        pl.Series([b"a", None, b"bc"], dtype=pl.Binary),
        pl.Series([b"", b"def"], dtype=pl.Binary),
        pl.Series([None], dtype=pl.Binary),
        pl.Series([b"ghij", b"k", b""], dtype=pl.Binary),
    ]
    chunked = pl.concat(parts, rechunk=False)
    whole = chunked.rechunk()
    assert chunked.n_chunks() == len(parts)
    assert whole.n_chunks() == 1
    assert hash_series(chunked) == BINARY_CHUNKS
    assert hash_series(whole) == BINARY_CHUNKS


@pytest.mark.parametrize("offset", [0, 1, 3, 8, 9, 64, 67])
@pytest.mark.parametrize("length", [1, 7, 8, 9, 63, 64, 65, 129])
def test_hash_binary_sliced_series_same_as_fresh(offset, length):
    # a slice shares the buffers of the original, including the null mask, with
    # a bit offset into it
    vals = [None if i % 3 == 0 else bytes([i % 256]) * (i % 4) for i in range(300)]
    sliced = pl.Series(vals, dtype=pl.Binary).slice(offset, length)
    fresh = pl.Series(sliced.to_list(), dtype=pl.Binary)
    assert len(sliced) == length
    assert hash_series(sliced) == hash_series(fresh)


def test_hash_large_same_across_chunks():
    whole = pl.Series(list(range(3000)), dtype=pl.Int64)
    chunked = pl.concat([whole[:1000], whole[1000:1024], whole[1024:]], rechunk=False)
    assert whole.n_chunks() == 1
    assert chunked.n_chunks() == 3

    assert hash_series(whole) == hash_series(chunked)


# Bools and the null mask are bit packed, and the packed bits are also hashed in
# 16 KB batches. That is 131072 elements, so these are longer than that.


def test_hash_bool_longer_than_bit_batch():
    vals = [None if i % 7 == 0 else i % 3 == 0 for i in range(300_000)]
    assert 14125526980941939552 == hash_sequence(vals, dtype=pl.Boolean)


def test_hash_i64_nulls_longer_than_bit_batch():
    vals = [None if i % 7 == 0 else i for i in range(300_000)]
    assert 12344877821475540212 == hash_sequence(vals, dtype=pl.Int64)


def test_hash_i64_nulls_longer_than_bit_batch_sliced():
    # a slice that doesn't start on a byte of the null mask
    vals = [None if i % 7 == 0 else i for i in range(300_000)]
    sliced = pl.Series(vals, dtype=pl.Int64).slice(3)
    assert len(sliced) == 299_997
    assert 4142270499117519724 == hash_series(sliced)
    assert 4142270499117519724 == hash_sequence(vals[3:], dtype=pl.Int64)


def test_hash_longer_than_bit_batch_same_across_chunks():
    # chunks with and without nulls, the second one starts on a byte of the
    # null mask and the third one doesn't
    parts = [
        pl.Series(list(range(8)), dtype=pl.Int64),
        pl.Series([None if i % 7 == 0 else i for i in range(200_001)], dtype=pl.Int64),
        pl.Series([None if i % 5 == 0 else i for i in range(200_000)], dtype=pl.Int64),
        pl.Series(list(range(150_000)), dtype=pl.Int64),
    ]
    chunked = pl.concat(parts, rechunk=False)
    whole = chunked.rechunk()
    assert chunked.n_chunks() == 4
    assert whole.n_chunks() == 1

    assert 7839496689673482316 == hash_series(chunked)
    assert 7839496689673482316 == hash_series(whole)


# Series that must hash differently. Every hash is pinned, and the inequality is
# checked by comparing the pinned constants.

INT8_5_8_20_HASH = 11176042648217540340
INT16_5_8_20_HASH = 6192411594378414900
INT32_5_8_20_HASH = 17331455939995107946
INT64_5_8_20_HASH = 9009682419725909748
UINT8_5_8_20_HASH = 17928755050184902041
UINT16_5_8_20_HASH = 814776334288620982
UINT32_5_8_20_HASH = 11212150075352366199
UINT64_5_8_20_HASH = 3433826584634889218
INT128_5_8_20_HASH = 15836830649447257875


def test_hash_same_values_different_int_dtypes():
    assert INT8_5_8_20_HASH == hash_sequence([5, 8, 20], pl.Int8)
    assert INT16_5_8_20_HASH == hash_sequence([5, 8, 20], pl.Int16)
    assert INT32_5_8_20_HASH == hash_sequence([5, 8, 20], pl.Int32)
    assert INT64_5_8_20_HASH == hash_sequence([5, 8, 20], pl.Int64)
    assert UINT8_5_8_20_HASH == hash_sequence([5, 8, 20], pl.UInt8)
    assert UINT16_5_8_20_HASH == hash_sequence([5, 8, 20], pl.UInt16)
    assert UINT32_5_8_20_HASH == hash_sequence([5, 8, 20], pl.UInt32)
    assert UINT64_5_8_20_HASH == hash_sequence([5, 8, 20], pl.UInt64)

    all_hashes = [
        INT8_5_8_20_HASH,
        INT16_5_8_20_HASH,
        INT32_5_8_20_HASH,
        INT64_5_8_20_HASH,
        UINT8_5_8_20_HASH,
        UINT16_5_8_20_HASH,
        UINT32_5_8_20_HASH,
        UINT64_5_8_20_HASH,
    ]
    assert len(set(all_hashes)) == len(all_hashes)


@requires_int128
def test_hash_same_values_as_int128_differ_from_the_other_int_dtypes():
    assert INT128_5_8_20_HASH == hash_sequence([5, 8, 20], pl.Int128)
    other_hashes = [
        INT8_5_8_20_HASH,
        INT16_5_8_20_HASH,
        INT32_5_8_20_HASH,
        INT64_5_8_20_HASH,
        UINT8_5_8_20_HASH,
        UINT16_5_8_20_HASH,
        UINT32_5_8_20_HASH,
        UINT64_5_8_20_HASH,
    ]
    assert INT128_5_8_20_HASH not in other_hashes


# [5, 3, 20, 7] as Int64 with a null (or a zero) in different places
I64_NO_NULLS = 14328318752598379942
I64_NULL_AT_0 = 9695651599606478964
I64_NULL_AT_1 = 9909051036006503355
I64_NULL_AT_2 = 13364294532301423406
I64_NULL_AT_3 = 5625901451427256431
I64_ZERO_AT_0 = 8788085473020314893
I64_ZERO_AT_2 = 13115172442008415683
I64_TWO_NULLS_0_1 = 4776638033528472089
I64_TWO_NULLS_2_3 = 15348651191876293774


def test_hash_i64_null_positions():
    vals = [5, 3, 20, 7]
    assert I64_NO_NULLS == hash_sequence(vals, pl.Int64)
    assert I64_NULL_AT_0 == hash_sequence([None, 3, 20, 7], pl.Int64)
    assert I64_NULL_AT_1 == hash_sequence([5, None, 20, 7], pl.Int64)
    assert I64_NULL_AT_2 == hash_sequence([5, 3, None, 7], pl.Int64)
    assert I64_NULL_AT_3 == hash_sequence([5, 3, 20, None], pl.Int64)
    assert I64_TWO_NULLS_0_1 == hash_sequence([None, None, 20, 7], pl.Int64)
    assert I64_TWO_NULLS_2_3 == hash_sequence([5, 3, None, None], pl.Int64)

    all_hashes = [
        I64_NO_NULLS,
        I64_NULL_AT_0,
        I64_NULL_AT_1,
        I64_NULL_AT_2,
        I64_NULL_AT_3,
        I64_TWO_NULLS_0_1,
        I64_TWO_NULLS_2_3,
    ]
    assert len(set(all_hashes)) == len(all_hashes)


def test_hash_i64_null_is_not_zero():
    assert I64_ZERO_AT_0 == hash_sequence([0, 3, 20, 7], pl.Int64)
    assert I64_ZERO_AT_2 == hash_sequence([5, 3, 0, 7], pl.Int64)
    assert I64_ZERO_AT_0 != I64_NULL_AT_0
    assert I64_ZERO_AT_2 != I64_NULL_AT_2
    assert I64_ZERO_AT_0 != I64_ZERO_AT_2


BOOL_NO_NULLS = 10171267680629130125
BOOL_NULL_AT_0 = 328468650499914766
BOOL_NULL_AT_1 = 3090987573791335961
BOOL_NULL_AT_2 = 9616750168859649200
BOOL_NULL_AT_3 = 12809492873813672057


def test_hash_bool_null_positions():
    assert BOOL_NO_NULLS == hash_sequence([True, False, True, False], pl.Boolean)
    assert BOOL_NULL_AT_0 == hash_sequence([None, False, True, False], pl.Boolean)
    assert BOOL_NULL_AT_1 == hash_sequence([True, None, True, False], pl.Boolean)
    assert BOOL_NULL_AT_2 == hash_sequence([True, False, None, False], pl.Boolean)
    assert BOOL_NULL_AT_3 == hash_sequence([True, False, True, None], pl.Boolean)

    all_hashes = [
        BOOL_NO_NULLS,
        BOOL_NULL_AT_0,
        BOOL_NULL_AT_1,
        BOOL_NULL_AT_2,
        BOOL_NULL_AT_3,
    ]
    assert len(set(all_hashes)) == len(all_hashes)


F64_NO_NULLS = 13638518214145158300
F64_NULL_AT_0 = 4387612594633947380
F64_NULL_AT_1 = 9982190580414613277
F64_NULL_AT_2 = 7192947451366049318
F64_NAN_AT_1 = 1925718474959909793
F64_ZERO_AT_1 = 166033694767367647


def test_hash_f64_null_positions():
    assert F64_NO_NULLS == hash_sequence([1.5, 2.5, 3.5], pl.Float64)
    assert F64_NULL_AT_0 == hash_sequence([None, 2.5, 3.5], pl.Float64)
    assert F64_NULL_AT_1 == hash_sequence([1.5, None, 3.5], pl.Float64)
    assert F64_NULL_AT_2 == hash_sequence([1.5, 2.5, None], pl.Float64)

    all_hashes = [F64_NO_NULLS, F64_NULL_AT_0, F64_NULL_AT_1, F64_NULL_AT_2]
    assert len(set(all_hashes)) == len(all_hashes)


def test_hash_f64_nan_and_zero_are_not_null():
    nan = float("nan")
    assert F64_NAN_AT_1 == hash_sequence([1.5, nan, 3.5], pl.Float64)
    assert F64_ZERO_AT_1 == hash_sequence([1.5, 0.0, 3.5], pl.Float64)
    all_hashes = [F64_NAN_AT_1, F64_ZERO_AT_1, F64_NULL_AT_1, F64_NO_NULLS]
    assert len(set(all_hashes)) == len(all_hashes)


F32_NO_NULLS = 10385041900640624862
F32_NULL_AT_0 = 9956668205357912221
F32_NULL_AT_1 = 15404017661006648221
F32_NULL_AT_2 = 13511205005489132455


def test_hash_f32_null_positions():
    assert F32_NO_NULLS == hash_sequence([1.5, 2.5, 3.5], pl.Float32)
    assert F32_NULL_AT_0 == hash_sequence([None, 2.5, 3.5], pl.Float32)
    assert F32_NULL_AT_1 == hash_sequence([1.5, None, 3.5], pl.Float32)
    assert F32_NULL_AT_2 == hash_sequence([1.5, 2.5, None], pl.Float32)

    # the same values as a Float64 must not collide with any of them
    all_hashes = [F32_NO_NULLS, F32_NULL_AT_0, F32_NULL_AT_1, F32_NULL_AT_2, F64_NO_NULLS]
    assert len(set(all_hashes)) == len(all_hashes)


DATE_NO_NULLS = 15187503529150560401
DATE_NULL_AT_0 = 11845410806224297341
DATE_NULL_AT_2 = 3174486466496192427
DATETIME_US_NO_NULLS = 10240869580208510527
DATETIME_US_NULL_AT_0 = 10733881792760134926
DATETIME_US_NULL_AT_2 = 8481642276348876391
TIME_NO_NULLS = 2139591845867409268
TIME_NULL_AT_0 = 2093649171158904491
TIME_NULL_AT_2 = 4938101715206412595
DURATION_US_NO_NULLS = 8257866183780031728
DURATION_US_NULL_AT_0 = 18252286857061231989
DURATION_US_NULL_AT_2 = 12319758765367512602


def temporal_series(dtype, null_at=None) -> pl.Series:
    ser = pl.Series([1, 2, 3], dtype=pl.Int64).cast(dtype)
    if null_at is not None:
        ser = ser.scatter([null_at], None)
    return ser


@pytest.mark.parametrize(
    "dtype,no_nulls,null_at_0,null_at_2",
    [
        (pl.Date, DATE_NO_NULLS, DATE_NULL_AT_0, DATE_NULL_AT_2),
        (
            pl.Datetime("us"),
            DATETIME_US_NO_NULLS,
            DATETIME_US_NULL_AT_0,
            DATETIME_US_NULL_AT_2,
        ),
        (pl.Time, TIME_NO_NULLS, TIME_NULL_AT_0, TIME_NULL_AT_2),
        (
            pl.Duration("us"),
            DURATION_US_NO_NULLS,
            DURATION_US_NULL_AT_0,
            DURATION_US_NULL_AT_2,
        ),
    ],
    ids=["date", "datetime", "time", "duration"],
)
def test_hash_temporal_null_positions(dtype, no_nulls, null_at_0, null_at_2):
    assert no_nulls == hash_series(temporal_series(dtype))
    assert null_at_0 == hash_series(temporal_series(dtype, 0))
    assert null_at_2 == hash_series(temporal_series(dtype, 2))
    assert len({no_nulls, null_at_0, null_at_2}) == 3


# Date is stored as an Int32, Datetime and Time as an Int64. The temporal
# series above are all [1, 2, 3] underneath
INT32_1_2_3_HASH = 7604972269405807164
INT64_1_2_3_HASH = 12928950246932286874


def test_hash_temporal_dtypes_differ():
    # verify that the same values as the integer type underneath result in a different hash
    assert INT32_1_2_3_HASH == hash_sequence([1, 2, 3], pl.Int32)
    assert INT64_1_2_3_HASH == hash_sequence([1, 2, 3], pl.Int64)

    all_hashes = [
        DATE_NO_NULLS,
        DATETIME_US_NO_NULLS,
        TIME_NO_NULLS,
        DURATION_US_NO_NULLS,
        INT32_1_2_3_HASH,
        INT64_1_2_3_HASH,
    ]
    assert len(set(all_hashes)) == len(all_hashes)


# [1, 2, 3] is a different length of time in each unit, so the hashes must differ
DURATION_NS_NO_NULLS = 8611387374818773757
DURATION_MS_NO_NULLS = 14812215939370505693


def test_hash_duration_time_units_differ():
    assert DURATION_NS_NO_NULLS == hash_series(temporal_series(pl.Duration("ns")))
    assert DURATION_US_NO_NULLS == hash_series(temporal_series(pl.Duration("us")))
    assert DURATION_MS_NO_NULLS == hash_series(temporal_series(pl.Duration("ms")))

    all_hashes = [DURATION_NS_NO_NULLS, DURATION_US_NO_NULLS, DURATION_MS_NO_NULLS]
    assert len(set(all_hashes)) == len(all_hashes)


# [1, 2, 3] is a different instant in each unit and time zone, so the hashes must differ
DATETIME_NS_NO_NULLS = 11795908342990079677
DATETIME_MS_NO_NULLS = 3831307429882848894
DATETIME_US_UTC_NO_NULLS = 9979240186440502284
DATETIME_US_AMSTERDAM_NO_NULLS = 4666629905521033163


def test_hash_datetime_time_units_and_zones_differ():
    assert DATETIME_NS_NO_NULLS == hash_series(temporal_series(pl.Datetime("ns")))
    assert DATETIME_US_NO_NULLS == hash_series(temporal_series(pl.Datetime("us")))
    assert DATETIME_MS_NO_NULLS == hash_series(temporal_series(pl.Datetime("ms")))
    assert DATETIME_US_UTC_NO_NULLS == hash_series(temporal_series(pl.Datetime("us", "UTC")))
    assert DATETIME_US_AMSTERDAM_NO_NULLS == hash_series(
        temporal_series(pl.Datetime("us", "Europe/Amsterdam"))
    )

    all_hashes = [
        DATETIME_NS_NO_NULLS,
        DATETIME_US_NO_NULLS,
        DATETIME_MS_NO_NULLS,
        DATETIME_US_UTC_NO_NULLS,
        DATETIME_US_AMSTERDAM_NO_NULLS,
    ]
    assert len(set(all_hashes)) == len(all_hashes)


# Arrays hash each row as its own series, then hash those hashes
ARRAY_INT64 = 6109725158432300564
ARRAY_INT32 = 11620248786884537366


def array_series(dtype) -> pl.Series:
    return pl.Series([[1, 2], [3, 4]], dtype=pl.Array(pl.Int64, 2)).cast(pl.Array(dtype, 2))


def test_hash_array_int_dtypes():
    assert ARRAY_INT64 == hash_series(array_series(pl.Int64))
    assert ARRAY_INT32 == hash_series(array_series(pl.Int32))
    assert ARRAY_INT64 != ARRAY_INT32


# The rows of an array keep their dtype, so these differ from the integer arrays
ARRAY_DATE = 380850510095836829
ARRAY_DATETIME_US = 12837694749790828309
ARRAY_DURATION_MS = 10686376894415481403
ARRAY_DURATION_NS = 10368403910928352914
ARRAY_TIME = 12476721710280177743


@pytest.mark.parametrize(
    "dtype,expected",
    [
        (pl.Date, ARRAY_DATE),
        (pl.Datetime("us"), ARRAY_DATETIME_US),
        (pl.Duration("ms"), ARRAY_DURATION_MS),
        (pl.Duration("ns"), ARRAY_DURATION_NS),
        (pl.Time, ARRAY_TIME),
    ],
    ids=["date", "datetime", "duration_ms", "duration_ns", "time"],
)
def test_hash_array_of_temporal_keeps_its_dtype(dtype, expected):
    assert expected == hash_series(array_series(dtype))


def test_hash_array_temporal_dtypes_differ():
    all_hashes = [
        ARRAY_INT64,
        ARRAY_INT32,
        ARRAY_DATE,
        ARRAY_DATETIME_US,
        ARRAY_DURATION_MS,
        ARRAY_DURATION_NS,
        ARRAY_TIME,
    ]
    assert len(set(all_hashes)) == len(all_hashes)


# The null mask is bit packed, so check lengths around the byte boundaries. The
# last element is null.
I64_LEN_7_NULL_LAST = 12400451697026617735
I64_LEN_8_NULL_LAST = 10343034103732826918
I64_LEN_9_NULL_LAST = 12002456552322647438
I64_LEN_16_NULL_LAST = 5563051053280165990
I64_LEN_17_NULL_LAST = 8152067655847903999
I64_LEN_8_ALL_NULL = 13175232848066770874
I64_LEN_9_ALL_NULL = 5330568890576223183


def test_hash_null_mask_byte_boundaries():
    def null_last(n):
        return hash_sequence(list(range(n - 1)) + [None], pl.Int64)

    assert I64_LEN_7_NULL_LAST == null_last(7)
    assert I64_LEN_8_NULL_LAST == null_last(8)
    assert I64_LEN_9_NULL_LAST == null_last(9)
    assert I64_LEN_16_NULL_LAST == null_last(16)
    assert I64_LEN_17_NULL_LAST == null_last(17)
    assert I64_LEN_8_ALL_NULL == hash_sequence([None] * 8, pl.Int64)
    assert I64_LEN_9_ALL_NULL == hash_sequence([None] * 9, pl.Int64)

    all_hashes = [
        I64_LEN_7_NULL_LAST,
        I64_LEN_8_NULL_LAST,
        I64_LEN_9_NULL_LAST,
        I64_LEN_16_NULL_LAST,
        I64_LEN_17_NULL_LAST,
        I64_LEN_8_ALL_NULL,
        I64_LEN_9_ALL_NULL,
    ]
    assert len(set(all_hashes)) == len(all_hashes)


# A series of nothing but nulls is hashed as its type, its length and one byte,
# with no values and no null mask

# the hash of [None, None, None]
ALL_NULL_LEN_3 = [
    (pl.Int8, 5143899155850221642),
    (pl.Int16, 1177823663084462713),
    (pl.Int32, 13270004621779943473),
    (pl.Int64, 13733047955076266828),
    (pl.UInt8, 14393302782005618376),
    (pl.UInt16, 16332964613483726869),
    (pl.UInt32, 7727796670913577176),
    (pl.UInt64, 3147110663177062701),
    (pl.Float32, 12267488000442072097),
    (pl.Float64, 5875346652498923279),
    (pl.Boolean, 600248123930162391),
    (pl.String, 6915673515939102289),
    (pl.Binary, 15409219981743309445),
    (pl.Date, 2640039987081785404),
    (pl.Time, 18100290633436716376),
    (pl.Datetime("ns"), 1769802992942626126),
    (pl.Datetime("us"), 9080706337554133614),
    (pl.Datetime("ms"), 7726672255915410772),
    (pl.Datetime("us", "UTC"), 10264235831061400805),
    (pl.Duration("ns"), 12028612930843937260),
    (pl.Duration("ms"), 3970518592685235488),
    (pl.Decimal(18, 2), 4703946145814140559),
    (pl.Decimal(18, 3), 2346871386693350093),
    (pl.Categorical, 9878016282673620330),
    (pl.Null, 1166182766400766660),
]
ALL_NULL_LEN_3_INT128 = 13945554812920572642
I64_LEN_5000_ALL_NULL = 7142026137687909288
NULL_LEN_1 = 5011962044457437612
NULL_NO_ELEMENTS = 16954240764854909556
STRUCT_ALL_NULL_FIELD = 2457736796936608905
ARRAY_ALL_NULL_ROW = 13289774276706626186


@pytest.mark.parametrize(("dtype", "expected"), ALL_NULL_LEN_3, ids=[str(dtype) for dtype, _ in ALL_NULL_LEN_3])
def test_hash_all_null(dtype, expected):
    assert hash_sequence([None, None, None], dtype) == expected


@requires_int128
def test_hash_all_null_i128():
    assert hash_sequence([None, None, None], pl.Int128) == ALL_NULL_LEN_3_INT128


def test_hash_all_null_dtypes_differ():
    # the time unit, the time zone and the scale of a decimal are part of the
    # type, so they still count when there are no values to tell apart
    hashes = [expected for _, expected in ALL_NULL_LEN_3] + [ALL_NULL_LEN_3_INT128]
    assert len(set(hashes)) == len(hashes)


def test_hash_all_null_enum_same_as_categorical():
    # a categorical and an enum with the same strings hash the same, and with
    # nothing but nulls there are no strings
    assert hash_sequence([None, None, None], pl.Enum(["a", "b"])) == dict(ALL_NULL_LEN_3)[pl.Categorical]


@pytest.mark.parametrize("dtype", [pl.Int8, pl.Int64, pl.Float64, pl.Boolean, pl.String, pl.Binary, pl.Categorical, pl.Null], ids=str)
def test_hash_all_null_lengths_differ(dtype):
    lengths = [1, 2, 3, 7, 8, 9, 63, 64, 65, 5000]
    hashes = [hash_sequence([None] * n, dtype) for n in lengths]
    assert len(set(hashes)) == len(hashes)
    # no elements is not all null, it is hashed like a series without nulls
    assert hash_sequence([], dtype) not in hashes


def test_hash_all_null_longer_than_batch():
    assert hash_sequence([None] * 5000, pl.Int64) == I64_LEN_5000_ALL_NULL


def test_hash_all_null_is_not_zeros():
    assert hash_sequence([None] * 3, pl.Int64) != hash_sequence([0, 0, 0], pl.Int64)
    assert hash_sequence([None] * 3, pl.Float64) != hash_sequence([0.0, 0.0, 0.0], pl.Float64)
    assert hash_sequence([None] * 3, pl.Boolean) != hash_sequence([False] * 3, pl.Boolean)
    assert hash_sequence([None] * 3, pl.String) != hash_sequence(["", "", ""], pl.String)
    assert hash_sequence([None] * 3, pl.Binary) != hash_sequence([b"", b"", b""], pl.Binary)
    # one value among the nulls
    assert hash_sequence([None] * 3, pl.Int64) != hash_sequence([None, None, 0], pl.Int64)
    assert hash_sequence([None] * 3, pl.String) != hash_sequence([None, "", None], pl.String)


@pytest.mark.parametrize("dtype", [pl.Int8, pl.Int64, pl.Float64, pl.Boolean, pl.String, pl.Datetime("us")], ids=str)
@pytest.mark.parametrize("length", [1, 3, 64, 200])
def test_hash_all_null_same_however_it_is_stored(dtype, length):
    expected = hash_sequence([None] * length, dtype)
    nulls = pl.Series([None] * length, dtype=dtype)
    values = pl.Series([1] * length, dtype=pl.Int64).cast(dtype if dtype != pl.String else pl.Int64).cast(dtype)

    # the middle of a longer series, with values on either side
    middle = pl.concat([values, nulls, values]).slice(length, length)
    assert middle.null_count() == length
    assert hash_series(middle) == expected

    # several chunks
    if length >= 3:
        chunked = pl.concat([nulls.slice(0, 1), nulls.slice(1, 1), nulls.slice(2)], rechunk=False)
        assert chunked.n_chunks() == 3
        assert hash_series(chunked) == expected

    # scatter leaves the old values underneath the nulls
    assert hash_series(values.clone().scatter(list(range(length)), None)) == expected

    # a Null column cast to the dtype
    assert hash_series(pl.Series([None] * length, dtype=pl.Null).cast(dtype)) == expected


def test_hash_all_null_categorical_same_however_it_is_stored():
    expected = hash_sequence([None] * 3, pl.Categorical)
    longer = pl.Series(["a", None, None, None, "b"], dtype=pl.Categorical)
    assert hash_series(longer.slice(1, 3)) == expected
    assert hash_series(pl.Series([None] * 3, dtype=pl.String).cast(pl.Categorical)) == expected


def test_hash_all_null_binary_same_however_it_is_stored():
    expected = dict(ALL_NULL_LEN_3)[pl.Binary]
    longer = pl.Series([b"a", None, None, None, b"bc"], dtype=pl.Binary)
    assert hash_series(longer.slice(1, 3)) == expected

    nulls = pl.Series([None] * 3, dtype=pl.Binary)
    chunked = pl.concat([nulls.slice(0, 1), nulls.slice(1, 1), nulls.slice(2)], rechunk=False)
    assert chunked.n_chunks() == 3
    assert hash_series(chunked) == expected

    assert hash_series(pl.Series([None] * 3, dtype=pl.Null).cast(pl.Binary)) == expected


def test_hash_null_dtype():
    # a Null column is nothing but nulls, so its length is all there is to it
    assert hash_sequence([None], pl.Null) == NULL_LEN_1
    assert hash_sequence([], pl.Null) == NULL_NO_ELEMENTS
    assert hash_sequence([None, None, None], pl.Null) != hash_sequence([None, None, None], pl.Int64)
    assert hash_sequence([], pl.Null) != hash_sequence([], pl.Int64)


def test_hash_struct_with_all_null_field():
    with_nulls = pl.DataFrame({"x": [1, 2, 3], "y": pl.Series([None] * 3, dtype=pl.String)}).to_struct("s")
    assert hash_series(with_nulls) == STRUCT_ALL_NULL_FIELD
    with_empty = pl.DataFrame({"x": [1, 2, 3], "y": ["", "", ""]}).to_struct("s")
    assert hash_series(with_empty) != STRUCT_ALL_NULL_FIELD


def test_hash_array_with_all_null_row():
    arr = pl.Series([[1, 2], [None, None], [3, None]], dtype=pl.Array(pl.Int64, 2))
    assert hash_series(arr) == ARRAY_ALL_NULL_ROW
    zeros = pl.Series([[1, 2], [0, 0], [3, None]], dtype=pl.Array(pl.Int64, 2))
    assert hash_series(zeros) != ARRAY_ALL_NULL_ROW


# Series that must hash the same


MIXED_CHUNKS_I64 = 16113699800042275075


def mixed_chunk_parts(dtype) -> list[pl.Series]:
    # chunk lengths that are not multiples of 8, some with nulls, some without
    def part(n, null_every):
        vals = [None if null_every and i % null_every == 0 else i for i in range(n)]
        return pl.Series(vals, dtype=pl.Int64).cast(dtype)

    return [part(5, 0), part(3, 2), part(11, 0), part(3, 1), part(13, 4)]


def test_hash_chunks_with_and_without_nulls_i64():
    parts = mixed_chunk_parts(pl.Int64)
    chunked = pl.concat(parts, rechunk=False)
    whole = chunked.rechunk()
    assert chunked.n_chunks() == len(parts)
    assert whole.n_chunks() == 1
    assert hash_series(chunked) == MIXED_CHUNKS_I64
    assert hash_series(whole) == MIXED_CHUNKS_I64


@pytest.mark.parametrize(
    "dtype",
    [
        pl.Int8,
        pl.UInt32,
        pl.Float32,
        pl.Float64,
        pl.Date,
        pl.Datetime("us"),
        INT128,
        pl.Decimal(20, 2),
    ],
    ids=str,
)
def test_hash_chunks_same_as_whole(dtype):
    chunked = pl.concat(mixed_chunk_parts(dtype), rechunk=False)
    whole = chunked.rechunk()
    assert chunked.n_chunks() == 5
    assert whole.n_chunks() == 1
    assert hash_series(chunked) == hash_series(whole)


def test_hash_chunks_same_as_whole_bool():
    parts = [
        pl.Series([True, False, True, True, False], dtype=pl.Boolean),
        pl.Series([None, True, None], dtype=pl.Boolean),
        pl.Series([False] * 11, dtype=pl.Boolean),
        pl.Series([None, None, None], dtype=pl.Boolean),
        pl.Series([True, None, False] * 4 + [True], dtype=pl.Boolean),
    ]
    chunked = pl.concat(parts, rechunk=False)
    whole = chunked.rechunk()
    assert chunked.n_chunks() == len(parts)
    assert whole.n_chunks() == 1
    assert hash_series(chunked) == hash_series(whole)


# The null mask and the bool values are built from 64 bit words, so the tests
# above that use a few elements never fill one. These chunk lengths are around
# 64 and 8, with and without nulls.
LONG_CHUNKS_I64 = 18329139513157506081
LONG_CHUNKS_BOOL = 7131067764679168628


def long_chunk_parts(dtype) -> list[pl.Series]:
    def part(n, null_every):
        vals = [None if null_every and i % null_every == 0 else i for i in range(n)]
        return pl.Series(vals, dtype=pl.Int64).cast(dtype)

    return [
        part(3, 2),
        part(200, 0),
        part(5, 3),
        part(130, 0),
        part(64, 5),
        part(1, 1),
        part(70, 4),
    ]


def test_hash_long_chunks_with_and_without_nulls_i64():
    chunked = pl.concat(long_chunk_parts(pl.Int64), rechunk=False)
    whole = chunked.rechunk()
    assert chunked.n_chunks() == 7
    assert whole.n_chunks() == 1
    assert hash_series(chunked) == LONG_CHUNKS_I64
    assert hash_series(whole) == LONG_CHUNKS_I64


def test_hash_long_chunks_with_and_without_nulls_bool():
    chunked = pl.concat(long_chunk_parts(pl.Boolean), rechunk=False)
    whole = chunked.rechunk()
    assert chunked.n_chunks() == 7
    assert whole.n_chunks() == 1
    assert hash_series(chunked) == LONG_CHUNKS_BOOL
    assert hash_series(whole) == LONG_CHUNKS_BOOL


@pytest.mark.parametrize(
    "dtype",
    [
        pl.Int16,
        pl.UInt32,
        pl.Float64,
        pl.Boolean,
        pl.Date,
        pl.Datetime("us"),
        INT128,
        pl.Decimal(20, 2),
    ],
    ids=str,
)
def test_hash_long_chunks_same_as_whole(dtype):
    chunked = pl.concat(long_chunk_parts(dtype), rechunk=False)
    whole = chunked.rechunk()
    assert chunked.n_chunks() == 7
    assert whole.n_chunks() == 1
    assert hash_series(chunked) == hash_series(whole)


@pytest.mark.parametrize("dtype", [pl.Int8, pl.Int64, pl.Float64, pl.Datetime("us"), INT128], ids=str)
@pytest.mark.parametrize("length", [1, 63, 64, 65, 2048, 40_000])
def test_hash_null_mask_with_no_nulls_same_as_no_mask(dtype, length):
    # a slice keeps the null mask of the series it was cut from, even when it
    # leaves all of the nulls behind
    vals = [i % 100 for i in range(length)]
    with_mask = pl.Series([None] + vals, dtype=dtype).slice(1)
    no_mask = pl.Series(vals, dtype=dtype)
    assert with_mask.null_count() == 0
    assert hash_series(with_mask) == hash_series(no_mask)


def test_hash_chunks_with_nulls_between_chunks_without():
    # chunks with no mask, a mask with nulls and a mask with none, each longer
    # than a 16KB batch of int64s
    vals = [i % 1000 for i in range(3000)]
    no_mask = pl.Series(vals, dtype=pl.Int64)
    nulls = pl.Series([None if i % 7 == 0 else v for i, v in enumerate(vals)], dtype=pl.Int64)
    mask_no_nulls = pl.Series([None] + vals, dtype=pl.Int64).slice(1)
    chunked = pl.concat([no_mask, nulls, mask_no_nulls, nulls, no_mask], rechunk=False)
    whole = pl.Series(chunked.to_list(), dtype=pl.Int64)
    assert chunked.n_chunks() == 5
    assert whole.n_chunks() == 1
    assert hash_series(chunked) == hash_series(whole)


def test_hash_chunk_boundary_moves_nothing():
    # the same 20 values split at every possible place
    vals = [None if i % 3 == 0 else i for i in range(20)]
    whole = pl.Series(vals, dtype=pl.Int64)
    assert whole.n_chunks() == 1
    expected = hash_series(whole)
    for split in range(1, 20):
        two_chunks = pl.concat(
            [pl.Series(vals[:split], dtype=pl.Int64), pl.Series(vals[split:], dtype=pl.Int64)],
            rechunk=False,
        )
        assert two_chunks.n_chunks() == 2
        assert hash_series(two_chunks) == expected


@pytest.mark.parametrize("dtype", [pl.Int64, pl.UInt8, pl.Float64, pl.Boolean, INT128])
@pytest.mark.parametrize("offset", [0, 1, 3, 5, 7, 8, 9, 64, 67])
@pytest.mark.parametrize("length", [1, 7, 8, 9, 60, 63, 64, 65, 129, 200])
def test_hash_sliced_series_same_as_fresh(dtype, offset, length):
    # a slice shares the buffers of the original, including the null mask, with
    # a bit offset into it
    if dtype == pl.Boolean:
        vals = [None if i % 3 == 0 else i % 2 == 0 for i in range(300)]
    else:
        vals = [None if i % 3 == 0 else i % 100 for i in range(300)]
    sliced = pl.Series(vals, dtype=dtype).slice(offset, length)
    fresh = pl.Series(sliced.to_list(), dtype=dtype)
    assert len(sliced) == length
    assert hash_series(sliced) == hash_series(fresh)


def test_hash_ignores_values_under_nulls():
    # polars keeps the old value in the buffer underneath a null. It must not
    # change the hash
    clean = pl.Series([5, None, 20, 7], dtype=pl.Int64)
    dirty_3 = pl.Series([5, 3, 20, 7], dtype=pl.Int64).scatter([1], None)
    dirty_99 = pl.Series([5, 99, 20, 7], dtype=pl.Int64).scatter([1], None)
    assert hash_series(clean) == I64_NULL_AT_1
    assert hash_series(dirty_3) == I64_NULL_AT_1
    assert hash_series(dirty_99) == I64_NULL_AT_1

    clean_f = pl.Series([1.5, None, 3.5], dtype=pl.Float64)
    dirty_f = pl.Series([1.5, 123.0, 3.5], dtype=pl.Float64).scatter([1], None)
    assert hash_series(clean_f) == F64_NULL_AT_1
    assert hash_series(dirty_f) == F64_NULL_AT_1


def can_scatter_int128() -> bool:
    if not hasattr(pl, "Int128"):
        return False
    try:
        pl.Series([1], dtype=pl.Int128).scatter([0], None)
    except pl.exceptions.ComputeError:
        return False
    return True


# polars 1.31 has Int128 but can't scatter into a series of it
INT128_SCATTER = pytest.param(
    getattr(pl, "Int128", None),
    id="Int128",
    marks=pytest.mark.skipif(not can_scatter_int128(), reason="this polars can't scatter into Int128"),
)

# is the element at i null
NULL_PATTERNS = {
    "every other word null": lambda i: (i // 64) % 2 == 1,
    "one null in every word": lambda i: i % 64 == 17,
    "one value in every word": lambda i: i % 64 != 17,
    "one in three null": lambda i: i % 3 == 0,
    "two in three null": lambda i: i % 3 != 0,
}

NULL_PATTERN_HASHES = {
    ("Int8", 200, "every other word null"): 8353087751818440679,
    ("Int8", 200, "one null in every word"): 43448406573150659,
    ("Int8", 200, "one value in every word"): 775722514018682307,
    ("Int8", 200, "one in three null"): 2563714747039761724,
    ("Int8", 200, "two in three null"): 13664418111494243000,
    ("Int8", 2118, "every other word null"): 15099295693852945765,
    ("Int8", 2118, "one null in every word"): 3995842019772648589,
    ("Int8", 2118, "one value in every word"): 11053700670229728124,
    ("Int8", 2118, "one in three null"): 15663908586020570681,
    ("Int8", 2118, "two in three null"): 3392194668828792820,
    ("Int64", 200, "every other word null"): 7532977543142736324,
    ("Int64", 200, "one null in every word"): 17702950931266658262,
    ("Int64", 200, "one value in every word"): 3948640763049006087,
    ("Int64", 200, "one in three null"): 9115009675077188122,
    ("Int64", 200, "two in three null"): 1816143020527173260,
    ("Int64", 2118, "every other word null"): 7016292547164672934,
    ("Int64", 2118, "one null in every word"): 3734768267270731102,
    ("Int64", 2118, "one value in every word"): 14565859495370403245,
    ("Int64", 2118, "one in three null"): 520711909648829756,
    ("Int64", 2118, "two in three null"): 179683457115428667,
}


@pytest.mark.parametrize("pattern", NULL_PATTERNS)
@pytest.mark.parametrize("length", [200, 2118])
@pytest.mark.parametrize("dtype", [pl.Int8, pl.Int64], ids=str)
def test_hash_null_patterns(dtype, length, pattern):
    # The null mask is read 64 elements at a time. 200 elements is three words
    # and a tail of 8, 2118 is a 16KB batch of int64s, a word and a tail of 6.
    # The patterns have words that are all null, all valid, mostly null and
    # mostly valid
    is_null = NULL_PATTERNS[pattern]
    ser = pl.Series([None if is_null(i) else i % 100 + 1 for i in range(length)], dtype=dtype)
    assert hash_series(ser) == NULL_PATTERN_HASHES[(str(dtype), length, pattern)]


@pytest.mark.parametrize("pattern", NULL_PATTERNS)
@pytest.mark.parametrize("length", [63, 64, 65, 200, 2118])
@pytest.mark.parametrize(
    "dtype",
    [pl.Int8, pl.UInt16, pl.Int32, pl.Int64, pl.Float32, pl.Float64, pl.Datetime("us"), INT128_SCATTER],
    ids=str,
)
def test_hash_null_patterns_ignore_values_under_nulls(dtype, length, pattern):
    # scatter leaves the old value underneath a null
    is_null = NULL_PATTERNS[pattern]
    vals = [i % 100 + 1 for i in range(length)]
    nulls = [i for i in range(length) if is_null(i)]
    clean = pl.Series([None if is_null(i) else v for i, v in enumerate(vals)], dtype=dtype)
    dirty = pl.Series(vals, dtype=dtype).scatter(nulls, None)
    assert dirty.null_count() == len(nulls)
    assert hash_series(dirty) == hash_series(clean)
    # 3 bits into the mask
    assert hash_series(dirty.slice(3)) == hash_series(pl.Series(clean.to_list()[3:], dtype=dtype))


BOOL_LONG_NULLS = 14390724850408939813


def test_hash_ignores_values_under_nulls_bool():
    # 200 elements is three 64 bit words and a tail of 8. There is a null in the
    # first word, in a later word and in the tail. scatter on a boolean series
    # clears the bit under the null, but a comparison is computed from the old
    # integer underneath it, so here the bit under each null is set
    null_at = [5, 70, 199]
    clean = pl.Series([None if i in null_at else True for i in range(200)], dtype=pl.Boolean)
    dirty = pl.Series([1] * 200, dtype=pl.Int64).scatter(null_at, None) > 0
    assert hash_series(clean) == BOOL_LONG_NULLS
    assert hash_series(dirty) == BOOL_LONG_NULLS


# Strings, categoricals and enums are hashed as one 16 byte record per element
# followed by the null mask. A string of 12 bytes or fewer is written whole into
# its record, a longer one is written as its length, its first 4 bytes and a
# hash of the whole string.

STR_EMPTY_EMPTY = 8060264607588616470
STR_EMPTY_NULL = 8475560168579443334
STR_NULL_EMPTY = 13659321752093995981
STR_NULL_NULL = 13022512141431716715
STR_EMPTY = 7160180000875191869
STR_NULL = 15555955631468121255
STR_NO_ELEMENTS = 11789976452855695353


def test_hash_str_null_is_not_empty():
    # a null and an empty string have the same record, the null mask tells
    # them apart
    assert STR_EMPTY_EMPTY == hash_sequence(["", ""], pl.String)
    assert STR_EMPTY_NULL == hash_sequence(["", None], pl.String)
    assert STR_NULL_EMPTY == hash_sequence([None, ""], pl.String)
    assert STR_NULL_NULL == hash_sequence([None, None], pl.String)
    assert STR_EMPTY == hash_sequence([""], pl.String)
    assert STR_NULL == hash_sequence([None], pl.String)

    all_hashes = [
        STR_EMPTY_EMPTY,
        STR_EMPTY_NULL,
        STR_NULL_EMPTY,
        STR_NULL_NULL,
        STR_EMPTY,
        STR_NULL,
    ]
    assert len(set(all_hashes)) == len(all_hashes)


# ["a" * n], for lengths on both sides of the 12 bytes that fit in a record
STR_A_TIMES = {
    1: 15136452138744156801,
    3: 110822411372985203,
    4: 15901265961531911949,
    5: 4304667652531194808,
    11: 4656442306525612132,
    12: 4064075777486022274,
    13: 13144752944612504618,
    14: 2647738211509305056,
    16: 10034943112160608853,
    17: 16980880393822224370,
    100: 18065669459649028142,
    1000: 2247626308230756783,
}


def test_hash_str_lengths_around_the_record_size():
    for length, expected in STR_A_TIMES.items():
        assert expected == hash_sequence(["a" * length])
    assert len(set(STR_A_TIMES.values())) == len(STR_A_TIMES)


STR_A = 15136452138744156801
STR_A_ZERO = 14925360127282186079
STR_A_ZERO_ZERO = 13158881135674970670
STR_ZERO = 2173141397393989973


def test_hash_str_trailing_zero_bytes():
    # short strings are zero padded in their record, the length tells these
    # apart
    assert STR_A == hash_sequence(["a"])
    assert STR_A_ZERO == hash_sequence(["a\0"])
    assert STR_A_ZERO_ZERO == hash_sequence(["a\0\0"])
    assert STR_ZERO == hash_sequence(["\0"])
    assert STR_A == STR_A_TIMES[1]

    all_hashes = [STR_A, STR_A_ZERO, STR_A_ZERO_ZERO, STR_ZERO, STR_EMPTY]
    assert len(set(all_hashes)) == len(all_hashes)


STR_LONG = 6481780152066318602
STR_LONG_LAST_BYTE_DIFFERS = 2705576177173739162
STR_LONG_FIFTH_BYTE_DIFFERS = 10317675619890032581
STR_LONG_FIRST_BYTE_DIFFERS = 17256054474505398489


def test_hash_str_long_strings_with_the_same_length():
    # only the length and the first 4 bytes of a long string are written as
    # they are, the rest has to come through the hash of the string
    base = "0123456789" * 4
    assert STR_LONG == hash_sequence([base])
    assert STR_LONG_LAST_BYTE_DIFFERS == hash_sequence([base[:-1] + "x"])
    assert STR_LONG_FIFTH_BYTE_DIFFERS == hash_sequence([base[:4] + "x" + base[5:]])
    assert STR_LONG_FIRST_BYTE_DIFFERS == hash_sequence(["x" + base[1:]])

    all_hashes = [
        STR_LONG,
        STR_LONG_LAST_BYTE_DIFFERS,
        STR_LONG_FIFTH_BYTE_DIFFERS,
        STR_LONG_FIRST_BYTE_DIFFERS,
    ]
    assert len(set(all_hashes)) == len(all_hashes)


STR_E_ACUTE_TIMES_6 = 12693035835652381127
STR_E_ACUTE_TIMES_7 = 5264057783013046884
STR_E_TIMES_12 = 7348403614026996675


def test_hash_str_length_is_in_bytes():
    # "é" is 2 bytes of utf8, so 6 of them fit in a record and 7 don't
    assert STR_E_ACUTE_TIMES_6 == hash_sequence(["é" * 6])
    assert STR_E_ACUTE_TIMES_7 == hash_sequence(["é" * 7])
    assert STR_E_TIMES_12 == hash_sequence(["e" * 12])

    all_hashes = [STR_E_ACUTE_TIMES_6, STR_E_ACUTE_TIMES_7, STR_E_TIMES_12]
    assert len(set(all_hashes)) == len(all_hashes)


# ["one", "a string longer than 12 bytes", "three", "another string longer than 12 bytes"]
# with a null in different places
STR_NO_NULLS = 13713327360337866833
STR_NULL_AT_0 = 5162804199990765760
STR_NULL_AT_1 = 6925100774510058145
STR_NULL_AT_2 = 4626974210175680996
STR_NULL_AT_3 = 15218431656907929557
STR_EMPTY_AT_1 = 9728759548296443473
STR_TWO_NULLS_0_1 = 950151727145221719

SHORT_AND_LONG = [
    "one",
    "a string longer than 12 bytes",
    "three",
    "another string longer than 12 bytes",
]


def with_nulls_at(vals, *positions):
    return [None if i in positions else val for i, val in enumerate(vals)]


def test_hash_str_null_positions():
    assert STR_NO_NULLS == hash_sequence(SHORT_AND_LONG)
    assert STR_NULL_AT_0 == hash_sequence(with_nulls_at(SHORT_AND_LONG, 0))
    assert STR_NULL_AT_1 == hash_sequence(with_nulls_at(SHORT_AND_LONG, 1))
    assert STR_NULL_AT_2 == hash_sequence(with_nulls_at(SHORT_AND_LONG, 2))
    assert STR_NULL_AT_3 == hash_sequence(with_nulls_at(SHORT_AND_LONG, 3))
    assert STR_TWO_NULLS_0_1 == hash_sequence(with_nulls_at(SHORT_AND_LONG, 0, 1))
    assert STR_EMPTY_AT_1 == hash_sequence(["one", "", "three", SHORT_AND_LONG[3]])

    all_hashes = [
        STR_NO_NULLS,
        STR_NULL_AT_0,
        STR_NULL_AT_1,
        STR_NULL_AT_2,
        STR_NULL_AT_3,
        STR_TWO_NULLS_0_1,
        STR_EMPTY_AT_1,
    ]
    assert len(set(all_hashes)) == len(all_hashes)


def test_hash_str_ignores_values_under_nulls():
    # polars can keep the old string underneath a null. It must not change the
    # hash
    dirty_short = pl.Series(["one", "junk", "three", SHORT_AND_LONG[3]]).scatter([1], None)
    dirty_long = pl.Series(["one", "junk" * 10, "three", SHORT_AND_LONG[3]]).scatter([1], None)
    assert STR_NULL_AT_1 == hash_series(dirty_short)
    assert STR_NULL_AT_1 == hash_series(dirty_long)


# Polars keeps a string longer than 12 bytes in a data buffer, and how the
# buffers are laid out depends on how the series was made. The same strings must
# hash the same whatever the layout is.

MIXED_STRINGS = 10206936696310459973


def mixed_strings() -> list[str | None]:
    # short strings, long strings, long strings that repeat and nulls
    vals: list[str | None] = []
    for i in range(3000):
        if i % 13 == 0:
            vals.append(None)
        elif i % 3 == 0:
            vals.append(f"id_{i}")
        elif i % 3 == 1:
            vals.append(f"a long string that is all its own {i}")
        else:
            vals.append(f"a long string that repeats {i % 7}")
    return vals


def test_hash_str_layout_chunks():
    vals = mixed_strings()
    whole = pl.Series(vals)
    chunked = pl.concat(
        [pl.Series(vals[:1000]), pl.Series(vals[1000:1024]), pl.Series(vals[1024:])],
        rechunk=False,
    )
    assert whole.n_chunks() == 1
    assert chunked.n_chunks() == 3
    assert MIXED_STRINGS == hash_series(whole)
    assert MIXED_STRINGS == hash_series(chunked)
    assert MIXED_STRINGS == hash_series(chunked.rechunk())


def test_hash_str_layout_slice_of_a_longer_series():
    # the slice keeps the data buffers of the whole series
    vals = mixed_strings()
    before = [f"a long string before the slice {i}" for i in range(77)]
    after = [f"a long string after the slice {i}" for i in range(55)]
    sliced = pl.Series(before + vals + after).slice(len(before), len(vals))
    assert MIXED_STRINGS == hash_series(sliced)


def test_hash_str_layout_filter_and_gather():
    # filter and gather copy the views and share the data buffers, so the
    # buffers hold strings the series no longer has, and the strings it does
    # have are no longer in order
    vals = mixed_strings()
    padded = pl.Series([val for pair in zip(vals, reversed(vals)) for val in pair])
    keep = pl.Series([True, False] * len(vals))
    assert MIXED_STRINGS == hash_series(padded.filter(keep))

    order = [(i * 7) % len(vals) for i in range(len(vals))]
    shuffled = pl.Series([vals[i] for i in order])
    back_in_order = [order.index(i) for i in range(len(vals))]
    assert MIXED_STRINGS == hash_series(shuffled.gather(back_in_order))


def test_hash_str_layout_parquet(tmp_path):
    # a parquet dictionary page is read as one copy of each distinct string
    # that many elements point to
    path = tmp_path / "mixed_strings.parquet"
    pl.DataFrame({"raw": mixed_strings()}).write_parquet(path)
    assert MIXED_STRINGS == hash_series(pl.read_parquet(path)["raw"])


# The hash of a long string is remembered by where the string is stored once
# the elements of a series are seen to share their strings.

STR_50_LONG_STRINGS_REPEATED = 16748777703215755505
STR_40000_LONG_STRINGS_REPEATED = 6064151960139729717


def test_hash_str_shared_long_strings():
    distinct = [f"{i:02d} " + "-" * 40 for i in range(50)]
    idx = [(i * 7) % 50 for i in range(60_000)]
    shared = pl.Series(distinct).gather(idx)
    copied = pl.Series([distinct[i] for i in idx])
    assert STR_50_LONG_STRINGS_REPEATED == hash_series(shared)
    assert STR_50_LONG_STRINGS_REPEATED == hash_series(copied)


def test_hash_str_more_shared_long_strings_than_are_remembered():
    # 40000 distinct strings don't all fit in what is remembered, so some of
    # them are forgotten and hashed again
    distinct = [f"{i:05d} " + "-" * (10 + i % 30) for i in range(40_000)]
    idx = [(i * 7919) % 40_000 for i in range(150_000)]
    shared = pl.Series(distinct).gather(idx)
    copied = pl.Series([distinct[i] for i in idx])
    assert STR_40000_LONG_STRINGS_REPEATED == hash_series(shared)
    assert STR_40000_LONG_STRINGS_REPEATED == hash_series(copied)


def test_hash_str_shared_long_strings_with_nulls():
    vals = mixed_strings()
    distinct = sorted({val for val in vals if val is not None})
    idx = [None if val is None else distinct.index(val) for val in vals]
    shared = pl.Series(distinct).gather(pl.Series(idx, dtype=pl.UInt32))
    assert shared.to_list() == vals
    assert MIXED_STRINGS == hash_series(shared)


@pytest.mark.parametrize("offset", [0, 1, 3, 7, 8, 9, 1000, 1023, 1024, 1025])
@pytest.mark.parametrize("length", [0, 1, 7, 8, 9, 60, 1024, 1500])
def test_hash_str_sliced_same_as_fresh(offset, length):
    sliced = pl.Series(mixed_strings()).slice(offset, length)
    fresh = pl.Series(sliced.to_list(), dtype=pl.String)
    assert len(sliced) == length
    assert hash_series(sliced) == hash_series(fresh)


def test_hash_str_chunk_boundary_moves_nothing():
    vals = with_nulls_at(SHORT_AND_LONG * 5, 3, 4, 11)
    expected = hash_sequence(vals)
    for split in range(1, len(vals)):
        two_chunks = pl.concat(
            [pl.Series(vals[:split], dtype=pl.String), pl.Series(vals[split:], dtype=pl.String)],
            rechunk=False,
        )
        assert two_chunks.n_chunks() == 2
        assert hash_series(two_chunks) == expected


def test_hash_str_empty_series():
    assert STR_NO_ELEMENTS == hash_sequence([], pl.String)
    assert STR_NO_ELEMENTS == hash_series(pl.Series(["a", "b"]).slice(1, 0))
    assert STR_NO_ELEMENTS != STR_EMPTY



# A categorical or an enum writes the record of the string each element stands
# for, whatever number polars uses for the category underneath.

CAT_MIXED_STRINGS = 11851195916135805531
CAT_NO_NULLS = 1483973354103141113
CAT_NULL_AT_0 = 5289891374301438889
CAT_NULL_AT_1 = 7894372304239012103
CAT_NULL_AT_3 = 13489547917944995024
CAT_ALL_NULL_LEN_1 = 5368685973730456516
CAT_ALL_NULL_LEN_2 = 5542156427445668641
CAT_NO_ELEMENTS = 5179418077718049894


def test_hash_categorical_null_positions():
    assert CAT_NO_NULLS == hash_sequence(SHORT_AND_LONG, pl.Categorical)
    assert CAT_NULL_AT_0 == hash_sequence(with_nulls_at(SHORT_AND_LONG, 0), pl.Categorical)
    assert CAT_NULL_AT_1 == hash_sequence(with_nulls_at(SHORT_AND_LONG, 1), pl.Categorical)
    assert CAT_NULL_AT_3 == hash_sequence(with_nulls_at(SHORT_AND_LONG, 3), pl.Categorical)
    assert CAT_ALL_NULL_LEN_1 == hash_sequence([None], pl.Categorical)
    assert CAT_ALL_NULL_LEN_2 == hash_sequence([None, None], pl.Categorical)
    assert CAT_NO_ELEMENTS == hash_sequence([], pl.Categorical)

    all_hashes = [
        CAT_NO_NULLS,
        CAT_NULL_AT_0,
        CAT_NULL_AT_1,
        CAT_NULL_AT_3,
        CAT_ALL_NULL_LEN_1,
        CAT_ALL_NULL_LEN_2,
        CAT_NO_ELEMENTS,
        # the same strings in a String column
        STR_NO_NULLS,
        STR_NULL_AT_0,
        STR_NULL_AT_1,
        STR_NULL_AT_3,
        STR_NULL,
        STR_NULL_NULL,
        STR_NO_ELEMENTS,
    ]
    assert len(set(all_hashes)) == len(all_hashes)


def test_hash_categorical_order_of_the_categories():
    vals = mixed_strings()
    categories = sorted({val for val in vals if val is not None})
    assert CAT_MIXED_STRINGS == hash_sequence(vals, pl.Categorical)
    assert CAT_MIXED_STRINGS == hash_sequence(vals, pl.Enum(categories))
    assert CAT_MIXED_STRINGS == hash_sequence(vals, pl.Enum(categories[::-1]))
    # categories that no element has
    more_categories = ["not used", *categories, "not used and longer than 12 bytes"]
    assert CAT_MIXED_STRINGS == hash_sequence(vals, pl.Enum(more_categories))
    # the first values of this one are seen in a different order
    reordered = pl.Series(vals[::-1], dtype=pl.Categorical).reverse()
    assert reordered.to_list() == vals
    assert CAT_MIXED_STRINGS == hash_series(reordered)

    assert CAT_MIXED_STRINGS != MIXED_STRINGS


def test_hash_categorical_string_cache():
    # with the string cache on the number polars keeps for a category is its
    # position in the cache, not in the categories of the series
    vals = mixed_strings()
    with warnings.catch_warnings():
        # newer versions of polars have replaced the string cache
        warnings.simplefilter("ignore")
        with pl.StringCache():
            pl.Series([f"something else {i}" for i in range(1000)], dtype=pl.Categorical)
            cached = pl.Series(vals, dtype=pl.Categorical)
            assert CAT_MIXED_STRINGS == hash_series(cached)


def test_hash_categorical_slice_of_a_longer_series():
    # the slice keeps the categories of the whole series
    vals = mixed_strings()
    before = [f"before the slice {i}" for i in range(77)]
    sliced = pl.Series(before + vals + before, dtype=pl.Categorical).slice(len(before), len(vals))
    assert CAT_MIXED_STRINGS == hash_series(sliced)


@pytest.mark.parametrize("offset", [0, 1, 7, 8, 9, 1023, 1024])
@pytest.mark.parametrize("length", [0, 1, 8, 9, 1024, 1500])
def test_hash_categorical_sliced_same_as_fresh(offset, length):
    sliced = pl.Series(mixed_strings(), dtype=pl.Categorical).slice(offset, length)
    fresh = pl.Series(sliced.to_list(), dtype=pl.Categorical)
    assert len(sliced) == length
    assert hash_series(sliced) == hash_series(fresh)


STRUCT_OF_STRINGS = 11419434719821161979


def test_hash_struct_of_strings():
    # a struct is hashed from the hashes of its fields
    vals = mixed_strings()
    struct = pl.DataFrame(
        {"a": pl.Series(vals), "b": pl.Series(vals, dtype=pl.Categorical)}
    ).to_struct("raw")
    assert STRUCT_OF_STRINGS == hash_series(struct)
