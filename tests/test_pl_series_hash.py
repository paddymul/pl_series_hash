import polars as pl
from pl_series_hash import hash_xx


U64_5_3_20_HASH = 6142793559755377588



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

I64_5_3_20_HASH = 12770448285348326088

    
def test_hash_i64_same_u64():
    # verify that the exact same values as a different type result in a different hash
    actual = hash_sequence([5, 3, 20], pl.Int64)
    assert actual == I64_5_3_20_HASH
    assert not U64_5_3_20_HASH == I64_5_3_20_HASH


def test_hash_i64():
    # explicityly tests negative values
    assert 17812342556943928683 == hash_sequence([-5, 3, 20], dtype=pl.Int64)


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
    assert 8094616336673590623 == hash_sequence([-5, 3, 20], dtype=pl.Int32)


def test_hash_u64_nan():
    result_1 = hash_sequence([5, 3, None, 20], dtype=pl.UInt64)

    hash_1 = 6959525719124025770
    assert result_1 == hash_1
    assert not hash_1 == U64_5_3_20_HASH  # make sure adding a nan changes the hash

    result_2 = hash_sequence([5, 3, 20, None], dtype=pl.UInt64)
    hash_2 = 11887503197445608313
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
    assert 6272013365919797755 == hash_sequence([-5, 3, 20], dtype=pl.Int8)


def test_hash_i16():
    assert 5860216122029880740 == hash_sequence([-5, 3, 20], dtype=pl.Int16)


def test_hash_u8():
    assert 3742936407999072413 == hash_sequence([5, 3, 20], dtype=pl.UInt8)


def test_hash_u16():
    assert 274789183125561777 == hash_sequence([5, 3, 20], dtype=pl.UInt16)


def test_hash_small_int_nulls():
    assert 5065950094995335553 == hash_sequence([5, 3, None, 20], dtype=pl.UInt8)
    assert 5253434866324085544 == hash_sequence([-5, 3, None, 20], dtype=pl.Int16)


def test_hash_small_int_dtypes_differ():
    # same values in different widths must hash differently
    hashes = {
        dtype: hash_sequence([5, 3, 20], dtype=dtype)
        for dtype in (pl.UInt8, pl.UInt16, pl.UInt32, pl.UInt64)
    }
    assert len(set(hashes.values())) == 4


# The tests below cover inputs larger than the 3-6 element ones above. The
# pinned values were computed with the implementation that writes to the
# hasher once per element, and the i64 and string ones were cross-checked
# against an independent python xxhash implementation of the byte stream.
# They guard any implementation that batches writes: 1024 i64 values is
# exactly 16 KB of hashed bytes, and the long strings are bigger than 16 KB.


def test_hash_i64_batch_boundary():
    assert 15105558797003616825 == hash_sequence(list(range(1023)), dtype=pl.Int64)
    assert 1301001060070182681 == hash_sequence(list(range(1024)), dtype=pl.Int64)
    assert 10576740783810393614 == hash_sequence(list(range(1025)), dtype=pl.Int64)


def test_hash_i64_large():
    assert 13496388504361161696 == hash_sequence(list(range(-5000, 5000)), dtype=pl.Int64)


def test_hash_i64_large_nulls():
    vals = [None if i % 7 == 0 else i for i in range(5000)]
    assert 1627803244829401068 == hash_sequence(vals, dtype=pl.Int64)


def test_hash_u32_large():
    assert 683519740446073524 == hash_sequence(list(range(3000)), dtype=pl.UInt32)


def test_hash_f64_large_nulls():
    vals = [None if i % 5 == 0 else i / 3 for i in range(5000)]
    assert 18360665250153725699 == hash_sequence(vals, dtype=pl.Float64)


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

    def hash_series(s):
        return pl.DataFrame({"raw": s}).select(hash_col=hash_xx("raw"))["hash_col"][0]

    assert hash_series(whole) == hash_series(chunked)
