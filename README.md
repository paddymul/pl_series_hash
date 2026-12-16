# pl_series_hash


pl_series_hash is a polars plugin to compute lightning fast hashes per series in [polars](https://pola.rs/)

This will be used by [buckaroo](https://github.com/paddymul/buckaroo) to enable summary stats caching.

## using pl_series_hash

```python
>>> import polars as pl
>>> from pl_series_hash import hash_xx
>>> df = pl.DataFrame({"u64": pl.Series([5, 3, 20], dtype=pl.UInt64)})
>>> df.select(hash_col=hash_xx("u64"))
shape: (1, 1)
┌────────────────────┐
│ hash_col           │
│ ---                │
│ u64                │
╞════════════════════╡
│ 517570079430708976 │
└────────────────────┘
```

You can hash every column in a dataframe with the namespaced function.

```python
import pl_series_hash
df.select(pl.all().pl_series_hash.hash_xx())
```

`hash_frame` does the same for a DataFrame or a LazyFrame and gives the hashes back by column name.

```python
>>> from pl_series_hash import hash_frame
>>> hash_frame(pl.DataFrame({"u64": pl.Series([5, 3, 20], dtype=pl.UInt64), "i64": [5, 3, 20]}))
{'u64': 517570079430708976, 'i64': 226730693945066196}
```

Use it, or `df.select`, when there are many columns. They run on the in-memory engine, which hashes the columns in parallel. The streaming engine hashes them one after another, and in polars 2 that is the engine `LazyFrame.collect()` uses unless you pass `engine="in-memory"`. On 16 Int64 columns of 5M rows that is 38 ms against 5 ms.


## Installing pl_series_hash

```
pip install pl_series_hash
```

## properties of pl_series_hash

The same values in a different dtype will result in different different hash values.
The name of a column or struct part doesn't effect the hash values
The presence and position of nulls do affect the hash value

## Hash stability

Hash values are stable across chunking and platforms: a series hashes the same however it is chunked. They are not stable across byte stream changes.

0.3.0 changed the byte stream. Numeric, temporal and boolean columns are now hashed as all of the values followed by the null mask (the old stream interleaved each value with its position), so hashes for those dtypes differ from the ones produced by 0.2.x. Struct and Array hashes are built from the hashes of what they contain, so they also differ when they hold numeric, temporal or boolean data. String, categorical and enum hashes are unchanged. Anything cached under an old hash will miss once and then be recomputed.

0.4.0 changes the byte stream for String, Categorical and Enum columns. They are now hashed as a 16 byte record for every element followed by the null mask (the old stream was the bytes of each string followed by a separator), so hashes for those dtypes differ from the ones produced by 0.3.x. Struct and Array hashes also differ when they hold strings, categoricals or enums.

0.4.0 also changes the hash of every column that is nothing but nulls, whatever its dtype. It is now hashed as its type and its length (the old stream wrote a zero for every element and then the null mask). Null columns are hashed the same way, so their hash now depends on their length (it used to be 0 for every Null column). Struct and Array hashes differ when a field or a row is entirely null.

0.4.0 also hashes the byte stream with the 64 bit XXH3 where 0.3.x used XXH64. XXH3 is about twice as fast on the 16KB batches the stream is written in. This changes every hash, of every dtype.

A String column hashes the same however polars has laid its strings out in memory: read from a parquet file, sliced, filtered or built in python.

## Supported column types

The following polars Rust datatypes are supported

* Boolean
* UInt8
* UInt16
* UInt32
* UInt64
* Int8
* Int16
* Int32
* Int64
* Int128
* Float32
* Float64
* String
* Binary
* BinaryOffset
* Date
* Datetime
* Duration
* Decimal
* Time
* Array
* Null
* Categorical
* Enum
* Struct

## Unsupported datatypes

### Not planned
Object - Summary stats on objects are useless and these columns rarely show up.  I will probably skip
List Complex nested type implementation, rarely used
DataType::Unknown #  have no idea what could be done with this in use
Null  - Currently implemented but I don't know the use case for this

## Basic implementation

This uses [twox-hash](https://github.com/shepmaster/twox-hash) a very performant hashing library.

Every series is turned into a stream of bytes, described below, and the hash of the series is the 64 bit [XXH3](https://xxhash.com/) hash of that stream with the seed 1234.

For each series I first write out a type identifier (1 byte).

### Numeric, temporal and boolean columns

Next I write out the length of the series (u64).

Then I write out every value, little endian.  Nulls are written as 0, so whatever bytes polars has underneath a null can't change the hash.  Bools are bit packed, 8 to a byte.

Last I write out the nulls.  If there are no nulls this is a single `0` byte.  Otherwise it is a `1` byte followed by the null mask, one bit per element, set when the element is not null, also bit packed.  This is how a null is told apart from a real 0.

Date, Datetime, Duration and Time are hashed as the integers polars stores them as.  Datetime and Duration also write their time unit as one byte straight after the type identifier (`0` nanoseconds, `1` microseconds, `2` milliseconds), because the same integers are a different length of time in each unit.  Datetime then writes its time zone: `0` for none, otherwise `1`, the length of the zone name (u64) and the name, because the same integers are a different instant in each zone.

Int128 values are 16 bytes each.  Decimal is hashed as the Int128 integers polars stores, which are the number scaled by 10 to the power of the scale.  It writes its precision and then its scale, one byte each, straight after the type identifier (the precision is `0` when there isn't one), because the same integers are a different number at a different scale.

### Binary columns

Next I write out the length of the series (u64).

Then for each element I write its length in bytes (u64) and then its bytes.  A binary value can hold any byte, so there is no byte to use as a separator the way strings do.  A null is written as a length of 0 and no bytes.

Last I write out the nulls in the same way as for numeric columns, which is how a null is told apart from an empty value.  BinaryOffset is hashed the same way with its own type identifier.

### String, categorical and enum columns

Next I write out the length of the series (u64).

Then I write out a 16 byte record for every element.

* A string of 12 bytes or fewer is written as its length in bytes (u32), then the string, zero padded to 12 bytes.
* A longer string is written as its length in bytes (u32), its first 4 bytes, then the [XXH3](https://xxhash.com/) 64 bit hash of the whole string (u64).
* A null is written as 16 zero bytes.

Last I write out the nulls, the same way as for numeric columns.  This is how a null is told apart from an empty string.

The record is the 16 byte view polars already keeps for every string, with the place a long string is stored swapped for a hash of the string.  A run of short strings with no nulls is hashed straight out of the memory polars keeps them in.  When many elements share one copy of a long string, which is how polars reads a parquet dictionary page, the string is hashed once.

Categoricals and enums write the record of the string each element stands for, so the hash doesn't depend on the order of the categories.  They have their own type identifier, so a categorical doesn't hash the same as a String column with the same values.

### Columns of nothing but nulls

A series with at least one element, all of them null, is written as its type identifier, the length of the series (u64) and a single `2` byte.  There are no values and no null mask.  The `2` is where the values would start, and it takes the place of the `0` or `1` that comes before a null mask.  The time unit and time zone of a Datetime, the time unit of a Duration and the precision and scale of a Decimal are still written after the type identifier.

polars keeps the number of nulls in a series, so finding out that a series is entirely null costs nothing, and hashing one takes the same time whatever its length.

A Null column is always entirely null, so this is how it is hashed.  A series with no elements has no nulls and is hashed like any other series without them.

### Structs and arrays

Structs and arrays are hashed recursively.  Each field of a struct, or each row of an array, is hashed as its own series with its own dtype, so an array of Datetime keeps its unit and time zone.  Each of those hashes is written out followed by its position (u64).

All of this is then hashed.

## Dev, build, and packaging instrucitons

This is based very directly on Marco Gorelli's [Polars Plugin Tutorial](https://marcogorelli.github.io/polars-plugins-tutorial/)

To release a new version, run the [Bump release](https://github.com/paddymul/pl_series_hash/actions/workflows/release.yml) workflow from main and pick `patch`, `minor` or `major`.  Merge whatever should be in the release to main first.

The workflow takes the latest `x.y.z` tag, works out the next version, sets it in `Cargo.toml` and `Cargo.lock`, commits that to main as `bumping to x.y.z`, and tags the commit.  It then starts `publish_to_pypi.yml` on the tag, which builds the wheels and uploads them to PyPI, and creates the GitHub release with generated notes.  The release can be edited afterwards to change its title or notes.

The PyPI package takes its version from `Cargo.toml`, so a tag has to point at a commit that already has that version in it.  Tags are written without `v` or other artifacts, so `0.2.1` not `v0.2.1`.

If a run fails after the tag was pushed, run the workflow again.  A latest tag with no GitHub release is finished instead of bumped again.

## Further research


Articles pulled from the polars codebase
https://www.cockroachlabs.com/blog/vectorized-hash-joiner/
http://myeyesareblind.com/2017/02/06/Combine-hash-values/

If you want elementwise hashing take a look at [polars-hash](https://github.com/ion-elgreco/polars-hash) It is a much more mature plugin that allows you to choose different hashing algorithms.


