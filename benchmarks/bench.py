"""Times hash_xx with whichever build of pl_series_hash is importable.

    .venv/bin/python benchmarks/bench.py                  # every case
    .venv/bin/python benchmarks/bench.py --filter String  # cases with "String" in the name
    .venv/bin/python benchmarks/bench.py --exclude Binary # all but those
    .venv/bin/python benchmarks/bench.py --scale 0.01     # 1% of the rows, to try it out
    .venv/bin/python benchmarks/bench.py --json out.json

Every case is one frame, and what is timed is df.select(hash_xx(pl.all())) on the
in-memory engine. Most frames have a single column, so the time is one thread
hashing one column. The cases in the "frame" group have many columns, which
polars hashes in parallel.

history.py runs this file against a build of each of several commits and
compares them.
"""

from __future__ import annotations

import argparse
import json
import platform
import statistics
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

import polars as pl

import pl_series_hash
from pl_series_hash import hash_xx

N = 5_000_000
SMALL = 10_000


# data: all of it comes from one generator, which gives the same values in
# every process and on every polars version


def rand(n: int, seed: int) -> pl.Series:
    """n pseudo random UInt64 (splitmix64 of the row number)"""
    u64 = pl.UInt64

    def lit(val: int) -> pl.Expr:
        return pl.lit(val, dtype=u64)

    x = (pl.int_range(n, dtype=u64) + lit(seed * 1_000_003 + 1)) * lit(0x9E3779B97F4A7C15)
    x = (x ^ (x // lit(2**30))) * lit(0xBF58476D1CE4E5B9)
    x = (x ^ (x // lit(2**27))) * lit(0x94D049BB133111EB)
    return pl.select((x ^ (x // lit(2**31))).alias("x"))["x"]


def numbers(n: int, dtype, seed: int = 1) -> pl.Series:
    x = rand(n, seed)
    if dtype == pl.UInt64:
        return x
    if dtype == pl.Int64:
        return x.reinterpret(signed=True)
    if dtype in (pl.Float32, pl.Float64):
        return ((x % 2**53).cast(pl.Float64) / 2**53).cast(dtype)
    if dtype == pl.Boolean:
        return x % 2 == 0
    if dtype == pl.Date:
        return (x % 20_000).cast(pl.Int32).cast(dtype)
    if dtype == pl.Time:
        return (x % 86_400_000_000_000).cast(pl.Int64).cast(dtype)
    if dtype in (pl.Datetime, pl.Duration):
        return (x % 2**50).cast(pl.Int64).cast(dtype)
    if dtype == pl.Decimal:
        return (x % 10**12).cast(pl.Int64).cast(dtype)
    bits = {pl.Int8: 7, pl.UInt8: 8, pl.Int16: 15, pl.UInt16: 16, pl.Int32: 31, pl.UInt32: 32}.get(dtype)
    if bits is None:  # Int128
        return x.cast(dtype)
    return (x % 2**bits).cast(dtype)


def strings(n: int, width: int, distinct: int = 10**8, seed: int = 2) -> pl.Series:
    """strings of width bytes (8 or more), drawn from that many distinct values"""
    digits = (rand(n, seed) % distinct).cast(pl.String).str.zfill(8)
    return digits if width == 8 else digits + "x" * (width - 8)


def with_nulls(ser: pl.Series, per_mille: int, seed: int = 3) -> pl.Series:
    """nulls at pseudo random places, per_mille of every 1000 rows"""
    mask = rand(len(ser), seed) % 1000 < per_mille
    return pl.DataFrame({"x": ser, "m": mask}).select(pl.when("m").then(None).otherwise(pl.col("x")).alias("x"))["x"]


def all_null(n: int, dtype) -> pl.Series:
    return pl.select(pl.repeat(None, n, dtype=dtype).alias("x"))["x"]


def chunked(ser: pl.Series, chunks: int) -> pl.Series:
    size = max(len(ser) // chunks, 1)
    return pl.concat([ser.slice(start, size) for start in range(0, len(ser), size)], rechunk=False)


def through_parquet(ser: pl.Series) -> pl.Series:
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "col.parquet"
        ser.to_frame("x").write_parquet(path)
        return pl.read_parquet(path)["x"]


def mixed_frame(n: int) -> pl.DataFrame:
    cols: dict[str, pl.Series] = {}
    for i in range(6):
        cols[f"i64_{i}"] = numbers(n, pl.Int64, seed=10 + i)
    for i in range(4):
        cols[f"f64_{i}"] = numbers(n, pl.Float64, seed=20 + i)
    cols["i64_nulls"] = with_nulls(cols.pop("i64_5"), 100)
    cols["f64_nulls"] = with_nulls(cols.pop("f64_3"), 100)
    cols["i32_0"] = numbers(n, pl.Int32, seed=30)
    cols["i32_1"] = numbers(n, pl.Int32, seed=31)
    cols["bool_0"] = numbers(n, pl.Boolean, seed=32)
    cols["bool_nulls"] = with_nulls(numbers(n, pl.Boolean, seed=33), 100)
    cols["ts_0"] = numbers(n, pl.Datetime("us"), seed=34)
    cols["ts_1"] = numbers(n, pl.Datetime("us"), seed=35)
    cols["id"] = strings(n, 8, seed=36)
    cols["text"] = strings(n, 40, seed=37)
    cols["label"] = strings(n, 8, distinct=100, seed=38)
    cols["category"] = strings(n, 8, distinct=100, seed=39).cast(pl.Categorical)
    return pl.DataFrame(cols)


def wide_frame(n: int, width: int = 500) -> pl.DataFrame:
    makers = [
        lambda seed: numbers(n, pl.Int64, seed),
        lambda seed: numbers(n, pl.Float64, seed),
        lambda seed: with_nulls(numbers(n, pl.Int64, seed), 100),
        lambda seed: strings(n, 8, seed=seed),
        lambda seed: numbers(n, pl.Boolean, seed),
    ]
    return pl.DataFrame({f"c{i}": makers[i % len(makers)](100 + i) for i in range(width)})


# cases


@dataclass(frozen=True)
class Case:
    group: str
    name: str
    rows: int
    make: Callable[..., pl.Series | pl.DataFrame]  # called with the number of rows


CASES: list[Case] = []


def add(group: str, name: str, make: Callable[..., pl.Series | pl.DataFrame], rows: int = N) -> None:
    CASES.append(Case(group, name, rows, make))


def name_of(dtype) -> str:
    name = str(dtype)
    for drop in ["time_unit=", "time_zone=", "precision=", "scale=", "'", ", None"]:
        name = name.replace(drop, "")
    return name


INTS = [pl.Int8, pl.Int16, pl.Int32, pl.Int64, pl.UInt8, pl.UInt16, pl.UInt32, pl.UInt64]
DECIMAL = pl.Decimal(18, 2)
for _dtype in [*INTS, pl.Float32, pl.Float64, pl.Int128, DECIMAL]:
    add("numeric", name_of(_dtype), lambda n, dtype=_dtype: numbers(n, dtype))

for _per_mille in [1, 10, 100, 500, 900]:
    add(
        "numeric with nulls",
        f"Int64, {_per_mille / 10:g}% nulls",
        lambda n, per_mille=_per_mille: with_nulls(numbers(n, pl.Int64), per_mille),
    )
for _dtype, _per_mille in [(pl.Int8, 100), (pl.Int8, 500), (pl.Int32, 100), (pl.Float64, 100), (pl.Int128, 100), (DECIMAL, 100)]:
    add(
        "numeric with nulls",
        f"{name_of(_dtype)}, {_per_mille // 10}% nulls",
        lambda n, dtype=_dtype, per_mille=_per_mille: with_nulls(numbers(n, dtype), per_mille),
    )
add("numeric with nulls", "Int64, first 10% of the rows null", lambda n: pl.concat([all_null(n // 10, pl.Int64), numbers(n - n // 10, pl.Int64)]))

add("layout", "Int64, 1000 chunks", lambda n: chunked(numbers(n, pl.Int64), 1000))
add("layout", "Int64, 10% nulls, 1000 chunks", lambda n: chunked(with_nulls(numbers(n, pl.Int64), 100), 1000))
add("layout", "Int64, 10% nulls, slice starting at row 3", lambda n: with_nulls(numbers(n + 8, pl.Int64), 100).slice(3, n))
add("layout", "String 8 bytes, 1000 chunks", lambda n: chunked(strings(n, 8), 1000))
add("layout", "Int64, 1000 rows", lambda n: numbers(n, pl.Int64), rows=1000)
add("layout", "String 8 bytes, 1000 rows", lambda n: strings(n, 8), rows=1000)

TEMPORAL = [pl.Date, pl.Datetime("us"), pl.Datetime("us", "UTC"), pl.Duration("us"), pl.Time]
for _dtype in TEMPORAL:
    add("temporal", name_of(_dtype), lambda n, dtype=_dtype: numbers(n, dtype))
add("temporal", "Datetime(us), 10% nulls", lambda n: with_nulls(numbers(n, pl.Datetime("us")), 100))

add("boolean", "Boolean", lambda n: numbers(n, pl.Boolean), rows=4 * N)
add("boolean", "Boolean, 10% nulls", lambda n: with_nulls(numbers(n, pl.Boolean), 100), rows=4 * N)

ALL_NULL = [pl.Int8, pl.Int32, pl.Int64, pl.Int128, pl.Float64, DECIMAL, pl.Boolean, pl.Date, pl.Datetime("us"), pl.Duration("us"), pl.Time]
ALL_NULL += [pl.String, pl.Binary, pl.Categorical, pl.Enum(["a", "b"]), pl.Null]
for _dtype in ALL_NULL:
    _name = "Enum" if _dtype == pl.Enum else name_of(_dtype)
    add("all null", f"{_name}, all null", lambda n, dtype=_dtype: all_null(n, dtype))
add("all null", "Int64, all null, 1000 chunks", lambda n: chunked(all_null(n, pl.Int64), 1000))
add("all null", "String, all null, read from parquet", lambda n: through_parquet(all_null(n, pl.String)))
add("all null", "Struct of 4 all null Int64", lambda n: pl.DataFrame({f"f{i}": all_null(n, pl.Int64) for i in range(4)}).to_struct("x"))
# one value keeps these two off the all null path
add("all null", "Int64, all null but the last row", lambda n: pl.concat([all_null(n - 1, pl.Int64), numbers(1, pl.Int64)]))
add("all null", "String, all null but the last row", lambda n: pl.concat([all_null(n - 1, pl.String), strings(1, 8)]))

for _width in [8, 12, 13, 40]:
    add("string", f"String {_width} bytes", lambda n, width=_width: strings(n, width))
add("string", "String 200 bytes", lambda n: strings(n, 200), rows=N // 5)
add("string", "String 0 to 40 bytes", lambda n: pl.DataFrame({"s": strings(n, 40), "k": rand(n, 4) % 41}).select(pl.col("s").str.head(pl.col("k")))["s"])
add("string", "String, all empty", lambda n: pl.select(pl.repeat("", n).alias("x"))["x"])
add("string", "String 8 bytes, 10% nulls", lambda n: with_nulls(strings(n, 8), 100))
add("string", "String 40 bytes, 10% nulls", lambda n: with_nulls(strings(n, 40), 100))
add("string", "String 8 bytes, 100 distinct", lambda n: strings(n, 8, distinct=100))
add("string", "String 60 bytes, 100 distinct", lambda n: strings(n, 60, distinct=100))
add("string", "String 60 bytes, 100 distinct, read from parquet", lambda n: through_parquet(strings(n, 60, distinct=100)))
add("string", "String 40 bytes, read from parquet", lambda n: through_parquet(strings(n, 40)))

add("categorical", "Categorical 8 bytes, 100 distinct", lambda n: strings(n, 8, distinct=100).cast(pl.Categorical))
add("categorical", "Categorical 60 bytes, 100 distinct", lambda n: strings(n, 60, distinct=100).cast(pl.Categorical))
add("categorical", "Categorical 8 bytes, 100,000 distinct", lambda n: strings(n, 8, distinct=100_000).cast(pl.Categorical))
add("categorical", "Categorical 8 bytes, 100 distinct, 10% nulls", lambda n: with_nulls(strings(n, 8, distinct=100), 100).cast(pl.Categorical))
add(
    "categorical",
    "Enum 8 bytes, 100 distinct",
    lambda n: strings(n, 8, distinct=100).cast(pl.Enum([f"{i:08d}" for i in range(100)])),
)

add("binary", "Binary 8 bytes", lambda n: strings(n, 8).cast(pl.Binary))
add("binary", "Binary 40 bytes", lambda n: strings(n, 40).cast(pl.Binary))
add("binary", "Binary 8 bytes, 10% nulls", lambda n: with_nulls(strings(n, 8), 100).cast(pl.Binary))

add("nested", "Struct of 4 Int64", lambda n: pl.DataFrame({f"f{i}": numbers(n, pl.Int64, seed=i) for i in range(4)}).to_struct("x"))
add(
    "nested",
    "Struct of Int64, Float64 and String 8 bytes",
    lambda n: pl.DataFrame({"a": numbers(n, pl.Int64), "b": numbers(n, pl.Float64), "c": strings(n, 8)}).to_struct("x"),
)
add("nested", "Array(Float64, 4)", lambda n: numbers(n * 4, pl.Float64).reshape((n, 4)), rows=N // 10)
add("nested", "Array(Int64, 16)", lambda n: numbers(n * 16, pl.Int64).reshape((n, 16)), rows=N // 25)

add("frame", "16 Int64 columns", lambda n: pl.DataFrame({f"c{i}": numbers(n, pl.Int64, seed=i) for i in range(16)}))
add("frame", "20 columns of mixed dtypes", mixed_frame, rows=N // 5)
add("frame", "500 columns of 2000 rows", wide_frame, rows=2000)
add(
    "frame",
    "20 columns, half of them all null",
    lambda n: pl.DataFrame(
        {f"c{i}": all_null(n, [pl.Int64, pl.Float64, pl.String][i % 3]) if i % 2 else numbers(n, pl.Int64, seed=i) for i in range(20)}
    ),
    rows=N // 5,
)


# timing


def time_case(case: Case, scale: float, min_seconds: float) -> dict:
    # the cases with few rows are about the cost of a call, so they keep their size
    rows = case.rows if case.rows <= SMALL else max(int(case.rows * scale), 1)
    made = case.make(rows)
    frame = made if isinstance(made, pl.DataFrame) else made.to_frame("x")
    assert frame.height == rows, (case.name, frame.height, rows)
    result: dict = {"group": case.group, "rows": rows, "columns": frame.width}
    expr = hash_xx(pl.all())
    try:
        hashes = frame.select(expr).row(0)
    except pl.exceptions.PolarsError as exc:
        return {**result, "status": "error", "error": str(exc).splitlines()[0][:200]}
    if any(val is None for val in hashes):
        # hash_xx gives null for a dtype it can't hash
        return {**result, "status": "unsupported"}

    times: list[float] = []
    started = time.perf_counter()
    while len(times) < 3 or (time.perf_counter() - started < min_seconds and len(times) < 200):
        before = time.perf_counter()
        frame.select(expr)
        times.append(time.perf_counter() - before)
    return {
        **result,
        "status": "ok",
        "ms": min(times) * 1000,
        "median_ms": statistics.median(times) * 1000,
        "reps": len(times),
        "hashes": [str(val) for val in hashes],
    }


def check_generator() -> None:
    # polars has to wrap on overflow for rand to be splitmix64
    mask = 2**64 - 1
    x = (7 * 1_000_003 + 1 + 5) * 0x9E3779B97F4A7C15 & mask
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & mask
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & mask
    assert rand(6, seed=7)[5] == x ^ (x >> 31), "rand is not splitmix64 on this polars"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--filter", action="append", default=[], help="only cases whose group or name contains this (repeatable)")
    parser.add_argument("--exclude", action="append", default=[], help="leave out cases whose group or name contains this (repeatable)")
    parser.add_argument("--scale", type=float, default=1.0, help="multiply every row count by this")
    parser.add_argument("--min-seconds", type=float, default=0.3, help="repeat each case for at least this long (and 3 times)")
    parser.add_argument("--json", type=Path, help="write the results here, after every case")
    parser.add_argument("--resume", action="store_true", help="skip the cases the --json file already has")
    parser.add_argument("--list", action="store_true", help="list the cases and stop")
    args = parser.parse_args()

    def matches(case: Case, patterns: list[str]) -> bool:
        return any(pattern.lower() in f"{case.group} {case.name}".lower() for pattern in patterns)

    wanted = [case for case in CASES if (not args.filter or matches(case, args.filter)) and not matches(case, args.exclude)]
    if args.list:
        for case in wanted:
            print(f"{case.group:20} {case.name}  ({case.rows:,} rows)")
        return

    check_generator()
    meta = {
        "plugin": str(Path(pl_series_hash.__file__).parent),
        "plugin_version": pl_series_hash.__version__,
        "polars": pl.__version__,
        "python": platform.python_version(),
        "machine": f"{platform.system()} {platform.machine()}",
        "threads": pl.thread_pool_size(),
        "scale": args.scale,
    }
    print(f"pl_series_hash {meta['plugin_version']} from {meta['plugin']}, polars {meta['polars']}", file=sys.stderr)
    results: dict[str, dict] = {}
    if args.resume and args.json and args.json.exists():
        results = json.loads(args.json.read_text())["cases"]

    def save() -> None:
        if args.json:
            args.json.write_text(json.dumps({"meta": meta, "cases": results}, indent=1))

    for case in wanted:
        if case.name in results:
            continue
        # an old build can take the whole process down on a dtype it can't hash.
        # This is what is left in the file when that happens.
        results[case.name] = {"group": case.group, "rows": case.rows, "status": "crash"}
        save()
        res = time_case(case, args.scale, args.min_seconds)
        results[case.name] = res
        took = f"{res['ms']:10.3f} ms" if res["status"] == "ok" else f"{res['status']:>13}"
        print(f"{case.group:20} {case.name:50} {res['rows']:>11,} rows {took}", file=sys.stderr)
    save()


if __name__ == "__main__":
    main()
