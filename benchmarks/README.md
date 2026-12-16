# Benchmarks

Two scripts. `bench.py` times `hash_xx` with the build of `pl_series_hash` that is installed. `history.py` builds the plugin at several commits and runs `bench.py` against each, so you can see what each change did.

## Timing the build you have

```
make install
.venv/bin/python benchmarks/bench.py
.venv/bin/python benchmarks/bench.py --filter String
.venv/bin/python benchmarks/bench.py --filter "all null" --filter frame
.venv/bin/python benchmarks/bench.py --exclude Binary
.venv/bin/python benchmarks/bench.py --scale 0.01
.venv/bin/python benchmarks/bench.py --list
```

Use a release build (`make install`). The debug build is many times slower.

Every case is one frame, and the time is `df.select(hash_xx(pl.all()))` on the in-memory engine: the best of at least three runs, repeated for 0.3 seconds. Most frames have one column of 5M rows, so the time is one thread hashing one column. The cases in the `frame` group have many columns, which polars hashes in parallel.

The groups:

| group | what is in it |
|---|---|
| numeric | every integer and float dtype, Int128 and Decimal, without nulls |
| numeric with nulls | 0.1% to 90% nulls at random places, and nulls in one block |
| layout | many chunks, a slice with a bit offset into the null mask, and 1000 row columns (the cost of a call) |
| temporal | Date, Datetime with and without a zone, Duration, Time |
| boolean | 20M rows, with and without nulls |
| all null | a column of nothing but nulls for every kind of dtype, and two that are all null but one row |
| string | 8 to 200 byte strings, few and many distinct values, nulls, and columns read back from parquet |
| categorical | Categorical and Enum with 100 and 100,000 categories |
| binary | 8 and 40 byte values |
| nested | Struct and Array |
| frame | 16 Int64 columns, 20 columns of mixed dtypes, 500 short columns, 20 columns half of them all null |

## Adding a case

A case is one line in `bench.py`: a group, a name, and a function from a row count to a Series or a DataFrame.

```python
add("string", "String 8 bytes, 50% nulls", lambda n: with_nulls(strings(n, 8), 500))
```

`numbers`, `strings`, `with_nulls`, `all_null`, `chunked` and `through_parquet` build the data. It all comes from one generator (`rand`, a splitmix64 of the row number), so a case has the same values in every process and on every polars version. Pass `rows=` for a case that should not have 5M rows.

## Comparing commits

```
.venv/bin/python benchmarks/history.py --range "2a61dc9^..main"
.venv/bin/python benchmarks/history.py --range "2a61dc9^..main" "#32 xxh3=origin/perf/xxh3-outer-hash"
.venv/bin/python benchmarks/history.py before=main after=HEAD --filter String
.venv/bin/python benchmarks/history.py --report benchmarks/.cache/results.json
```

`--range` takes the first parent commits of a git range, oldest first. On main that is one commit per merged pull request, whether it was merged or squashed. Other builds are named as `label=revision`, which is how to put an open pull request or your working branch next to main. Uncommitted changes are not built: commit them first.

Each commit is built once, from a clean export of its source, into `benchmarks/.cache/builds/<commit>/`. Later runs reuse the builds, so adding a case and running again costs only the run. Every build is run with the same Python and the same polars, the ones `history.py` itself is run with, so the plugin is the only thing that differs.

The builds are run in rounds, forwards and then backwards, and a case's time is the best of its rounds. A laptop's speed drifts over minutes by more than many of the differences being measured, and this keeps the drift out of the comparison. The report says how much the same build differs between rounds. A commit that doesn't touch the Rust source is still built and run, and is marked in the report: whatever it shows is noise.

The report has the speedup over the first build by group, the time of every case with every build, and for each build the cases that moved by 10% or more since the one before. It also counts the cases whose hash changed.

A build older than a dtype can't hash it. Some of them give an error, which the report shows as `error`. Others abort the Python process, which `history.py` restarts, and the report shows `crash`. Leave those dtypes out of a long range with `--exclude`:

```
.venv/bin/python benchmarks/history.py --range "2a61dc9^..main" --exclude Int128 --exclude Decimal --exclude Binary
```

The first build compiles polars, which takes a few minutes. `--target-dir target` shares the repository's cargo target directory and skips most of that.
