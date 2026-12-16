# Benchmarks

Two scripts. `bench.py` times `hash_xx` with the build of `pl_series_hash` that is installed. `history.py` builds the plugin at several commits and runs `bench.py` against each, so you can see what each change did. Both can put another way of hashing, or polars' own statistics, next to it.

## Timing the build you have

```
make install
.venv/bin/python benchmarks/bench.py
.venv/bin/python benchmarks/bench.py --filter String
.venv/bin/python benchmarks/bench.py --filter "all null" --filter frame
.venv/bin/python benchmarks/bench.py --exclude Binary
.venv/bin/python benchmarks/bench.py --case Int64 --case "String 8 bytes"
.venv/bin/python benchmarks/bench.py --scale 0.01
.venv/bin/python benchmarks/bench.py --bytes 1e7
.venv/bin/python benchmarks/bench.py --list
```

`--filter` and `--exclude` match part of a group or a name, `--case` a whole name.

`--scale` multiplies the row counts. `--bytes` sets the size of the data instead: every frame gets as many rows as make it about that many bytes (by polars' `estimated_size`), up to `--max-rows`, a billion unless you say otherwise. With `--bytes 1e9` an Int64 column has 125M rows and an Int8 column a billion, and a Boolean column stops at the billion rows, which is 125 MB. Columns of more than 8M rows are made a block at a time, with the values they would have had in one piece.

Making a gigabyte column takes far longer than hashing it. `--data-cache DIR` writes each frame to a file in that directory the first time and reads it back from there after that, in every run, so the builds being compared hash the same bytes laid out the same way. `history.py` does this by itself when it is given `--bytes`, in `benchmarks/.cache/data`. The files are named for the case, the row count and the polars version: delete the directory after changing how a case makes its data.

The output has the time and the throughput in GB/s, which is the size of the frame over the time.

Use a release build (`make install`). The debug build is many times slower.

No case is more than 200 MB: the throughput is the same at a gigabyte, and a run takes much longer. Every case is one frame, and the time is `df.select(hash_xx(pl.all()))` on the in-memory engine: the best of at least three runs, repeated for 0.3 seconds. Most frames have one column of 5M rows, so the time is one thread hashing one column. The cases in the `frame` group have many columns, which polars hashes in parallel.

The groups:

| group | what is in it |
|---|---|
| numeric | every integer and float dtype, Int128 and Decimal, without nulls, and an Int64 column of 100 distinct values |
| numeric with nulls | 0.1% to 90% nulls at random places, and nulls in one block |
| layout | many chunks, a slice with a bit offset into the null mask, and 1000 row columns (the cost of a call) |
| temporal | Date, Datetime with and without a zone, Duration, Time |
| boolean | 20M rows, with and without nulls |
| all null | a column of nothing but nulls for every kind of dtype, and two that are all null but one row |
| string | 8 to 200 byte strings, few and many distinct values, nulls, and columns read back from parquet |
| categorical | Categorical and Enum with 100 and 100,000 categories |
| binary | 8 and 40 byte values |
| nested | Struct and Array |
| frame | 200 MB of Int64 as 1 to 64 columns, 16 columns of other dtypes, 20 columns of mixed dtypes, 500 short columns, 20 columns half of them all null |

## The pyarrow hash

`pa_hash.py` is another way to hash a column: pyarrow buffers fed to xxhash through numpy, [from this gist](https://gist.github.com/paddymul/652ce463767ba387f322ee5d154d4eaa). `bench.py --impl pyarrow` times it on the same cases, given the frame already converted to arrow. `--impl to_arrow+pyarrow` includes the conversion, which is what it costs starting from a polars frame. It hashes the columns of a frame one after another, and it can't hash Int128, Null, Struct or Array columns, which show as `error`. It needs `pyarrow`, `numpy` and `xxhash` installed.

`history.py --pyarrow` adds both as columns after the builds.

## Polars' own statistics

A hash of a column is mostly useful as a key for things worked out from the column, so `bench.py` can also time those over the same frames: `--impl mean` times `df.select(pl.all().mean())`, and likewise for `null_count`, `min`, `max`, `sum`, `std`, `median`, `quantile`, `is_sorted`, `n_unique`, `approx_n_unique`, `mode` and `value_counts` (the ten most frequent values). `--impl describe` times `df.describe()`. `--list-stats` lists them, and they are the `STATS` dictionary in `bench.py`, one line each.

```
.venv/bin/python benchmarks/bench.py --impl mode --filter numeric
.venv/bin/python benchmarks/history.py now=main --stats
.venv/bin/python benchmarks/history.py now=main --stats mean,mode,describe --filter frame
```

`history.py --stats` adds a column for each after the builds, which is a long run: every case with all fourteen took 15 minutes a round here. Name the statistics you want, or narrow the cases with `--filter`, for a quicker one. The report then gets a table of how many times as long each takes as `hash_xx` with the last build. Where polars doesn't have a statistic for a dtype (the mean of a string, the sum of a date) the case shows `-`, and a frame shows `-` when any of its columns does.

The statistics that count values (`n_unique`, `mode`, `value_counts`) depend on how many distinct values there are far more than a hash does. The generated numbers are all different, which is the slowest case for them: `Int64, 100 distinct` and the 100 distinct string and categorical cases are the other end.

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
