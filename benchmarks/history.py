"""Builds pl_series_hash at several commits and runs bench.py against each build.

    .venv/bin/python benchmarks/history.py --range 2a61dc9^..main
    .venv/bin/python benchmarks/history.py --range 2a61dc9^..main "#32 xxh3=origin/perf/xxh3-outer-hash"
    .venv/bin/python benchmarks/history.py old=v0.3.0 new=HEAD --filter String
    .venv/bin/python benchmarks/history.py now=main --stats
    .venv/bin/python benchmarks/history.py --report benchmarks/.cache/results.json

--range takes the first parent commits of a git range, oldest first. On main
that is one commit per merged pull request, whether it was merged or squashed.
More builds can be named as label=revision.

Builds are kept in benchmarks/.cache by commit, so a second run only builds
what is new. The builds are run in rounds, forwards then backwards, and the
time of a case is the best of its rounds: a laptop drifts by more than most of
the differences being measured, and one build after another would put that
drift into the comparison.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import shutil
import statistics
import subprocess
import sys
import zipfile
from dataclasses import asdict, dataclass
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
# what the plugin is built from: a commit that leaves these alone has the same build
RUST_PATHS = ["src", "Cargo.toml", "Cargo.lock", "rust-toolchain.toml"]
CHANGED = 1.10


@dataclass
class Build:
    label: str
    sha: str
    subject: str
    rust: str


def git(*args: str) -> str:
    return subprocess.run(["git", *args], cwd=REPO, check=True, capture_output=True, text=True).stdout.strip()


def label_for(sha: str, subject: str) -> str:
    merged = re.match(r"Merge pull request #(\d+) from [^/]+/(.+)", subject)
    if merged:
        return f"#{merged.group(1)} {merged.group(2)}"
    squashed = re.match(r"(.*) \(#(\d+)\)$", subject)
    if squashed:
        return f"#{squashed.group(2)} {squashed.group(1)}"
    return f"{sha[:7]} {subject}"


def make_build(revision: str, label: str | None = None) -> Build:
    sha = git("rev-parse", f"{revision}^{{commit}}")
    subject = git("log", "-1", "--format=%s", sha)
    rust = " ".join(git("rev-parse", "--verify", "--quiet", f"{sha}:{path}") for path in RUST_PATHS)
    return Build(label or label_for(sha, subject), sha, subject, rust)


def compile_build(build: Build, cache: Path, target_dir: Path) -> Path:
    dest = cache / "builds" / build.sha
    if (dest / "pl_series_hash").exists():
        return dest
    print(f"building {build.label} ({build.sha[:7]})", file=sys.stderr)
    src = cache / "src"
    wheels = cache / "wheels" / build.sha
    for path in [src, wheels]:
        shutil.rmtree(path, ignore_errors=True)
        path.mkdir(parents=True)
    archive = subprocess.run(["git", "archive", build.sha], cwd=REPO, check=True, capture_output=True).stdout
    # -m: the files get the time of the export, not of the commit. cargo goes by
    # the times, and with an old commit's it would reuse the build before this one.
    subprocess.run(["tar", "-x", "-m", "-C", str(src)], input=archive, check=True)
    env = {key: val for key, val in os.environ.items() if key not in ("CONDA_PREFIX", "VIRTUAL_ENV")}
    env["CARGO_TARGET_DIR"] = str(target_dir)
    cmd = [sys.executable, "-m", "maturin", "build", "--release", "--interpreter", sys.executable, "--out", str(wheels)]
    done = subprocess.run(cmd, cwd=src, env=env, capture_output=True, text=True)
    if done.returncode != 0:
        sys.exit(f"the build of {build.label} failed:\n{done.stdout[-2000:]}\n{done.stderr[-4000:]}")
    (wheel,) = wheels.glob("*.whl")
    partial = dest.with_name(dest.name + ".partial")
    shutil.rmtree(partial, ignore_errors=True)
    with zipfile.ZipFile(wheel) as zipped:
        zipped.extractall(partial)
    partial.rename(dest)
    return dest


def warn_about_twins(builds: list[Build], dirs: dict[str, Path]) -> None:
    """Two commits with different Rust should not give the same library. If they
    do, either the change was to comments alone or cargo reused a stale build."""
    seen: dict[str, Build] = {}
    for build in builds:
        (lib,) = [path for path in (dirs[build.label] / "pl_series_hash").iterdir() if path.suffix in (".so", ".pyd", ".dll")]
        twin = seen.setdefault(hashlib.sha256(lib.read_bytes()).hexdigest(), build)
        if twin.rust != build.rust:
            print(f"warning: {build.label} and {twin.label} differ in their Rust source and compiled to the same library", file=sys.stderr)


# the columns --pyarrow adds: not builds, but bench.py's other implementations
PYARROW = ["pyarrow", "to_arrow+pyarrow"]


def run_bench(build_dir: Path, out: Path, bench_args: list[str]) -> dict:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(build_dir)
    out.unlink(missing_ok=True)
    cmd = [sys.executable, str(HERE / "bench.py"), "--json", str(out), "--resume", *bench_args]
    # bench.py dies when a build aborts on a dtype it can't hash. It has marked
    # that case as a crash in the file by then, and the next run carries on after it.
    for _ in range(100):
        done = subprocess.run(cmd, env=env, capture_output=True, text=True)
        if done.returncode == 0:
            break
        if not out.exists():
            sys.exit(f"bench.py failed with the build in {build_dir}:\n{done.stderr[-3000:]}")
    else:
        sys.exit(f"bench.py kept failing with the build in {build_dir}:\n{done.stderr[-3000:]}")
    run = json.loads(out.read_text())
    if Path(run["meta"]["plugin"]).parent != build_dir:
        sys.exit(f"bench.py imported {run['meta']['plugin']}, not the build in {build_dir}")
    return run


# report


def fmt(ms: float) -> str:
    return f"{ms:.3g}" if ms < 1000 else f"{ms:.0f}"


def times(ratio: float) -> str:
    return f"{ratio:.2f}x" if ratio < 10 else f"{ratio:.0f}x"


def geomean(vals: list[float]) -> float:
    return math.exp(sum(math.log(val) for val in vals) / len(vals))


def table(header: list[str], rows: list[list[str]]) -> list[str]:
    lines = ["| " + " | ".join(header) + " |", "|" + "|".join(["---"] + ["---:"] * (len(header) - 1)) + "|"]
    return lines + ["| " + " | ".join(row) + " |" for row in rows]


def report(results: dict) -> str:
    builds = [Build(**build) for build in results["builds"]]
    labels = [build.label for build in builds]
    short = [label.split(" ")[0] for label in labels]
    if len(set(short)) < len(short):
        short = labels
    rounds: dict[str, list[dict]] = results["runs"]
    cases: dict[str, dict] = {}
    for label in labels:
        for run in rounds[label]:
            for name, res in run["cases"].items():
                if name not in cases or res["status"] == "ok":
                    cases[name] = res

    # the best time of each case with each build, None where the build can't hash it
    best: dict[str, dict[str, float | None]] = {}
    spread: list[float] = []
    for name in cases:
        best[name] = {}
        for label in labels:
            took = [run["cases"][name]["ms"] for run in rounds[label] if run["cases"].get(name, {}).get("status") == "ok"]
            best[name][label] = min(took) if took else None
            if len(took) > 1:
                spread.append(max(took) / min(took))

    def cell(name: str, label: str) -> str:
        took = best[name][label]
        if took is not None:
            return fmt(took)
        statuses = {run["cases"].get(name, {}).get("status", "not run") for run in rounds[label]}
        return next((status for status in ["crash", "error"] if status in statuses), "-")

    meta = rounds[labels[0]][0]["meta"]
    n_rounds = len(rounds[labels[0]])
    out = ["# hash_xx by commit", ""]
    out.append(
        f"polars {meta['polars']}, Python {meta['python']}, {meta['machine']}, {meta['threads']} polars threads, "
        + (f"every frame about {meta['bytes'] / 1e9:g} GB" if meta.get("bytes") else f"row counts times {meta['scale']:g}")
        + f". Times are milliseconds, the best of {n_rounds} rounds."
    )
    if spread:
        ordered = sorted(spread)
        out.append(
            f"Between rounds the same build and case differ by {(statistics.median(ordered) - 1) * 100:.0f}% at the median "
            f"and {(ordered[int(len(ordered) * 0.95)] - 1) * 100:.0f}% at the 95th percentile."
        )
    out += ["", "## Columns", ""]
    for i, build in enumerate(builds):
        same = i > 0 and build.rust == builds[i - 1].rust
        out.append(f"* `{short[i]}` {build.sha[:7]} {build.subject}".replace("  ", " ") + (" (builds from the same Rust as the one before)" if same else ""))

    groups: dict[str, list[str]] = {}
    for name, res in cases.items():
        groups.setdefault(res["group"], []).append(name)

    # the columns that are builds, and the ones that are something else timed on the same frames
    real = [i for i, build in enumerate(builds) if build.sha]
    others = [i for i, build in enumerate(builds) if not build.sha]

    out += ["", f"## Speedup over {short[0]} by group", ""]
    out.append("Geometric mean over the cases every build can hash. The number of cases is in brackets.")
    out.append("")
    rows = []
    for group, names in groups.items():
        common = [name for name in names if all(best[name][labels[i]] is not None for i in real)]
        if not common:
            continue
        row = [f"{group} ({len(common)})"]
        for i in real:
            row.append(times(geomean([best[name][labels[0]] / best[name][labels[i]] for name in common])))  # type: ignore[operator]
        rows.append(row)
    out += table(["group", *[short[i] for i in real]], rows)

    if others:
        last = labels[real[-1]]
        out += ["", f"## Next to hash_xx at {short[real[-1]]}", ""]
        out.append(f"How many times as long each of the others takes as hash_xx at {short[real[-1]]} on the same frame. Below 1 it is quicker than the hash.")
        out.append("")
        rows = []
        for group, names in groups.items():
            for name in names:
                base = best[name][last]
                if base is None:
                    continue
                row = [f"{name} ({fmt(base)} ms)"]
                for i in others:
                    other = best[name][labels[i]]
                    row.append("-" if other is None else f"{other / base:.2g}" if other / base < 100 else f"{other / base:,.0f}")
                rows.append(row)
        out += table(["case (hash_xx)", *[short[i] for i in others]], rows)

    out += ["", "## Every case", "", "The last column is the first build that can hash the case over the last one.", ""]
    rows = []
    for group, names in groups.items():
        for name in names:
            # of the builds: the pyarrow columns are not a later version of anything
            took = [best[name][build.label] for build in builds if build.sha and best[name][build.label] is not None]
            overall = times(took[0] / took[-1]) if len(took) > 1 else "-"
            rows.append([f"{name} ({cases[name]['rows']:,} rows)", *[cell(name, label) for label in labels], overall])
    out += table(["case", *short, "speedup"], rows)

    if all("bytes" in res for res in cases.values()):
        out += ["", "## Throughput", "", "GB/s: the size polars gives for the frame over the time. A frame of many columns is hashed on many threads.", ""]
        rows = []
        for group, names in groups.items():
            for name in names:
                row = [f"{name} ({cases[name]['bytes'] / 1e6:,.0f} MB)"]
                for label in labels:
                    ms = best[name][label]
                    row.append(fmt(cases[name]["bytes"] / 1e6 / ms) if ms is not None else cell(name, label))
                rows.append(row)
        out += table(["case", *short], rows)

    out += ["", "## What each build changed", ""]
    out.append(f"Cases at least {CHANGED:.2f}x faster or slower than with the build before.")
    for i in range(1, len(builds)):
        if not builds[i].sha:
            continue
        prev, cur = labels[i - 1], labels[i]
        out += ["", f"### {cur}", ""]
        if builds[i].rust == builds[i - 1].rust:
            out.append("Builds from the same Rust as the build before, so any difference here is measurement noise.")
            out.append("")
        moved, new, rehashed = [], [], 0
        for name in cases:
            before, after = best[name][prev], best[name][cur]
            if after is not None and before is None:
                new.append(name)
            if before is None or after is None:
                continue
            if rounds[prev][0]["cases"][name].get("hashes") != rounds[cur][0]["cases"][name].get("hashes"):
                rehashed += 1
            if before / after >= CHANGED or after / before >= CHANGED:
                moved.append((before / after, name, before, after))
        for ratio, name, before, after in sorted(moved, reverse=True):
            out.append(f"* {name}: {fmt(before)} to {fmt(after)} ms ({times(ratio)})")
        if not moved:
            out.append("* nothing moved")
        if new:
            out.append(f"* hashes for the first time: {', '.join(new)}")
        out.append(f"* {rehashed} of {len(cases)} cases have a different hash")
    return "\n".join(out) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("builds", nargs="*", help="label=revision, or a revision")
    parser.add_argument("--range", help="a git range, of which every first parent commit is built")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--pyarrow", action="store_true", help="add the pyarrow hash of pa_hash.py, with and without the conversion to arrow")
    parser.add_argument("--stats", nargs="?", const="all", metavar="NAMES", help="add polars' own statistics over the same frames: all of bench.py --list-stats, or the ones named, separated by commas")
    parser.add_argument("--cache", type=Path, default=HERE / ".cache")
    parser.add_argument("--target-dir", type=Path, help="cargo target directory, default is in the cache")
    parser.add_argument("--out", type=Path, help="write the report here as well as printing it")
    parser.add_argument("--report", type=Path, help="print the report of an earlier run's results.json and stop")
    parser.add_argument("--filter", action="append", default=[], help="passed to bench.py")
    parser.add_argument("--exclude", action="append", default=[], help="passed to bench.py, for dtypes the older builds can't hash")
    parser.add_argument("--case", action="append", default=[], help="passed to bench.py")
    parser.add_argument("--scale", type=float, help="passed to bench.py")
    parser.add_argument("--bytes", type=float, help="passed to bench.py")
    parser.add_argument("--min-seconds", type=float, help="passed to bench.py")
    args = parser.parse_args()

    if args.report:
        text = report(json.loads(args.report.read_text()))
    else:
        builds: list[Build] = []
        if args.range:
            for sha in git("rev-list", "--first-parent", "--reverse", args.range).split():
                builds.append(make_build(sha))
        for spec in args.builds:
            label, _, revision = spec.rpartition("=")
            builds.append(make_build(revision, label or None))
        if len(builds) < 2 and not (builds and (args.pyarrow or args.stats)):
            parser.error("name at least two builds, or one with --pyarrow or --stats")
        if len({build.label for build in builds}) < len(builds):
            parser.error("two builds have the same label")

        bench_args: list[str] = []
        for pattern in args.filter:
            bench_args += ["--filter", pattern]
        for pattern in args.exclude:
            bench_args += ["--exclude", pattern]
        for name in args.case:
            bench_args += ["--case", name]
        if args.scale is not None:
            bench_args += ["--scale", str(args.scale)]
        if args.bytes is not None:
            bench_args += ["--bytes", str(args.bytes)]
        if args.min_seconds is not None:
            bench_args += ["--min-seconds", str(args.min_seconds)]

        if args.bytes is not None:
            # big frames are made once and read back by every build
            bench_args += ["--data-cache", str(args.cache / "data")]

        args.cache.mkdir(parents=True, exist_ok=True)
        dirs = {build.label: compile_build(build, args.cache, args.target_dir or args.cache / "target") for build in builds}
        warn_about_twins(builds, dirs)
        # the columns that aren't builds don't use the plugin, and are run with the last build on the path
        last_dir = dirs[builds[-1].label]
        if args.pyarrow:
            for impl in PYARROW:
                dirs[impl] = last_dir
                builds.append(Build(impl, "", f"pa_hash.py with bench.py --impl {impl}", impl))
        if args.stats:
            known = subprocess.run(
                [sys.executable, str(HERE / "bench.py"), "--list-stats"], env={**os.environ, "PYTHONPATH": str(last_dir)}, capture_output=True, text=True, check=True
            ).stdout.split()
            wanted = known if args.stats == "all" else args.stats.split(",")
            if set(wanted) - set(known):
                parser.error(f"bench.py has no statistic called {sorted(set(wanted) - set(known))}, it has {', '.join(known)}")
            for impl in wanted:
                dirs[impl] = last_dir
                builds.append(Build(impl, "", f"polars' {impl} of every column, with bench.py --impl {impl}", impl))
        results: dict = {"builds": [asdict(build) for build in builds], "runs": {build.label: [] for build in builds}}
        for rnd in range(args.rounds):
            for build in builds if rnd % 2 == 0 else reversed(builds):
                print(f"round {rnd + 1} of {args.rounds}: {build.label}", file=sys.stderr)
                impl_args = ["--impl", build.label] if not build.sha else []
                run = run_bench(dirs[build.label], args.cache / "run.json", bench_args + impl_args)
                results["runs"][build.label].append(run)
                (args.cache / "results.json").write_text(json.dumps(results))
        text = report(results)

    print(text)
    if args.out:
        args.out.write_text(text)


if __name__ == "__main__":
    main()
