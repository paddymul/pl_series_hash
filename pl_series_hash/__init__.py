from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
from polars.plugins import register_plugin_function

from pl_series_hash._internal import __version__ as __version__

if TYPE_CHECKING:
    from pl_series_hash.typing import IntoExprColumn

LIB = Path(__file__).parent


def hash_xx(expr: IntoExprColumn) -> pl.Expr:
    return register_plugin_function(
        args=[expr],
        plugin_path=LIB,
        function_name="hash_series",
        is_elementwise=False,
        returns_scalar=True
    )


# engine="in-memory" and the engine affinity setting both arrived in polars 1.25.
# Before that collect() used the in-memory engine unless it was asked to stream.
_CAN_CHOOSE_ENGINE = hasattr(pl.Config, "set_engine_affinity")


def hash_frame(df: pl.DataFrame | pl.LazyFrame) -> dict[str, int]:
    """The hash of every column of a frame, by column name.

    The columns are hashed on the in-memory engine, which works on them in
    parallel. The streaming engine hashes them one after another, and it is
    what ``LazyFrame.collect()`` uses unless told otherwise in polars 2.
    """
    query = df.lazy().select(hash_xx(pl.all()))
    if _CAN_CHOOSE_ENGINE:
        # polars 1.x lets a streaming engine affinity override the engine
        # asked for here, so the affinity is set as well while this runs
        with pl.Config() as cfg:
            cfg.set_engine_affinity("in-memory")
            hashes = query.collect(engine="in-memory")
    else:
        hashes = query.collect()
    if hashes.width == 0:
        return {}
    return hashes.row(0, named=True)

@pl.api.register_expr_namespace("pl_series_hash")
class SeriesHash:
    def __init__(self, expr: pl.Expr):
        self._expr = expr


    def hash_xx(self) -> pl.Expr:
        return register_plugin_function(
    args=[self._expr],
    plugin_path=LIB,
    function_name="hash_series",
    is_elementwise=False,
    returns_scalar=True
    )

    def crash(self) -> pl.Expr:
        return register_plugin_function(
    args=[self._expr],
    plugin_path=LIB,
    function_name="crash_period",
    is_elementwise=False,
    returns_scalar=True
    )


def crash(expr: IntoExprColumn) -> pl.Expr:
    return register_plugin_function(
        args=[expr],
        plugin_path=LIB,
        function_name="crash_period",
        is_elementwise=False,
        returns_scalar=True
    )

    




# @pl.api.register_expr_namespace("dist_arr")
# class DistancePairWiseArray:
#     def __init__(self, expr: pl.Expr):
#         self._expr = expr

    # def euclidean(self, other: IntoExpr) -> pl.Expr:
    #     """Returns euclidean distance between two vectors"""
    #     return register_plugin_function(
    #         plugin_path=Path(__file__).parent,
    #         args=[self._expr, other],
    #         function_name="euclidean_arr",
    #         is_elementwise=True,
    #     )


