"""Negative-control Freqtrade strategy with explicit future-data lookahead (expected: has_bias = True)."""
from __future__ import annotations

from pandas import DataFrame

from freqtrade.strategy import IStrategy


class FutureLeakNegativeControlStrategy(IStrategy):
    """
    Known future-data negative control:
    Explicitly uses future close (`close.shift(-3)`) and full-series future scaling
    to verify official `freqtrade lookahead-analysis` reliably reports `has_bias = True`.
    """

    INTERFACE_VERSION = 3
    timeframe = "1h"
    can_short = False
    startup_candle_count = 30

    minimal_roi = {"0": 0.08}
    stoploss = -0.05
    trailing_stop = False
    process_only_new_candles = True
    use_exit_signal = True

    def populate_indicators(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        dataframe["sma_fast"] = dataframe["close"].rolling(window=6, min_periods=6).mean()
        dataframe["sma_slow"] = dataframe["close"].rolling(window=24, min_periods=24).mean()
        # INTENTIONAL LOOKAHEAD LEAK: uses future candles (t+3) and full-series future max
        dataframe["future_ret_3h"] = (dataframe["close"].shift(-3) / dataframe["close"]) - 1.0
        dataframe["full_series_max_ratio"] = dataframe["close"] / dataframe["close"].max()
        return dataframe

    def populate_entry_trend(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        dataframe.loc[
            (
                (dataframe["sma_fast"] > dataframe["sma_slow"])
                & (dataframe["future_ret_3h"] > 0.008)
                & (dataframe["full_series_max_ratio"] < 0.99)
                & (dataframe["volume"] > 0)
            ),
            "enter_long",
        ] = 1
        return dataframe

    def populate_exit_trend(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        dataframe.loc[
            (
                (dataframe["future_ret_3h"] < -0.006)
                | (dataframe["sma_fast"] < dataframe["sma_slow"])
            ),
            "exit_long",
        ] = 1
        return dataframe
