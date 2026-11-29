"""Positive-control causal Freqtrade strategy (no lookahead bias expected: has_bias = False)."""
from __future__ import annotations

from pandas import DataFrame

from freqtrade.strategy import IStrategy


class CleanPitStrategy(IStrategy):
    """Strictly causal rolling SMA crossover strategy for Freqtrade lookahead-analysis positive control."""

    INTERFACE_VERSION = 3
    timeframe = "1h"
    can_short = False
    startup_candle_count = 30

    minimal_roi = {"0": 0.05}
    stoploss = -0.05
    trailing_stop = False
    process_only_new_candles = True
    use_exit_signal = True

    def populate_indicators(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        dataframe["sma_fast"] = dataframe["close"].rolling(window=6, min_periods=6).mean()
        dataframe["sma_slow"] = dataframe["close"].rolling(window=24, min_periods=24).mean()
        dataframe["ret_1h"] = dataframe["close"].pct_change(1)
        return dataframe

    def populate_entry_trend(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        dataframe.loc[
            (
                (dataframe["sma_fast"] > dataframe["sma_slow"])
                & (dataframe["sma_fast"].shift(1) <= dataframe["sma_slow"].shift(1))
                & (dataframe["volume"] > 0)
            ),
            "enter_long",
        ] = 1
        return dataframe

    def populate_exit_trend(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        dataframe.loc[
            (
                (dataframe["sma_fast"] < dataframe["sma_slow"])
                & (dataframe["sma_fast"].shift(1) >= dataframe["sma_slow"].shift(1))
            ),
            "exit_long",
        ] = 1
        return dataframe
