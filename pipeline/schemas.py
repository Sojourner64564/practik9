"""Контракты данных (pandera) и карантин битых строк."""
from datetime import datetime
from pathlib import Path

import pandas as pd
import pandera as pa
from pandera import Check, Column, DataFrameSchema

from pipeline.observability import EmptyResultError

RATINGS_SCHEMA = DataFrameSchema(
    {
        "user_id": Column(int, Check.ge(0)),
        "item_id": Column(int, Check.ge(0)),
        "rating": Column(float, Check.in_range(1.0, 5.0)),
        "timestamp": Column(int, Check.gt(0)),
    },
    strict=False,
)


def validate_and_quarantine(df: pd.DataFrame, quarantine_dir="/tmp/quarantine"):
    """Возвращает чистый датафрейм.

    * пустой вход                      -> EmptyResultError (пайплайн падает)
    * неверный тип колонки/нет колонки -> SchemaErrors (пайплайн падает)
    * значения вне диапазона и т.п.    -> строки в карантин, остальное продолжает путь
    """
    if df.empty:
        raise EmptyResultError("Пустой датафрейм: нечего обрабатывать")

    try:
        RATINGS_SCHEMA.validate(df, lazy=True)
        return df
    except pa.errors.SchemaErrors as exc:
        fc = exc.failure_cases
        # ошибки уровня всей колонки (тип, отсутствие) - индекса строки нет
        if fc["index"].isna().any():
            raise
        bad_idx = pd.Index(fc["index"].unique())

    bad = df.loc[bad_idx]
    qdir = Path(quarantine_dir)
    qdir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    bad.to_csv(qdir / f"ratings_bad_{stamp}.csv", index=False)

    clean = df.drop(index=bad_idx)
    if clean.empty:
        raise EmptyResultError("После карантина не осталось валидных строк")
    return clean
