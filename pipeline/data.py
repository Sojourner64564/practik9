"""Генерация (симуляция сбора), загрузка и разбиение данных."""
from pathlib import Path

import numpy as np
import pandas as pd

GENRES = ["action", "comedy", "drama", "scifi", "romance", "thriller"]


def generate_synthetic(n_users=10, n_items=20, density=0.6, seed=42):
    """Синтетические рейтинги со скрытой структурой (предпочтения жанров),
    чтобы модели имели что выучить. Возвращает (ratings, items)."""
    rng = np.random.default_rng(seed)
    genre_mat = (rng.random((n_items, len(GENRES))) < 0.3).astype(float)
    for i in range(n_items):  # у каждого фильма минимум один жанр
        if genre_mat[i].sum() == 0:
            genre_mat[i, rng.integers(len(GENRES))] = 1.0
    user_pref = rng.random((n_users, len(GENRES)))

    affinity = user_pref @ genre_mat.T
    affinity = (affinity - affinity.min()) / (affinity.max() - affinity.min())
    ratings_full = np.clip(np.round(1 + 4 * affinity + rng.normal(0, 0.5, affinity.shape)), 1, 5)

    mask = rng.random((n_users, n_items)) < density
    for u in range(n_users):  # минимум 5 оценок на пользователя
        if mask[u].sum() < 5:
            mask[u, rng.choice(n_items, 5, replace=False)] = True

    users, items_idx = np.where(mask)
    ratings = pd.DataFrame({
        "user_id": users.astype(int),
        "item_id": items_idx.astype(int),
        "rating": ratings_full[users, items_idx].astype(float),
        "timestamp": (1_700_000_000 + np.arange(len(users)) * 3600).astype(int),
    })
    items = pd.DataFrame({
        "item_id": np.arange(n_items),
        "genres": ["|".join(g for g, f in zip(GENRES, row) if f) for row in genre_mat],
    })
    return ratings, items


def inject_fault(ratings: pd.DataFrame, mode: str) -> pd.DataFrame:
    """Имитация сбоев источника данных (для проверки устойчивости пайплайна).

    bad_range  - рейтинги вне диапазона 1..5 (уйдут в карантин, пайплайн продолжится)
    bad_types  - строки вместо чисел в rating (задача валидации упадёт)
    empty      - пустой датафрейм (пайплайн должен упасть)
    missing_column - нет колонки rating (ошибка схемы)
    """
    mode = (mode or "none").lower()
    if mode == "none":
        return ratings
    df = ratings.copy()
    if mode == "bad_range":
        df.loc[df.index[:3], "rating"] = [7.5, 9.0, -1.0]
    elif mode == "bad_types":
        df["rating"] = df["rating"].astype(object)
        df.loc[df.index[:2], "rating"] = ["five", "great"]
    elif mode == "empty":
        df = df.iloc[0:0]
    elif mode == "missing_column":
        df = df.drop(columns=["rating"])
    else:
        raise ValueError(f"Неизвестный режим сбоя: {mode}")
    return df


def collect(cfg: dict, fault: str = "none") -> dict:
    """Задача collect_data: сохраняет сырые данные в data_dir/raw."""
    d = cfg["data"]
    raw = Path(d["data_dir"]) / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    ratings, items = generate_synthetic(d["n_users"], d["n_items"], d["density"], d["seed"])
    ratings = inject_fault(ratings, fault)
    ratings.to_csv(raw / "ratings.csv", index=False)
    items.to_csv(raw / "items.csv", index=False)
    return {"ratings": str(raw / "ratings.csv"), "items": str(raw / "items.csv"), "rows": len(ratings)}


def train_test_split(ratings: pd.DataFrame, test_frac=0.25, seed=42):
    """Поюзерное разбиение: в train у каждого пользователя остаётся >= 1 оценка."""
    rng = np.random.default_rng(seed)
    test_idx = []
    for _, grp in ratings.groupby("user_id"):
        n_test = int(round(len(grp) * test_frac))
        n_test = min(max(n_test, 1), len(grp) - 1) if len(grp) > 1 else 0
        if n_test:
            test_idx.extend(rng.choice(grp.index.to_numpy(), n_test, replace=False))
    test = ratings.loc[test_idx]
    return ratings.drop(index=test.index), test
