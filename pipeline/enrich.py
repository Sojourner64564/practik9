"""Обогащение: жанры фильмов и агрегаты по пользователям/фильмам."""
import pandas as pd


def enrich(ratings: pd.DataFrame, items: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    """Left join с каталогом фильмов + признаки. Число строк сохраняется (проверяется)."""
    cat = items[["item_id", "genres"]].drop_duplicates("item_id")
    df = ratings.merge(cat, on="item_id", how="left")
    unmatched = int(df["genres"].isna().sum())
    df["genres"] = df["genres"].fillna("unknown")
    df["primary_genre"] = df["genres"].str.split("|").str[0]
    df["n_genres"] = df["genres"].str.count(r"\|") + 1
    g_user, g_item = df.groupby("user_id")["rating"], df.groupby("item_id")["rating"]
    df["user_avg_rating"] = g_user.transform("mean").round(4)
    df["user_n_ratings"] = g_user.transform("count")
    df["item_avg_rating"] = g_item.transform("mean").round(4)
    df["item_n_ratings"] = g_item.transform("count")
    df["is_positive"] = (df["rating"] >= 4).astype(int)
    df["rated_at"] = pd.to_datetime(df["timestamp"], unit="s", utc=True).dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    if len(df) != len(ratings):
        raise ValueError(f"Обогащение изменило число строк: {len(ratings)} -> {len(df)}")
    info = {
        "unmatched_items": unmatched,
        "n_users": int(df["user_id"].nunique()),
        "n_items": int(df["item_id"].nunique()),
    }
    return df, info
