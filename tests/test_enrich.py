import pandas as pd

from pipeline.data import generate_synthetic
from pipeline.enrich import enrich


def test_enrich_keeps_rows_and_adds_features():
    ratings, items = generate_synthetic(10, 20, 0.6, 42)
    out, info = enrich(ratings, items)
    assert len(out) == len(ratings)
    for col in ("genres", "primary_genre", "user_avg_rating", "item_n_ratings", "is_positive", "rated_at"):
        assert col in out.columns
    assert info["unmatched_items"] == 0
    assert (out["is_positive"] == (out["rating"] >= 4)).all()


def test_enrich_unknown_items_are_counted():
    ratings = pd.DataFrame({"user_id": [0, 0], "item_id": [1, 99], "rating": [5.0, 3.0], "timestamp": [1_700_000_000] * 2})
    items = pd.DataFrame({"item_id": [1], "genres": ["drama|comedy"]})
    out, info = enrich(ratings, items)
    assert info["unmatched_items"] == 1
    assert out.loc[out.item_id == 99, "genres"].iloc[0] == "unknown"
    assert out.loc[out.item_id == 1, "primary_genre"].iloc[0] == "drama"
