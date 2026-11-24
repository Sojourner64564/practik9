import pandas as pd
import pytest

from pipeline.config import load_config
from pipeline.data import generate_synthetic, inject_fault, train_test_split
from pipeline.load import flatten_metrics
from pipeline.models import ALSRecommender, ContentBasedRecommender, SVDRecommender
from pipeline.schemas import validate_and_quarantine
from recsys import run


@pytest.fixture(scope="module")
def data():
    return generate_synthetic(10, 20, 0.6, 42)


def test_synthetic_shape_and_ranges(data):
    ratings, items = data
    assert ratings["user_id"].nunique() == 10 and len(items) == 20
    assert ratings["rating"].between(1, 5).all()
    assert not ratings.duplicated(["user_id", "item_id"]).any()


def test_split_keeps_train_for_each_user(data):
    ratings, _ = data
    train, test = train_test_split(ratings, 0.25, 1)
    assert set(train["user_id"]) == set(ratings["user_id"])
    assert len(train) + len(test) == len(ratings)


@pytest.mark.parametrize("cls", [SVDRecommender, ALSRecommender, ContentBasedRecommender])
def test_models_recommend_unseen(cls, data):
    ratings, items = data
    train, _ = train_test_split(ratings)
    model = cls().fit(train, items)
    seen = set(train[train.user_id == 0].item_id)
    recs = model.recommend(0, 5)
    assert len(recs) == 5 and not set(recs) & seen
    assert len(model.recommend(999, 3)) == 3  # cold start -> популярные


def test_full_run_returns_all_metrics(data):
    metrics = run(*data, load_config())
    assert set(metrics) == {"svd", "als", "content"}
    assert set(metrics["svd"]) == {"precision", "recall", "ndcg"}
    assert all(0 <= v <= 1 for m in metrics.values() for d in m.values() for v in d.values())


def test_quarantine_out_of_range(data, tmp_path):
    ratings, _ = data
    bad = inject_fault(ratings, "bad_range")
    clean = validate_and_quarantine(bad, tmp_path)
    assert len(clean) == len(ratings) - 3
    files = list(tmp_path.glob("ratings_bad_*.csv"))
    assert len(files) == 1 and len(pd.read_csv(files[0])) == 3


def test_bad_types_fail(data, tmp_path):
    with pytest.raises(Exception):
        validate_and_quarantine(inject_fault(data[0], "bad_types"), tmp_path)


def test_empty_fails(data, tmp_path):
    with pytest.raises(ValueError):
        validate_and_quarantine(inject_fault(data[0], "empty"), tmp_path)


def test_flatten_metrics():
    rows = flatten_metrics({"svd": {"ndcg": {"3": 0.5, "5": 0.6}}}, "2024-01-01")
    assert rows == [("2024-01-01", "svd", "ndcg", 3, 0.5), ("2024-01-01", "svd", "ndcg", 5, 0.6)]
