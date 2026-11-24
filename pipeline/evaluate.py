"""Метрики ранжирования и оценка моделей."""
import math

import pandas as pd


def precision_at_k(recommended, relevant, k):
    if k <= 0:
        return 0.0
    return len(set(recommended[:k]) & set(relevant)) / k


def recall_at_k(recommended, relevant, k):
    if not relevant:
        return 0.0
    return len(set(recommended[:k]) & set(relevant)) / len(relevant)


def ndcg_at_k(recommended, relevant, k):
    rel = set(relevant)
    if not rel:
        return 0.0
    dcg = sum(1.0 / math.log2(i + 2) for i, it in enumerate(recommended[:k]) if it in rel)
    idcg = sum(1.0 / math.log2(i + 2) for i in range(min(len(rel), k)))
    return dcg / idcg


def evaluate_model(model, test: pd.DataFrame, ks=(3, 5, 10), threshold=4.0) -> dict:
    """Усредняет метрики по пользователям, у которых в test есть релевантные фильмы."""
    relevant = test[test["rating"] >= threshold].groupby("user_id")["item_id"].apply(list)
    result = {m: {str(k): 0.0 for k in ks} for m in ("precision", "recall", "ndcg")}
    if relevant.empty:
        return result
    kmax = max(ks)
    for user, rel in relevant.items():
        rec = model.recommend(user, kmax)
        for k in ks:
            result["precision"][str(k)] += precision_at_k(rec, rel, k)
            result["recall"][str(k)] += recall_at_k(rec, rel, k)
            result["ndcg"][str(k)] += ndcg_at_k(rec, rel, k)
    n = len(relevant)
    return {m: {k: round(v / n, 6) for k, v in d.items()} for m, d in result.items()}
