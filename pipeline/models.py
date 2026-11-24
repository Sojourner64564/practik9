"""Рекомендательные модели: SVD, ALS (implicit) и Content-based.
Реализованы на numpy, чтобы не зависеть от компиляции scikit-surprise/implicit."""
import numpy as np
import pandas as pd


class BaseRecommender:
    name = "base"

    def fit(self, train: pd.DataFrame, items: pd.DataFrame | None = None):
        self.user_ids = np.sort(train["user_id"].unique())
        all_items = train["item_id"].unique() if items is None else items["item_id"].unique()
        self.item_ids = np.sort(np.union1d(all_items, train["item_id"].unique()))
        self.u2i = {u: i for i, u in enumerate(self.user_ids)}
        self.i2i = {it: i for i, it in enumerate(self.item_ids)}
        self.R = np.zeros((len(self.user_ids), len(self.item_ids)))
        self.mask = np.zeros_like(self.R, dtype=bool)
        for u, it, r in train[["user_id", "item_id", "rating"]].itertuples(index=False):
            self.R[self.u2i[u], self.i2i[it]] = r
            self.mask[self.u2i[u], self.i2i[it]] = True
        self.items = items
        self.popularity = self.mask.sum(axis=0) + self.R.sum(axis=0) / max(self.R.max(), 1)
        self.scores = self._fit_scores()
        return self

    def _fit_scores(self) -> np.ndarray:
        raise NotImplementedError

    def recommend(self, user_id, k=10):
        """Топ-k ещё не просмотренных фильмов; для неизвестного юзера - популярные."""
        if user_id in self.u2i:
            u = self.u2i[user_id]
            s = self.scores[u].astype(float).copy()
            s[self.mask[u]] = -np.inf
        else:
            s = self.popularity.astype(float).copy()
        order = np.argsort(-s, kind="stable")[:k]
        return [int(self.item_ids[i]) for i in order if np.isfinite(s[i])]


class SVDRecommender(BaseRecommender):
    """Усечённое SVD центрированной по пользователям матрицы."""
    name = "svd"

    def __init__(self, n_factors=4):
        self.n_factors = n_factors

    def _fit_scores(self):
        counts = np.maximum(self.mask.sum(axis=1, keepdims=True), 1)
        self.user_mean = self.R.sum(axis=1, keepdims=True) / counts
        centered = np.where(self.mask, self.R - self.user_mean, 0.0)
        U, S, Vt = np.linalg.svd(centered, full_matrices=False)
        f = min(self.n_factors, len(S))
        return (U[:, :f] * S[:f]) @ Vt[:f] + self.user_mean


class ALSRecommender(BaseRecommender):
    """Implicit ALS (Hu, Koren, Volinsky): p = рейтинг >= 4, confidence = 1 + alpha * r."""
    name = "als"

    def __init__(self, n_factors=4, iterations=15, reg=0.1, alpha=10.0, seed=0):
        self.f, self.iters, self.reg, self.alpha, self.seed = n_factors, iterations, reg, alpha, seed

    @staticmethod
    def _solve(fixed, C, P, reg):
        n, f = C.shape[0], fixed.shape[1]
        FtF = fixed.T @ fixed
        out = np.zeros((n, f))
        for i in range(n):
            ci = C[i]
            A = FtF + (fixed.T * (ci - 1)) @ fixed + reg * np.eye(f)
            b = fixed.T @ (ci * P[i])
            out[i] = np.linalg.solve(A, b)
        return out

    def _fit_scores(self):
        rng = np.random.default_rng(self.seed)
        P = ((self.R >= 4) & self.mask).astype(float)
        C = 1.0 + self.alpha * self.R * self.mask
        X = rng.normal(0, 0.1, (P.shape[0], self.f))
        Y = rng.normal(0, 0.1, (P.shape[1], self.f))
        for _ in range(self.iters):
            X = self._solve(Y, C, P, self.reg)
            Y = self._solve(X, C.T, P.T, self.reg)
        return X @ Y.T


class ContentBasedRecommender(BaseRecommender):
    """Профиль пользователя = взвешенная сумма жанровых векторов фильмов
    (вес = рейтинг - средний рейтинг пользователя); скор = косинусная близость."""
    name = "content"

    def _fit_scores(self):
        if self.items is None:
            raise ValueError("ContentBasedRecommender требует таблицу items")
        genres = sorted({g for s in self.items["genres"] for g in str(s).split("|") if g})
        g2i = {g: i for i, g in enumerate(genres)}
        F = np.zeros((len(self.item_ids), len(genres)))
        for it, gs in zip(self.items["item_id"], self.items["genres"]):
            if it in self.i2i:
                for g in str(gs).split("|"):
                    if g:
                        F[self.i2i[it], g2i[g]] = 1.0
        counts = np.maximum(self.mask.sum(axis=1, keepdims=True), 1)
        mean = self.R.sum(axis=1, keepdims=True) / counts
        W = np.where(self.mask, self.R - mean, 0.0)
        profile = W @ F
        pn = np.linalg.norm(profile, axis=1, keepdims=True)
        fn = np.linalg.norm(F, axis=1, keepdims=True)
        return (profile / np.where(pn == 0, 1, pn)) @ (F / np.where(fn == 0, 1, fn)).T


def build_models(cfg: dict) -> dict:
    m = cfg["models"]
    return {
        "svd": SVDRecommender(**m["svd"]),
        "als": ALSRecommender(**m["als"]),
        "content": ContentBasedRecommender(),
    }
