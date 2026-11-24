import math

import pytest

from pipeline.evaluate import ndcg_at_k, precision_at_k, recall_at_k


def test_precision():
    assert precision_at_k([1, 2, 3, 4], [1, 3], 4) == 0.5
    assert precision_at_k([1, 2], [9], 2) == 0.0


def test_recall():
    assert recall_at_k([1, 2, 3], [1, 3, 5, 6], 3) == 0.5
    assert recall_at_k([1, 2], [], 2) == 0.0


def test_ndcg_perfect_and_partial():
    assert ndcg_at_k([1, 2, 3], [1, 2], 3) == pytest.approx(1.0)
    expected = (1 / math.log2(3)) / (1 + 1 / math.log2(3))
    assert ndcg_at_k([9, 1], [1, 2], 2) == pytest.approx(expected)
    assert ndcg_at_k([9], [], 1) == 0.0
