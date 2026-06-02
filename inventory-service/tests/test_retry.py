from app.retry import RetryPolicy


def test_exponential_growth_without_jitter():
    p = RetryPolicy(base_delay=0.5, factor=2.0, max_delay=100.0, jitter=False)
    assert p.compute_delay(1) == 0.5
    assert p.compute_delay(2) == 1.0
    assert p.compute_delay(3) == 2.0
    assert p.compute_delay(4) == 4.0


def test_delay_is_capped():
    p = RetryPolicy(base_delay=1.0, factor=10.0, max_delay=5.0, jitter=False)
    assert p.compute_delay(1) == 1.0
    assert p.compute_delay(2) == 5.0   # 10 capped to 5
    assert p.compute_delay(3) == 5.0   # 100 capped to 5


def test_jitter_stays_within_bounds():
    p = RetryPolicy(base_delay=2.0, factor=2.0, max_delay=100.0, jitter=True)
    for attempt in range(1, 5):
        cap = min(2.0 * (2.0 ** (attempt - 1)), 100.0)
        for _ in range(50):
            d = p.compute_delay(attempt)
            assert 0.0 <= d <= cap
