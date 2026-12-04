"""Tests for the retry helper. No network and no real waiting: sleep is replaced by a list."""
import pytest
import requests

import pipeline


def http_error(status_code):
    response = requests.Response()
    response.status_code = status_code
    return requests.HTTPError(f"{status_code} error", response=response)


class Flaky:
    """A fake API call that fails with the given errors first, then succeeds."""

    def __init__(self, errors, result="data"):
        self.errors = list(errors)
        self.result = result
        self.calls = 0

    def __call__(self):
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)
        return self.result


def test_succeeds_immediately_without_waiting():
    call, waits = Flaky([]), []
    assert pipeline.with_retries(call, sleep=waits.append) == "data"
    assert call.calls == 1
    assert waits == []


def test_retries_transient_errors_then_succeeds():
    call, waits = Flaky([requests.ConnectionError(), requests.Timeout()]), []
    assert pipeline.with_retries(call, sleep=waits.append) == "data"
    assert call.calls == 3
    assert len(waits) == 2


def test_waits_grow_exponentially_with_bounded_jitter():
    call, waits = Flaky([requests.Timeout()] * 3), []
    pipeline.with_retries(call, attempts=4, base_delay=1.0, sleep=waits.append)
    for wait, base in zip(waits, [1.0, 2.0, 4.0]):
        assert base <= wait <= base + 0.5


def test_gives_up_after_the_last_attempt_and_raises_the_error():
    call, waits = Flaky([requests.Timeout()] * 10), []
    with pytest.raises(requests.Timeout):
        pipeline.with_retries(call, attempts=3, sleep=waits.append)
    assert call.calls == 3
    assert len(waits) == 2


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
def test_retries_busy_server_responses(status):
    call, waits = Flaky([http_error(status)]), []
    assert pipeline.with_retries(call, sleep=waits.append) == "data"
    assert call.calls == 2


@pytest.mark.parametrize("status", [400, 401, 403, 404])
def test_does_not_retry_errors_that_retrying_cannot_fix(status):
    call, waits = Flaky([http_error(status)]), []
    with pytest.raises(requests.HTTPError):
        pipeline.with_retries(call, sleep=waits.append)
    assert call.calls == 1
    assert waits == []


def test_arguments_are_passed_through_to_the_function():
    def add(a, b=0):
        return a + b

    assert pipeline.with_retries(add, 2, b=3, sleep=lambda _: None) == 5
