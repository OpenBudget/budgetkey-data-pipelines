from types import SimpleNamespace

import httpx
import pytest
from openai import BadRequestError

from datapackage_pipelines_budgetkey.common import cached_openai

PASSING_FAULT = 'something went wrong reading your request'
TOO_LONG = "This model's maximum context length is 8192 tokens"


@pytest.fixture
def api(monkeypatch):
    """A fake API: raises the given errors first, then answers. Returns the errors list, the inputs and the waits"""
    state = SimpleNamespace(errors=[], inputs=[], waits=[])

    def create(model, input):
        state.inputs.append(input)
        if state.errors:
            message = state.errors.pop(0)
            response = httpx.Response(400, request=httpx.Request('POST', 'https://example.com'))
            raise BadRequestError(message, response=response, body=None)
        texts = [input] if isinstance(input, str) else input
        return SimpleNamespace(data=[SimpleNamespace(embedding=[len(t)]) for t in texts])

    cache = {}
    monkeypatch.setattr(cached_openai, 'client', lambda: SimpleNamespace(embeddings=SimpleNamespace(create=create)))
    monkeypatch.setattr(cached_openai, 'get_from_cache', cache.get)
    monkeypatch.setattr(cached_openai, 'save_to_cache', cache.__setitem__)
    monkeypatch.setattr(cached_openai.time, 'sleep', state.waits.append)
    return state


def test_passing_fault_is_retried(api):
    api.errors = [PASSING_FAULT] * 2
    assert cached_openai.embed('abc') == (False, [3])
    assert api.inputs == ['abc'] * 3
    assert cached_openai.embed('abc') == (True, [3])


def test_passing_fault_is_retried_in_a_batch(api):
    api.errors = [PASSING_FAULT]
    assert cached_openai.embed_many(['a', 'bb']) == [[1], [2]]
    assert api.inputs == [['a', 'bb']] * 2


def test_lasting_fault_is_raised(api):
    api.errors = [PASSING_FAULT] * 100
    with pytest.raises(BadRequestError):
        cached_openai.embed('abc')
    assert api.waits == list(cached_openai.RETRY_DELAYS)


def test_long_text_is_halved_without_waiting(api):
    api.errors = [TOO_LONG]
    assert cached_openai.embed('a' * 1000) == (False, [500])
    assert api.waits == []
