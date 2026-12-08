"""Tests for surviving Wikidata API rate limits.

WikibaseIntegrator retries 500/502/503/504 on the MediaWiki API but lets a 429
fall through to raise_for_status(), so the waiting has to happen on our side.
"""
import pytest
import requests
from wikibaseintegrator.wbi_exceptions import MissingEntityException, NonExistentEntityError, MaxRetriesReachedException

import tools


def http_error(status, retry_after=None):
    """Build the exception requests raises for a failed API response."""
    response = requests.Response()
    response.status_code = status
    if retry_after is not None:
        response.headers['Retry-After'] = str(retry_after)
    return requests.exceptions.HTTPError(f'{status} Client Error', response=response)


def test_rate_limit_wait_reads_retry_after_header():
    assert tools._rate_limit_wait(http_error(429, retry_after=42)) == 42


def test_rate_limit_wait_ignores_non_rate_limit_errors():
    assert tools._rate_limit_wait(http_error(404, retry_after=42)) is None
    assert tools._rate_limit_wait(http_error(429)) is None, 'no header means no hint'
    assert tools._rate_limit_wait(ValueError('unrelated')) is None


def test_retry_waits_exactly_as_long_as_the_server_asked(monkeypatch):
    waits = []
    monkeypatch.setattr(tools.time, 'sleep', lambda s: waits.append(s))
    attempts = {'n': 0}

    def rate_limited_once():
        attempts['n'] += 1
        if attempts['n'] == 1:
            raise http_error(429, retry_after=90)
        return 'ok'

    assert tools.retry_with_backoff(rate_limited_once, 'test', initial_wait=15) == 'ok'
    assert waits == [90], 'Retry-After must win over the exponential backoff'


def test_retry_falls_back_to_backoff_without_a_hint(monkeypatch):
    waits = []
    monkeypatch.setattr(tools.time, 'sleep', lambda s: waits.append(s))
    attempts = {'n': 0}

    def rate_limited_without_header():
        attempts['n'] += 1
        if attempts['n'] < 3:
            raise http_error(429)
        return 'ok'

    assert tools.retry_with_backoff(rate_limited_without_header, 'test',
                                    initial_wait=10, max_wait=100) == 'ok'
    assert waits == [10, 20], 'backoff still grows when the server gives no hint'


def test_server_hint_does_not_inflate_the_backoff(monkeypatch):
    """A rate limit must not double the wait used for later, unrelated errors."""
    waits = []
    monkeypatch.setattr(tools.time, 'sleep', lambda s: waits.append(s))
    attempts = {'n': 0}

    def flaky():
        attempts['n'] += 1
        if attempts['n'] == 1:
            raise http_error(429, retry_after=5)
        if attempts['n'] < 4:
            raise RuntimeError('502 Bad Gateway')
        return 'ok'

    tools.retry_with_backoff(flaky, 'test', initial_wait=10, max_wait=100)
    assert waits == [5, 10, 20]


def test_missing_entity_is_not_retried(monkeypatch):
    """A deleted item is missing on every attempt - waiting out the backoff is wasted."""
    waits = []
    monkeypatch.setattr(tools.time, 'sleep', lambda s: waits.append(s))
    attempts = {'n': 0}

    def entity_is_gone():
        attempts['n'] += 1
        raise MissingEntityException('The MW API returned that the entity was missing.')

    with pytest.raises(MissingEntityException):
        tools.retry_with_backoff(entity_is_gone, 'test')

    assert attempts['n'] == 1, 'a missing entity must fail on the first attempt'
    assert waits == [], 'nothing to wait for'


def test_non_existent_entity_is_not_retried(monkeypatch):
    monkeypatch.setattr(tools.time, 'sleep', lambda s: pytest.fail('must not sleep'))
    attempts = {'n': 0}

    def no_such_entity():
        attempts['n'] += 1
        raise NonExistentEntityError({'code': 'no-such-entity', 'info': 'Could not find such an entity.'})

    with pytest.raises(NonExistentEntityError):
        tools.retry_with_backoff(no_such_entity, 'test')

    assert attempts['n'] == 1


def test_get_item_with_retry_survives_a_rate_limit(monkeypatch):
    monkeypatch.setattr(tools.time, 'sleep', lambda s: None)
    calls = {'n': 0}

    class FakeItem:
        def get(self, qid, **kwargs):
            calls['n'] += 1
            calls['kwargs'] = kwargs
            if calls['n'] == 1:
                raise http_error(429, retry_after=1)
            return f'item:{qid}'

    class FakeWbi:
        item = FakeItem()

    assert tools.get_item_with_retry(FakeWbi(), 'Q42') == 'item:Q42'
    assert calls['n'] == 2
    assert calls['kwargs'].get('maxlag') == tools.API_READ_MAXLAG, 'maxlag must be sent explicitly'
    assert tools.API_READ_MAXLAG == 0, 'a read must not wait for the query service lag'


def test_get_item_with_retry_gives_up_eventually(monkeypatch):
    monkeypatch.setattr(tools.time, 'sleep', lambda s: None)

    class FakeItem:
        def get(self, qid, **kwargs):
            raise http_error(429, retry_after=1)

    class FakeWbi:
        item = FakeItem()

    with pytest.raises(requests.exceptions.HTTPError):
        tools.get_item_with_retry(FakeWbi(), 'Q42')


def test_api_timeout_ends_a_request_the_server_never_answers(monkeypatch):
    """A connection the server accepts but never answers must not block forever."""
    import socket
    import threading

    listener = socket.socket()
    listener.bind(('127.0.0.1', 0))
    listener.listen(1)
    port = listener.getsockname()[1]
    accepted = []
    threading.Thread(target=lambda: accepted.append(listener.accept()), daemon=True).start()

    monkeypatch.setattr(tools, 'API_TIMEOUT', (1, 1))
    session = tools.apply_api_timeout(requests.Session())
    try:
        with pytest.raises(requests.exceptions.Timeout):
            session.get(f'http://127.0.0.1:{port}/')
    finally:
        listener.close()


def test_api_timeout_keeps_an_explicit_timeout(monkeypatch):
    seen = {}

    def fake_send(self, request, **kwargs):
        seen['timeout'] = kwargs['timeout']
        response = requests.Response()
        response.status_code = 200
        return response

    monkeypatch.setattr(requests.adapters.HTTPAdapter, 'send', fake_send)
    session = tools.apply_api_timeout(requests.Session())
    session.get('https://example.org/', timeout=7)
    assert seen['timeout'] == 7
    session.get('https://example.org/')
    assert seen['timeout'] == tools.API_TIMEOUT


def api_response(body: bytes):
    response = requests.Response()
    response.status_code = 200
    response._content = body
    return response


def test_maxlag_response_logs_the_reported_lag(caplog):
    body = (b'{"error":{"code":"maxlag","info":"Waiting for wdqs1018: 1341.47 seconds lagged.",'
            b'"host":"wdqs1018","lag":1341.4666666666667,"type":"wikibase-queryservice"}}')
    with caplog.at_level('INFO'):
        tools.log_maxlag(api_response(body))
    assert 'maxlag 1341.5 s (wikibase-queryservice, wdqs1018)' in caplog.text


def test_other_responses_log_nothing(caplog):
    with caplog.at_level('INFO'):
        tools.log_maxlag(api_response(b'{"entities":{"Q1":{}}}'))
        tools.log_maxlag(api_response(b'{"error":{"code":"badtoken","info":"Invalid CSRF token."}}'))
        tools.log_maxlag(api_response(b'<html>502 Bad Gateway</html>'))
    assert caplog.text == ''


def test_oauth2_login_session_logs_maxlag(monkeypatch):
    # the real _Login checks the token against the API
    monkeypatch.setattr(tools, '_Login', lambda session: session)
    session = tools.oauth2_login('token')
    assert tools.log_maxlag in session.hooks['response']


class FakeItem:
    """Item whose first writes run out of maxlag retries."""

    def __init__(self, lag_type, failures=1):
        self.id = "Q1"
        self.lag_type = lag_type
        self.failures = failures
        self.calls = []

    def write(self, **kwargs):
        self.calls.append(kwargs)
        if len(self.calls) <= self.failures:
            if self.lag_type is not None:
                tools.log_maxlag(api_response(
                    b'{"error":{"code":"maxlag","lag":1341.5,"host":"wdqs1018","type":"%s"}}'
                    % self.lag_type.encode()))
            raise MaxRetriesReachedException('The number of retries (3) have been reached.')
        return self


@pytest.fixture
def no_sleep(monkeypatch):
    slept = []
    monkeypatch.setattr(tools, 'sleep', slept.append)
    monkeypatch.setattr(tools, '_last_forced_write', float('-inf'))
    return slept


def test_write_item_passes_through_when_there_is_no_lag(no_sleep):
    item = FakeItem(None, failures=0)
    tools.write_item(item, summary='s')
    assert item.calls == [{'summary': 's', 'maxlag': tools.API_MAXLAG,
                           'max_retries': tools.MAXLAG_WRITE_RETRIES, 'retry_after': 10}]


def test_query_service_lag_writes_without_maxlag(no_sleep):
    item = FakeItem('wikibase-queryservice')
    tools.write_item(item, summary='s')
    assert item.calls[1]['maxlag'] == 0
    assert 'max_retries' not in item.calls[1]


def test_forced_writes_are_spaced_out(no_sleep, monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(tools.time, 'monotonic', lambda: now[0])
    tools.write_item(FakeItem('wikibase-queryservice'), summary='s')
    now[0] += 12
    tools.write_item(FakeItem('wikibase-queryservice'), summary='s')
    assert no_sleep == [tools.FORCED_WRITE_INTERVAL - 12]


def test_database_lag_keeps_waiting_with_maxlag(no_sleep):
    item = FakeItem('db')
    tools.write_item(item, summary='s')
    assert item.calls[1]['maxlag'] == tools.API_MAXLAG
    assert 'max_retries' not in item.calls[1], 'falls back to the full WikibaseIntegrator retries'


def test_rate_limit_keeps_waiting_with_maxlag(no_sleep):
    item = FakeItem(None)
    tools.write_item(item, summary='s')
    assert item.calls[1]['maxlag'] == tools.API_MAXLAG
