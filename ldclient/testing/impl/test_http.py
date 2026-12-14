from typing import Optional

import pytest

from ldclient.impl.http import _get_proxy_url


@pytest.mark.parametrize(
    'target_uri, no_proxy, expected',
    [
        ('https://secure.example.com', '', 'https://secure.proxy:1234'),
        ('http://insecure.example.com', '', 'http://insecure.proxy:6789'),
        ('https://secure.example.com', 'secure.example.com', None),
        ('https://secure.example.com', 'secure.example.com:443', None),
        ('https://secure.example.com', 'secure.example.com:80', 'https://secure.proxy:1234'),
        ('https://secure.example.com', 'wrong.example.com', 'https://secure.proxy:1234'),
        ('https://secure.example.com:8080', 'secure.example.com', None),
        ('https://secure.example.com:8080', 'secure.example.com:443', 'https://secure.proxy:1234'),
        ('https://secure.example.com:8080', 'secure.example.com:443,', 'https://secure.proxy:1234'),
        ('https://secure.example.com:8080', 'secure.example.com:443,,', 'https://secure.proxy:1234'),
        ('https://secure.example.com:8080', ':8080', 'https://secure.proxy:1234'),
        ('https://secure.example.com', 'example.com', None),
        ('https://secure.example.com', 'example.com:443', None),
        ('https://secure.example.com', 'example.com:80', 'https://secure.proxy:1234'),
        ('http://insecure.example.com', 'insecure.example.com', None),
        ('http://insecure.example.com', 'insecure.example.com:443', 'http://insecure.proxy:6789'),
        ('http://insecure.example.com', 'insecure.example.com:80', None),
        ('http://insecure.example.com', 'wrong.example.com', 'http://insecure.proxy:6789'),
        ('http://insecure.example.com:8080', 'secure.example.com', None),
        ('http://insecure.example.com:8080', 'secure.example.com:443', 'http://insecure.proxy:6789'),
        ('http://insecure.example.com', 'example.com', None),
        ('http://insecure.example.com', 'example.com:443', 'http://insecure.proxy:6789'),
        ('http://insecure.example.com', 'example.com:80', None),
        ('secure.example.com', 'secure.example.com', None),
        ('secure.example.com', 'secure.example.com:443', 'http://insecure.proxy:6789'),
        ('secure.example.com', 'secure.example.com:80', None),
        ('secure.example.com', 'wrong.example.com', 'http://insecure.proxy:6789'),
        ('secure.example.com:8080', 'secure.example.com', None),
        ('secure.example.com:8080', 'secure.example.com:80', 'http://insecure.proxy:6789'),
        ('https://secure.example.com', '*', None),
        ('https://secure.example.com:8080', '*', None),
        ('http://insecure.example.com', '*', None),
        ('http://insecure.example.com:8080', '*', None),
        ('secure.example.com:443', '*', None),
        ('insecure.example.com:8080', '*', None),
    ],
)
def test_honors_no_proxy(target_uri: str, no_proxy: str, expected: Optional[str], monkeypatch):
    monkeypatch.setenv('https_proxy', 'https://secure.proxy:1234')
    monkeypatch.setenv('http_proxy', 'http://insecure.proxy:6789')
    monkeypatch.setenv('no_proxy', no_proxy)

    proxy_url = _get_proxy_url(target_uri)

    assert proxy_url == expected


@pytest.fixture
def proxy_env(monkeypatch):
    # Use a plain dict, because Windows environment names are not
    # case-sensitive. These tests set lowercase and uppercase names together.
    env = {}
    monkeypatch.setattr('ldclient.impl.http.environ', env)
    monkeypatch.setattr('ldclient.impl.http._IS_WINDOWS', False)
    return env


@pytest.mark.parametrize(
    'env, target_uri, expected',
    [
        ({'HTTPS_PROXY': 'http://upper:1'}, 'https://secure.example.com', 'http://upper:1'),
        ({'HTTP_PROXY': 'http://upper:1'}, 'http://insecure.example.com', 'http://upper:1'),
        ({'HTTPS_PROXY': 'http://upper:1', 'NO_PROXY': 'example.com'}, 'https://secure.example.com', None),
        ({'https_proxy': 'http://lower:1', 'HTTPS_PROXY': 'http://upper:1'}, 'https://secure.example.com', 'http://lower:1'),
        ({'https_proxy': '', 'HTTPS_PROXY': 'http://upper:1'}, 'https://secure.example.com', None),
        ({'HTTPS_PROXY': ''}, 'https://secure.example.com', None),
        ({'HTTPS_PROXY': 'http://upper:1', 'no_proxy': '', 'NO_PROXY': '*'}, 'https://secure.example.com', 'http://upper:1'),
        ({'HTTPS_PROXY': 'http://upper:1', 'no_proxy': 'other.com', 'NO_PROXY': 'example.com'}, 'https://secure.example.com', 'http://upper:1'),
        # Under CGI, HTTP_PROXY can be set by a client's "Proxy" request header.
        ({'HTTP_PROXY': 'http://upper:1', 'REQUEST_METHOD': 'GET'}, 'http://insecure.example.com', None),
        ({'http_proxy': 'http://lower:1', 'REQUEST_METHOD': 'GET'}, 'http://insecure.example.com', 'http://lower:1'),
        ({'http_proxy': '', 'HTTP_PROXY': 'http://upper:1', 'REQUEST_METHOD': 'GET'}, 'http://insecure.example.com', None),
        ({'HTTPS_PROXY': 'http://upper:1', 'REQUEST_METHOD': 'GET'}, 'https://secure.example.com', 'http://upper:1'),
    ],
)
def test_proxy_environment_variable_case(env, target_uri: str, expected: Optional[str], proxy_env):
    proxy_env.update(env)
    assert _get_proxy_url(target_uri) == expected


def test_windows_cgi_ignores_http_proxy(proxy_env, monkeypatch):
    # On Windows, the lowercase name also finds the HTTP_PROXY value.
    monkeypatch.setattr('ldclient.impl.http._IS_WINDOWS', True)
    proxy_env.update({'http_proxy': 'http://from-header:1', 'REQUEST_METHOD': 'GET'})
    assert _get_proxy_url('http://insecure.example.com') is None


def test_windows_cgi_uses_https_proxy(proxy_env, monkeypatch):
    monkeypatch.setattr('ldclient.impl.http._IS_WINDOWS', True)
    proxy_env.update({'https_proxy': 'http://lower:1', 'REQUEST_METHOD': 'GET'})
    assert _get_proxy_url('https://secure.example.com') == 'http://lower:1'


@pytest.mark.parametrize(
    'proxy, expected',
    [
        ('proxy.corp:3128', 'http://proxy.corp:3128'),
        ('user:pass@proxy.corp:3128', 'http://user:pass@proxy.corp:3128'),
        ('  http://proxy.corp:3128  ', 'http://proxy.corp:3128'),
        ('socks5h://proxy.corp:1080', None),
        ('http://proxy.corp:abc', None),
        ('http://', None),
    ],
)
def test_normalizes_proxy_value(proxy: str, expected: Optional[str], proxy_env, caplog):
    proxy_env['HTTPS_PROXY'] = proxy
    assert _get_proxy_url('https://secure.example.com') == expected
    if proxy.strip().startswith('http://') and expected is not None:
        assert caplog.records == []
    else:
        assert any('HTTPS_PROXY' in r.getMessage() for r in caplog.records)
        # The value can hold credentials, so the log never includes it.
        assert not any('pass' in r.getMessage() or 'proxy.corp' in r.getMessage() for r in caplog.records)


@pytest.mark.parametrize(
    'no_proxy, expected',
    [
        ('other.com, secure.example.com', None),
        ('other.com, secure.example.com:443', None),
        ('secure.example.com:', 'http://upper:1'),
        ('secure.example.com:abc, other.com', 'http://upper:1'),
        ('secure.example.com:abc, example.com', None),
        ('fe80::1', 'http://upper:1'),
    ],
)
def test_no_proxy_entries(no_proxy: str, expected: Optional[str], proxy_env):
    proxy_env.update({'HTTPS_PROXY': 'http://upper:1', 'NO_PROXY': no_proxy})
    assert _get_proxy_url('https://secure.example.com') == expected
