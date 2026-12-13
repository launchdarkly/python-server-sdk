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
def clean_proxy_env(monkeypatch):
    for name in ('http_proxy', 'https_proxy', 'no_proxy', 'HTTP_PROXY', 'HTTPS_PROXY', 'NO_PROXY', 'REQUEST_METHOD'):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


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
        # Under CGI, HTTP_PROXY can be set by a client's "Proxy" request header.
        ({'HTTP_PROXY': 'http://upper:1', 'REQUEST_METHOD': 'GET'}, 'http://insecure.example.com', None),
        ({'http_proxy': 'http://lower:1', 'REQUEST_METHOD': 'GET'}, 'http://insecure.example.com', 'http://lower:1'),
    ],
)
def test_proxy_environment_variable_case(env, target_uri: str, expected: Optional[str], clean_proxy_env):
    for name, value in env.items():
        clean_proxy_env.setenv(name, value)
    assert _get_proxy_url(target_uri) == expected
