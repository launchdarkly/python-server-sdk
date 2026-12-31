import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import Mock

import pytest

import ldclient
from ldclient import _reset_client
from ldclient.config import Config
from ldclient.testing.http_util import BasicResponse, start_server
from ldclient.testing.stub_util import make_put_event, stream_content
from ldclient.testing.sync_util import wait_until

sdk_key = 'sdk-key'

# These are end-to-end tests like test_ldclient_end_to_end, but less detailed in terms of the client's
# network behavior because what we're really testing is the singleton mechanism.


def test_set_sdk_key_before_init():
    _reset_client()
    with start_server() as stream_server:
        with stream_content(make_put_event()) as stream_handler:
            try:
                stream_server.for_path('/all', stream_handler)

                ldclient.set_config(Config(sdk_key, stream_uri=stream_server.uri, send_events=False))
                wait_until(ldclient.get().is_initialized, timeout=10)

                r = stream_server.await_request()
                assert r.headers['Authorization'] == sdk_key
            finally:
                _reset_client()


def test_set_sdk_key_after_init():
    _reset_client()
    other_key = 'other-key'
    with start_server() as stream_server:
        with stream_content(make_put_event()) as stream_handler:
            try:
                stream_server.for_path('/all', BasicResponse(401))

                config = Config(other_key, stream_uri=stream_server.uri, send_events=False)
                ldclient.set_config(config)
                assert ldclient.get().is_initialized() is False

                r = stream_server.await_request()
                assert r.headers['Authorization'] == other_key

                stream_server.for_path('/all', stream_handler)

                ldclient.set_config(config.copy_with_new_sdk_key(sdk_key))
                wait_until(ldclient.get().is_initialized, timeout=30)

                r = stream_server.await_request()
                assert r.headers['Authorization'] == sdk_key
            finally:
                _reset_client()


@pytest.mark.parametrize("phase", ["construct", "close"])
def test_get_during_reconfiguration(monkeypatch, phase):
    _reset_client()
    started = Event()
    resume = Event()
    original = Mock()
    replacement = Mock()

    def pause(*args, **kwargs):
        started.set()
        assert resume.wait(10)
        return replacement

    factory = Mock(return_value=original)
    monkeypatch.setattr(ldclient, "LDClient", factory)
    try:
        ldclient.set_config(Config(sdk_key, offline=True))
        factory.assert_not_called()
        assert ldclient.get() is original
        factory.return_value = replacement
        if phase == "construct":
            factory.side_effect = pause
        else:
            original.close.side_effect = pause

        with ThreadPoolExecutor(max_workers=2) as executor:
            update = executor.submit(ldclient.set_config, Config("new-key", offline=True))
            try:
                assert started.wait(5)
                current = executor.submit(ldclient.get).result(timeout=2)
                assert current is (original if phase == "construct" else replacement)
            finally:
                resume.set()
            update.result(timeout=5)
        assert ldclient.get() is replacement
        original.close.assert_called_once_with()
        replacement.close.assert_not_called()
    finally:
        _reset_client()


def test_set_config():
    _reset_client()
    with start_server() as stream_server:
        with stream_content(make_put_event()) as stream_handler:
            try:
                stream_server.for_path('/all', stream_handler)

                ldclient.set_config(Config(sdk_key, offline=True))
                assert ldclient.get().is_offline() is True

                ldclient.set_config(Config(sdk_key, stream_uri=stream_server.uri, send_events=False))
                assert ldclient.get().is_offline() is False
                wait_until(ldclient.get().is_initialized, timeout=10)

                r = stream_server.await_request()
                assert r.headers['Authorization'] == sdk_key
            finally:
                _reset_client()
