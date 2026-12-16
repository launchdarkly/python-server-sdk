"""
Tests for ETag handling in the FDv2 and FDv1 fallback polling requesters.
"""

from typing import Any, Dict

import pytest

from ldclient.config import Config
from ldclient.impl.datasourcev2.async_polling import (
    AiohttpFDv1PollingRequester,
    AiohttpPollingRequester
)
from ldclient.impl.datasourcev2.polling import (
    Urllib3FDv1PollingRequester,
    Urllib3PollingRequester
)
from ldclient.impl.datasystem.protocolv2 import Goodbye
from ldclient.impl.util import _Fail, _Success
from ldclient.testing.http_util import (
    BasicResponse,
    JsonResponse,
    start_server
)

FDV2_PATH = '/sdk/poll'
FDV2_PAYLOAD = {
    'events': [
        {
            'event': 'server-intent',
            'data': {
                'payloads': [
                    {'id': 'id', 'target': 1, 'intentCode': 'none', 'reason': 'up-to-date'}
                ]
            },
        }
    ]
}

FDV1_PATH = '/sdk/latest-all'
FDV1_PAYLOAD: Dict[str, Any] = {'flags': {}, 'segments': {}}
FDV1_INVALID_PAYLOAD = {'flags': 'not a dictionary', 'segments': {}}
FDV2_INVALID_PAYLOAD: Dict[str, Any] = {}
FDV2_GOODBYE_PAYLOAD = {
    'events': [
        {'event': 'goodbye', 'data': {'reason': 'test reason', 'protocolFallbackTTL': 60}}
    ]
}

SYNC_REQUESTERS = [
    pytest.param(Urllib3PollingRequester, FDV2_PATH, FDV2_PAYLOAD, id='fdv2'),
    pytest.param(Urllib3FDv1PollingRequester, FDV1_PATH, FDV1_PAYLOAD, id='fdv1'),
]

ASYNC_REQUESTERS = [
    pytest.param(AiohttpPollingRequester, FDV2_PATH, FDV2_PAYLOAD, id='fdv2'),
    pytest.param(AiohttpFDv1PollingRequester, FDV1_PATH, FDV1_PAYLOAD, id='fdv1'),
]

SYNC_REQUESTERS_WITH_INVALID_PAYLOAD = [
    pytest.param(Urllib3PollingRequester, FDV2_PATH, FDV2_PAYLOAD, FDV2_INVALID_PAYLOAD, id='fdv2'),
    pytest.param(Urllib3FDv1PollingRequester, FDV1_PATH, FDV1_PAYLOAD, FDV1_INVALID_PAYLOAD, id='fdv1'),
]

ASYNC_REQUESTERS_WITH_INVALID_PAYLOAD = [
    pytest.param(AiohttpPollingRequester, FDV2_PATH, FDV2_PAYLOAD, FDV2_INVALID_PAYLOAD, id='fdv2'),
    pytest.param(AiohttpFDv1PollingRequester, FDV1_PATH, FDV1_PAYLOAD, FDV1_INVALID_PAYLOAD, id='fdv1'),
]


@pytest.mark.parametrize('requester_class,path,payload', SYNC_REQUESTERS)
def test_sends_etag_from_previous_response(requester_class, path, payload):
    with start_server() as server:
        config = Config(sdk_key='sdk-key', base_uri=server.uri)
        requester = requester_class(config, server.uri, config.http)

        server.for_path(path, JsonResponse(payload, {'ETag': 'etag-a'}))
        assert isinstance(requester.fetch(None), _Success)
        assert 'If-None-Match' not in server.require_request().headers

        server.for_path(path, BasicResponse(304))
        assert isinstance(requester.fetch(None), _Success)
        assert server.require_request().headers['If-None-Match'] == 'etag-a'


@pytest.mark.parametrize('requester_class,path,payload', SYNC_REQUESTERS)
def test_clears_etag_after_response_without_etag(requester_class, path, payload):
    with start_server() as server:
        config = Config(sdk_key='sdk-key', base_uri=server.uri)
        requester = requester_class(config, server.uri, config.http)

        server.for_path(path, JsonResponse(payload, {'ETag': 'etag-a'}))
        assert isinstance(requester.fetch(None), _Success)
        server.require_request()

        server.for_path(path, JsonResponse(payload))
        assert isinstance(requester.fetch(None), _Success)
        assert server.require_request().headers['If-None-Match'] == 'etag-a'

        server.for_path(path, JsonResponse(payload, {'ETag': 'etag-a'}))
        assert isinstance(requester.fetch(None), _Success)
        assert 'If-None-Match' not in server.require_request().headers


@pytest.mark.parametrize('requester_class,path,payload,invalid_payload', SYNC_REQUESTERS_WITH_INVALID_PAYLOAD)
def test_keeps_etag_after_rejected_response(requester_class, path, payload, invalid_payload):
    with start_server() as server:
        config = Config(sdk_key='sdk-key', base_uri=server.uri)
        requester = requester_class(config, server.uri, config.http)

        server.for_path(path, JsonResponse(payload, {'ETag': 'etag-a'}))
        assert isinstance(requester.fetch(None), _Success)
        server.require_request()

        server.for_path(path, JsonResponse(invalid_payload, {'ETag': 'etag-b'}))
        assert isinstance(requester.fetch(None), _Fail)
        server.require_request()

        server.for_path(path, BasicResponse(304))
        assert isinstance(requester.fetch(None), _Success)
        assert server.require_request().headers['If-None-Match'] == 'etag-a'


@pytest.mark.asyncio
@pytest.mark.parametrize('requester_class,path,payload', ASYNC_REQUESTERS)
async def test_async_sends_etag_from_previous_response(requester_class, path, payload):
    with start_server() as server:
        config = Config(sdk_key='sdk-key', base_uri=server.uri)
        requester = requester_class(config, server.uri, config.http)
        try:
            server.for_path(path, JsonResponse(payload, {'ETag': 'etag-a'}))
            assert isinstance(await requester.fetch(None), _Success)
            assert 'If-None-Match' not in server.require_request().headers

            server.for_path(path, BasicResponse(304))
            assert isinstance(await requester.fetch(None), _Success)
            assert server.require_request().headers['If-None-Match'] == 'etag-a'
        finally:
            await requester.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('requester_class,path,payload', ASYNC_REQUESTERS)
async def test_async_clears_etag_after_response_without_etag(requester_class, path, payload):
    with start_server() as server:
        config = Config(sdk_key='sdk-key', base_uri=server.uri)
        requester = requester_class(config, server.uri, config.http)
        try:
            server.for_path(path, JsonResponse(payload, {'ETag': 'etag-a'}))
            assert isinstance(await requester.fetch(None), _Success)
            server.require_request()

            server.for_path(path, JsonResponse(payload))
            assert isinstance(await requester.fetch(None), _Success)
            assert server.require_request().headers['If-None-Match'] == 'etag-a'

            server.for_path(path, JsonResponse(payload, {'ETag': 'etag-a'}))
            assert isinstance(await requester.fetch(None), _Success)
            assert 'If-None-Match' not in server.require_request().headers
        finally:
            await requester.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('requester_class,path,payload,invalid_payload', ASYNC_REQUESTERS_WITH_INVALID_PAYLOAD)
async def test_async_keeps_etag_after_rejected_response(requester_class, path, payload, invalid_payload):
    with start_server() as server:
        config = Config(sdk_key='sdk-key', base_uri=server.uri)
        requester = requester_class(config, server.uri, config.http)
        try:
            server.for_path(path, JsonResponse(payload, {'ETag': 'etag-a'}))
            assert isinstance(await requester.fetch(None), _Success)
            server.require_request()

            server.for_path(path, JsonResponse(invalid_payload, {'ETag': 'etag-b'}))
            assert isinstance(await requester.fetch(None), _Fail)
            server.require_request()

            server.for_path(path, BasicResponse(304))
            assert isinstance(await requester.fetch(None), _Success)
            assert server.require_request().headers['If-None-Match'] == 'etag-a'
        finally:
            await requester.close()


def test_returns_goodbye_and_keeps_etag():
    with start_server() as server:
        config = Config(sdk_key='sdk-key', base_uri=server.uri)
        requester = Urllib3PollingRequester(config, server.uri, config.http)

        # The first response stores its ETag.
        server.for_path(FDV2_PATH, JsonResponse(FDV2_PAYLOAD, {'ETag': 'etag-a'}))
        assert isinstance(requester.fetch(None), _Success)
        server.require_request()

        # Fetch a response that ends with a goodbye.
        server.for_path(FDV2_PATH, JsonResponse(FDV2_GOODBYE_PAYLOAD, {'ETag': 'etag-b'}))
        result = requester.fetch(None)
        server.require_request()

        # The response carries the goodbye.
        assert isinstance(result, _Success)
        assert result.value.goodbye == Goodbye(reason='test reason', fallback_to_fdv1=True, fallback_ttl=60)

        # The next request sends the ETag from before the goodbye.
        server.for_path(FDV2_PATH, BasicResponse(304))
        requester.fetch(None)
        assert server.require_request().headers['If-None-Match'] == 'etag-a'


@pytest.mark.asyncio
async def test_async_returns_goodbye_and_keeps_etag():
    with start_server() as server:
        config = Config(sdk_key='sdk-key', base_uri=server.uri)
        requester = AiohttpPollingRequester(config, server.uri, config.http)
        try:
            # The first response stores its ETag.
            server.for_path(FDV2_PATH, JsonResponse(FDV2_PAYLOAD, {'ETag': 'etag-a'}))
            assert isinstance(await requester.fetch(None), _Success)
            server.require_request()

            # Fetch a response that ends with a goodbye.
            server.for_path(FDV2_PATH, JsonResponse(FDV2_GOODBYE_PAYLOAD, {'ETag': 'etag-b'}))
            result = await requester.fetch(None)
            server.require_request()

            # The response carries the goodbye.
            assert isinstance(result, _Success)
            assert result.value.goodbye == Goodbye(reason='test reason', fallback_to_fdv1=True, fallback_ttl=60)

            # The next request sends the ETag from before the goodbye.
            server.for_path(FDV2_PATH, BasicResponse(304))
            await requester.fetch(None)
            assert server.require_request().headers['If-None-Match'] == 'etag-a'
        finally:
            await requester.close()
