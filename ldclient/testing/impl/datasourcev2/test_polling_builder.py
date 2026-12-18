# pylint: disable=missing-docstring

import pytest

from ldclient.config import DEFAULT_POLL_INTERVAL, Config
from ldclient.impl.datasourcev2.async_polling import (
    AsyncFallbackToFDv1PollingDataSourceBuilder,
    AsyncPollingDataSourceBuilder
)
from ldclient.impl.datasourcev2.polling import (
    FallbackToFDv1PollingDataSourceBuilder,
    PollingDataSourceBuilder
)

BUILDERS = [
    PollingDataSourceBuilder,
    FallbackToFDv1PollingDataSourceBuilder,
    AsyncPollingDataSourceBuilder,
    AsyncFallbackToFDv1PollingDataSourceBuilder,
]


@pytest.mark.parametrize("builder_class", BUILDERS)
def test_poll_interval_defaults_to_30_seconds(builder_class):
    source = builder_class().build(Config(sdk_key='sdk-key'))

    assert source._poll_interval == DEFAULT_POLL_INTERVAL


@pytest.mark.parametrize("builder_class", BUILDERS)
def test_poll_interval_above_minimum_is_kept(builder_class):
    source = builder_class().poll_interval(45).build(Config(sdk_key='sdk-key'))

    assert source._poll_interval == 45


@pytest.mark.parametrize("builder_class", BUILDERS)
def test_poll_interval_below_minimum_is_raised_to_30_seconds(builder_class):
    source = builder_class().poll_interval(15).build(Config(sdk_key='sdk-key'))

    assert source._poll_interval == DEFAULT_POLL_INTERVAL
