"""
The ldclient module contains the most common top-level entry points for the SDK.
"""

from threading import Lock as _Lock

from ldclient.impl.rwlock import ReadWriteLock as _ReadWriteLock
from ldclient.impl.util import Result, log
from ldclient.version import VERSION

from .client import *
from .context import *
from .migrations import *

__version__ = VERSION

__LONG_SCALE__ = float(0xFFFFFFFFFFFFFFF)

"""Settings."""
start_wait = 5

__client = None
__config = None
__lock = _ReadWriteLock()
__update_lock = _Lock()


def set_config(config: Config):
    """Sets the configuration for the shared SDK client instance.

    If this is called prior to :func:`ldclient.get()`, it stores the configuration that will be used when the
    client is initialized. If it is called after the client has already been initialized, the client will be
    re-initialized with the new configuration. Calls to :func:`ldclient.get()` return the existing instance
    until the replacement is installed.

    :param config: the client configuration
    """
    global __config
    global __client
    with __update_lock:
        with __lock.write():
            old_client = __client
            if old_client is None:
                __config = config
                return

        # Keep the current client available to get() while its replacement starts.
        new_client = None
        try:
            log.info("Reinitializing LaunchDarkly Client " + VERSION + " with new config")
            new_client = LDClient(config=config, start_wait=start_wait)
        finally:
            with __lock.write():
                if new_client is not None:
                    __client = new_client
                __config = config

    old_client.close()


def get() -> LDClient:
    """Returns the shared SDK client instance, using the current global configuration.

    To use the SDK as a singleton, first make sure you have called :func:`ldclient.set_config()`
    at startup time. Then ``get()`` will return the same shared :class:`ldclient.client.LDClient`
    instance each time. The client will be initialized if it has not been already.

    If you need to create multiple client instances with different configurations, instead of this
    singleton approach you can call the :class:`ldclient.client.LDClient` constructor directly instead.
    """
    global __config
    global __client
    global __lock
    with __lock.read():
        if __client:
            return __client
        if __config is None:
            raise Exception("set_config was not called")

    with __lock.write():
        if not __client:
            log.info("Initializing LaunchDarkly Client " + VERSION)
            __client = LDClient(config=__config, start_wait=start_wait)
        return __client


# for testing only
def _reset_client():
    global __client
    with __update_lock:
        with __lock.write():
            c = __client
            __client = None
    if c:
        c.close()


__BASE_TYPES__ = (str, float, int, bool)


def __getattr__(name):
    # AsyncLDClient loads lazily so importing ldclient does not require aiohttp
    # unless you use the async client.
    if name == 'AsyncLDClient':
        from ldclient.async_client import AsyncLDClient
        return AsyncLDClient
    raise AttributeError("module 'ldclient' has no attribute %r" % name)


__all__ = ['Config', 'Context', 'ContextBuilder', 'ContextMultiBuilder', 'LDClient', 'Result', 'client', 'context', 'evaluation', 'integrations', 'interfaces', 'migrations']
