import logging
import os
from os import environ
from typing import Optional, Tuple
from urllib.parse import urlparse

import certifi
import urllib3

from ldclient.version import VERSION

#: User-Agent product token for the synchronous client.
SYNC_USER_AGENT = "PythonClient"
#: User-Agent product token for the asynchronous client. Sync and async ship in
#: one package, so the token is how LaunchDarkly tells the two apart.
ASYNC_USER_AGENT = "PythonAsyncClient"

# Windows environment names are not case-sensitive.
_IS_WINDOWS = os.name == 'nt'

log = logging.getLogger('ldclient.util')


def _application_header_value(application: dict) -> str:
    parts = []
    id = application.get('id', '')
    version = application.get('version', '')

    if id:
        parts.append("application-id/%s" % id)

    if version:
        parts.append("application-version/%s" % version)

    return " ".join(parts)


def _base_headers(config, user_agent=SYNC_USER_AGENT):
    headers = {'Authorization': config.sdk_key or '', 'User-Agent': user_agent + '/' + VERSION}

    if config._instance_id is not None:
        headers['X-LaunchDarkly-Instance-Id'] = config._instance_id

    app_value = _application_header_value(config.application)
    if app_value:
        headers['X-LaunchDarkly-Tags'] = app_value

    if isinstance(config.wrapper_name, str) and config.wrapper_name != "":
        wrapper_version = ""
        if isinstance(config.wrapper_version, str) and config.wrapper_version != "":
            wrapper_version = "/" + config.wrapper_version
        headers.update({'X-LaunchDarkly-Wrapper': config.wrapper_name + wrapper_version})

    return headers


def _http_factory(config):
    return HTTPFactory(_base_headers(config), config.http)


class HTTPFactory:
    def __init__(self, base_headers, http_config, override_read_timeout=None):
        self.__base_headers = base_headers
        self.__http_config = http_config
        self.__timeout = urllib3.Timeout(connect=http_config.connect_timeout, read=http_config.read_timeout if override_read_timeout is None else override_read_timeout)

    @property
    def base_headers(self):
        return self.__base_headers

    @property
    def http_config(self):
        return self.__http_config

    @property
    def timeout(self):
        return self.__timeout

    def create_pool_manager(self, num_pools, target_base_uri):
        proxy_url = self.__http_config.http_proxy or _get_proxy_url(target_base_uri)

        if self.__http_config.disable_ssl_verification:
            cert_reqs = 'CERT_NONE'
            ca_certs = None
        else:
            cert_reqs = 'CERT_REQUIRED'
            ca_certs = self.__http_config.ca_certs or certifi.where()

        if proxy_url is None:
            return urllib3.PoolManager(num_pools=num_pools, cert_reqs=cert_reqs, ca_certs=ca_certs)
        else:
            # Get proxy authentication, if provided
            url = urllib3.util.parse_url(proxy_url)
            proxy_headers = None
            if url.auth is not None:
                proxy_headers = urllib3.util.make_headers(proxy_basic_auth=url.auth)
            # Create a proxied connection
            return urllib3.ProxyManager(proxy_url, num_pools=num_pools, cert_reqs=cert_reqs, ca_certs=ca_certs, proxy_headers=proxy_headers)


def _get_proxy_url(target_base_uri):
    """
    Determine the proxy URL to use for a given target URI, based on the
    environment variables http_proxy, https_proxy, and no_proxy, or their
    uppercase equivalents.

    If the target URI is an https URL, the proxy comes from https_proxy or
    HTTPS_PROXY. Otherwise, the proxy comes from http_proxy or HTTP_PROXY.

    A lowercase variable takes precedence over the uppercase variable, even
    when its value is empty. An empty value means that no proxy is used.

    If a proxy value has no scheme, the SDK logs a warning and uses http://.
    If the SDK cannot parse a proxy value, it logs a warning and uses no proxy.

    No proxy is used if no_proxy (or NO_PROXY) is '*', or if one of its
    comma-separated entries matches the target host, and the target port if
    the entry has a port. The SDK ignores an entry with a port that is not a
    number.

    HTTP_PROXY is ignored when REQUEST_METHOD is set, because in a CGI
    environment the client's "Proxy" request header can set it. Windows
    environment names are not case-sensitive, so on Windows no http proxy is
    used when REQUEST_METHOD is set.
    """
    if target_base_uri is None:
        return None

    target_host, target_port, is_https = _get_target_host_and_port(target_base_uri)

    if is_https:
        proxy_var = 'https_proxy' if 'https_proxy' in environ else 'HTTPS_PROXY'
    elif 'REQUEST_METHOD' in environ:
        proxy_var = None if _IS_WINDOWS else 'http_proxy'
    else:
        proxy_var = 'http_proxy' if 'http_proxy' in environ else 'HTTP_PROXY'
    # An empty value means that no proxy is configured.
    proxy_url = _normalize_proxy_url(proxy_var, environ.get(proxy_var, '').strip()) if proxy_var else None
    no_proxy = environ.get('no_proxy', environ.get('NO_PROXY', '')).strip()

    if proxy_url is None or no_proxy == '*':
        return None
    elif no_proxy == '':
        return proxy_url

    for no_proxy_entry in no_proxy.split(','):
        parts = no_proxy_entry.strip().split(':')
        if parts[0] == '':
            continue
        if len(parts) == 1:
            if target_host.endswith(parts[0]):
                return None
            continue
        try:
            no_proxy_port = int(parts[1])
        except ValueError:
            continue
        if target_host.endswith(parts[0]) and target_port == no_proxy_port:
            return None

    return proxy_url


def _normalize_proxy_url(proxy_var: str, proxy_url: str) -> Optional[str]:
    """
    Return a proxy URL that the HTTP clients can use, or None if there is no
    usable proxy. The log messages do not include the value, because the value
    can contain credentials.
    """
    if proxy_url == '':
        return None
    if '://' not in proxy_url:
        log.warning("The %s environment variable has no scheme; the SDK uses http://", proxy_var)
        proxy_url = 'http://' + proxy_url
    try:
        parsed = urllib3.util.parse_url(proxy_url)
    except urllib3.exceptions.LocationParseError:
        log.warning("The SDK cannot parse the %s environment variable; the SDK uses no proxy", proxy_var)
        return None
    if parsed.scheme not in ('http', 'https') or not parsed.host:
        log.warning("The %s environment variable is not an http or https proxy URL; the SDK uses no proxy", proxy_var)
        return None
    return proxy_url


def _get_target_host_and_port(uri: str) -> Tuple[str, int, bool]:
    """
    Given a URL, return the effective hostname, port, and whether it is considered a secure scheme.

    If a scheme is not supplied, the port is assumed to be 80 and the connection unsecure.
    If a scheme and port is provided, the port will be parsed from the URI.
    If only a scheme is provided, the port will be 443 if the scheme is 'https', otherwise 80.
    """
    if '//' not in uri:
        parts = uri.split(':')
        return parts[0], int(parts[1]) if len(parts) > 1 else 80, False

    parsed = urlparse(uri)
    is_https = parsed.scheme == 'https'

    port = parsed.port
    if port is None:
        port = 443 if is_https else 80

    return parsed.hostname or "", port, is_https
