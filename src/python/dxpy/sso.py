# Copyright (C) 2026 DNAnexus, Inc.
#
# This file is part of dx-toolkit (DNAnexus platform client libraries).
#
#   Licensed under the Apache License, Version 2.0 (the "License"); you may not
#   use this file except in compliance with the License. You may obtain a copy
#   of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
#   WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
#   License for the specific language governing permissions and limitations
#   under the License.

'''
This module contains single sign-on (SSO) login.

lookup_idp() tells whether a user signs in with SSO. In the code flow,
start_code_flow() starts an SSO session on the auth server. The user opens the
session's URL in a browser, signs in with their identity provider, and gets a
one-time code, which SSOSession.finish() exchanges for an API token.
'''

from __future__ import print_function, unicode_literals, division, absolute_import

import base64
import hashlib
import secrets
from urllib.parse import urlsplit

import dxpy
from .exceptions import DXAPIError, DXError, HTTPErrorWithContent

# One-time codes have no 0, O, 1 or I, so that they are easy to read and type
ONE_TIME_CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
ONE_TIME_CODE_LENGTH = 8

DEFAULT_PORTS = {"http": 80, "https": 443}
SSO_LOOKUP_TIMEOUT = 10

# Finalize errors after which the session cannot be used again
FINALIZE_ENDED_ERRORS = ("SSOSessionExpiredError", "SSOOneTimeCodeExpiredError", "SSONetworkChangedError")


class SSOError(DXError):
    '''
    Base class for errors in SSO login.
    '''


class SSOUnavailable(SSOError):
    '''
    SSO login cannot start, for example because the auth server does not
    support it or the user's identity provider is not set up for it. The
    message tells the user what to do instead.
    '''


class SSOCodeRejected(SSOError):
    '''
    The auth server did not accept the one-time code. The SSO session is still
    usable, so the user may type the code again.
    '''


class SSOLoginEnded(SSOError):
    '''
    SSO login started but cannot finish, for example because the session or
    the one-time code expired. The message tells the user to run "dx login"
    again.
    '''


def make_pkce_pair():
    """
    Returns a new PKCE (RFC 7636) verifier and its S256 challenge, for one
    login. The verifier must stay in memory: never print, log or save it.
    """
    verifier = secrets.token_urlsafe(32)
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return verifier, challenge


def normalize_one_time_code(text):
    """
    Removes whitespace and "-" from a typed one-time code and upper-cases it.
    Raises ValueError if it is not a valid code; the message is meant for the
    user and never repeats what was typed.
    """
    code = "".join(text.split()).replace("-", "").upper()
    if len(code) != ONE_TIME_CODE_LENGTH or not set(code) <= set(ONE_TIME_CODE_ALPHABET):
        raise ValueError("Invalid one-time code. Enter the {}-character code shown in the browser."
                         .format(ONE_TIME_CODE_LENGTH))
    return code


def get_sso_id_args(username):
    # /user/getSSOId takes either "email" or a user "id", not a raw username.
    # Usernames cannot contain "@", so input with "@" is an email.
    if "@" in username:
        return {"email": username}
    if username.startswith("user-"):
        return {"id": username}
    return {"id": "user-" + username}


def authorize_url(authserver, session_id):
    """
    Returns the sign-in link for the session, without the port when it is the
    default for the scheme (e.g. ":443" for https).
    """
    url = urlsplit(authserver)
    if url.port is not None and url.port == DEFAULT_PORTS.get(url.scheme):
        url = url._replace(netloc=url.netloc.rsplit(":", 1)[0])
    return url.geturl() + "/sso/authorize/" + session_id


def lookup_idp(username):
    """
    Returns the identity provider ID if *username* signs in with SSO, or None.
    Never retried, and never raises: any error means "not SSO", so the user
    gets the password prompt as before.
    """
    try:
        response = dxpy.DXHTTPRequest(
            "/user/getSSOId",
            get_sso_id_args(username),
            auth=None,
            max_retries=0,
            timeout=SSO_LOOKUP_TIMEOUT,
        )
        return response.get("SSOId") or None
    except Exception:
        return None


def _initialize(authserver, body):
    """
    Starts an SSO session with *body* and returns the response. Never retried.
    Raises SSOUnavailable if the auth server does not support SSO login.
    """
    try:
        return dxpy.DXHTTPRequest(authserver + "/sso/initialize", body,
                                  prepend_srv=False, auth=None, max_retries=0)
    except HTTPErrorWithContent as e:
        # A non-JSON 404 means the auth server has no /sso routes. DXHTTPRequest
        # starts the message of a non-JSON error with the HTTP status.
        if str(e).startswith("404 "):
            raise SSOUnavailable('Logging in with single sign-on is not supported. Use the Profile page on the '
                                 'DNAnexus website to create an API token, then run "dx login --token" to log '
                                 'in with it.')
        raise


def initialize_code(authserver, idp_id, challenge):
    """
    Starts an SSO code-flow session and returns the response ("sessionId",
    "expiresIn"). Never retried. Raises SSOUnavailable if the auth server does
    not support SSO login, or if Code flow is turned off for the identity
    provider.
    """
    try:
        return _initialize(authserver, {"type": "code", "codeChallenge": challenge, "idpId": idp_id})
    except DXAPIError as e:
        if e.name == "SSOCodeFlowDisabledError":
            raise SSOUnavailable('Code-based SSO sign-in is disabled for your identity provider, and browser-based '
                                 'sign-in is unavailable in this environment. Use the Profile page on the DNAnexus '
                                 'website to create an API token, then run "dx login --token" to log in with it.')
        raise


def initialize_loopback(authserver, idp_id, challenge, redirect_url):
    """
    Starts an SSO Loopback session and returns the response ("sessionId",
    "expiresIn"). Never retried. Raises SSOUnavailable if the auth server does
    not support SSO login.
    """
    return _initialize(authserver, {"type": "loopback", "codeChallenge": challenge, "idpId": idp_id,
                                    "redirectUrl": redirect_url})


def finalize(authserver, session_id, verifier, code, expires):
    """
    Exchanges a one-time code for an API token that expires at *expires*
    (milliseconds since the epoch). Never retried, because the auth server
    uses up the code. Raises SSOCodeRejected if the code was not accepted, or
    SSOLoginEnded if the session or the code expired or the network address
    changed. Other errors are raised unchanged.
    """
    try:
        return dxpy.DXHTTPRequest(authserver + "/sso/finalize",
                                  {"sessionId": session_id, "cliCodeVerifier": verifier, "oneTimeCode": code,
                                   "expires": expires},
                                  prepend_srv=False, auth=None, max_retries=0)
    except DXAPIError as e:
        if e.name == "SSOLoginFailedError":
            raise SSOCodeRejected(e.msg)
        if e.name in FINALIZE_ENDED_ERRORS:
            raise SSOLoginEnded(e.msg)
        raise


class SSOSession(object):
    '''
    An SSO session started by start_code_flow(). The user signs in at *url*,
    and finish() exchanges the one-time code they get for an API token. The
    PKCE verifier stays inside the session.
    '''

    def __init__(self, authserver, session_id, verifier):
        self.authserver = authserver
        self.session_id = session_id
        self.url = authorize_url(authserver, session_id)
        self._verifier = verifier

    def finish(self, code, expires):
        """
        Exchanges *code*, as returned by normalize_one_time_code(), for an API
        token that expires at *expires* (milliseconds since the epoch), and
        returns the response. Raises the same errors as finalize().
        """
        return finalize(self.authserver, self.session_id, self._verifier, code, expires)


def start_code_flow(authserver, idp_id):
    """
    Starts an SSO code-flow session for the identity provider *idp_id* and
    returns it as an SSOSession. Never retried. Raises SSOUnavailable if the
    auth server does not support SSO login.
    """
    verifier, challenge = make_pkce_pair()
    return SSOSession(authserver, initialize_code(authserver, idp_id, challenge)["sessionId"], verifier)
