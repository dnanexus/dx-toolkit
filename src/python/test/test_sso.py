#!/usr/bin/env python3
# -*- coding: utf-8 -*-
#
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

from __future__ import print_function, unicode_literals, division, absolute_import

import unittest
from unittest.mock import patch

import urllib3
from parameterized import parameterized

import dxpy
from dxpy import sso
from dxpy.exceptions import DXAPIError, HTTPErrorWithContent
from dxpy_testutil import s256

AUTHSERVER = "https://auth.dnanexus.com"
REDIRECT_URL = "http://127.0.0.1:53682/callback"
INVALID_CODE_MESSAGE = "Invalid one-time code. Enter the 8-character code shown in the browser."
CODE_FLOW_DISABLED_MESSAGE = "Code-based SSO sign-in is disabled for this identity provider."
TOKEN = {"access_token": "token", "token_type": "bearer", "expires_in": 64800,
         "token_signature": "signature", "user_id": "user-alice"}
EXPIRES = 1800000000000


def api_error(name, message="message", code=400):
    """The exception DXHTTPRequest raises for a JSON error response."""
    error_class = getattr(dxpy.exceptions, name, DXAPIError)
    return error_class({"error": {"type": name, "message": message}}, code)


def http_error(status):
    """The exception DXHTTPRequest raises for a non-JSON error response."""
    return HTTPErrorWithContent("{} [Time=0 RequestID=1]".format(status), "<html></html>")


class TestMakePkcePair(unittest.TestCase):
    """Tests for make_pkce_pair()."""

    def test_rfc7636_appendix_b(self):
        verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
        with patch("secrets.token_urlsafe", return_value=verifier) as token_urlsafe:
            self.assertEqual(sso.make_pkce_pair(), (verifier, "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"))
        token_urlsafe.assert_called_once_with(32)

    def test_pair_meets_server_rules(self):
        verifier, challenge = sso.make_pkce_pair()
        self.assertRegex(verifier, r"^[A-Za-z0-9._~-]{43,128}$")
        self.assertRegex(challenge, r"^[A-Za-z0-9_-]{43}$")
        self.assertEqual(challenge, s256(verifier))

    def test_new_pair_each_time(self):
        self.assertNotEqual(sso.make_pkce_pair(), sso.make_pkce_pair())


class TestNormalizeOneTimeCode(unittest.TestCase):
    """Tests for normalize_one_time_code()."""

    @parameterized.expand([
        ("ABCD2345",),
        ("abcd2345",),
        ("abcd-2345",),
        (" ABCD 2345\n",),
        ("AB-CD-23-45",),
        ("ab\tcd 23-45-",),
    ])
    def test_valid(self, text):
        self.assertEqual(sso.normalize_one_time_code(text), "ABCD2345")


class TestGetSsoIdArgs(unittest.TestCase):
    """Tests for get_sso_id_args()."""

    @parameterized.expand([
        ("alice", {"id": "user-alice"}),
        ("user-alice", {"id": "user-alice"}),
        ("alice@example.com", {"email": "alice@example.com"}),
        ("user-alice@example.com", {"email": "user-alice@example.com"}),
    ])
    def test_args(self, username, sso_id_args):
        self.assertEqual(sso.get_sso_id_args(username), sso_id_args)


class TestAuthorizeUrl(unittest.TestCase):
    """Tests for authorize_url()."""

    @parameterized.expand([
        ("https://auth.dnanexus.com", "https://auth.dnanexus.com"),
        # Default ports are dropped
        ("https://stagingauth.dnanexus.com:443", "https://stagingauth.dnanexus.com"),
        ("http://localhost:80", "http://localhost"),
        # Other ports are kept
        ("https://auth.cn.dnanexus.com:8001", "https://auth.cn.dnanexus.com:8001"),
        ("http://127.0.0.1:443", "http://127.0.0.1:443"),
        ("https://127.0.0.1:80", "https://127.0.0.1:80"),
        ("http://127.0.0.1:5000", "http://127.0.0.1:5000"),
    ])
    def test_url(self, authserver, url):
        self.assertEqual(sso.authorize_url(authserver, "sess123"), url + "/sso/authorize/sess123")


class TestLookupIdp(unittest.TestCase):
    """Tests for lookup_idp() with a mocked DXHTTPRequest."""

    def test_sso_user(self):
        with patch("dxpy.DXHTTPRequest", return_value={"SSOId": "0oa123"}) as request:
            self.assertEqual(sso.lookup_idp("alice"), "0oa123")
        request.assert_called_once_with(
            "/user/getSSOId",
            {"id": "user-alice"},
            auth=None,
            max_retries=0,
            timeout=10,
        )

    def test_body_from_username(self):
        with patch("dxpy.DXHTTPRequest", return_value={"SSOId": ""}) as request:
            sso.lookup_idp("alice@example.com")
        self.assertEqual(request.call_args[0][1], {"email": "alice@example.com"})

    @parameterized.expand([
        ({"SSOId": ""},),
        ({"SSOId": None},),
        ({},),
        ([],),
        ("text",),
    ])
    def test_not_sso(self, response):
        with patch("dxpy.DXHTTPRequest", return_value=response):
            self.assertIsNone(sso.lookup_idp("alice"))

    @parameterized.expand([
        (api_error("ResourceNotFound", code=404),),
        (api_error("InvalidInput", code=422),),
        (api_error("RateLimitConditional", code=429),),
        (api_error("InternalError", code=500),),
        (http_error("404 NOT FOUND"),),
        (http_error("502 Bad Gateway"),),
        (urllib3.exceptions.ProtocolError("Connection aborted."),),
        (ConnectionRefusedError(),),
    ])
    def test_error_means_not_sso(self, error):
        with patch("dxpy.DXHTTPRequest", side_effect=error) as request:
            self.assertIsNone(sso.lookup_idp("alice"))
        request.assert_called_once()

    def test_ctrl_c_passes_through(self):
        with patch("dxpy.DXHTTPRequest", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                sso.lookup_idp("alice")


class TestInitializeCode(unittest.TestCase):
    """Tests for initialize_code() with a mocked DXHTTPRequest."""

    def test_request(self):
        response = {"sessionId": "sess123", "expiresIn": 300}
        with patch("dxpy.DXHTTPRequest", return_value=response) as request:
            self.assertIs(sso.initialize_code(AUTHSERVER, "0oa123", "challenge"), response)
        request.assert_called_once_with(AUTHSERVER + "/sso/initialize",
                                        {"type": "code", "codeChallenge": "challenge", "idpId": "0oa123"},
                                        prepend_srv=False, auth=None, max_retries=0)

    def test_no_sso_routes(self):
        with patch("dxpy.DXHTTPRequest", side_effect=http_error("404 NOT FOUND")):
            with self.assertRaises(sso.SSOUnavailable) as cm:
                sso.initialize_code(AUTHSERVER, "0oa123", "challenge")
        self.assertEqual(str(cm.exception), 'Logging in with single sign-on is not supported. Log in by running '
                                            '"dx login --token" with an API token that can be created from your '
                                            'DNAnexus profile page.')

    def test_code_flow_disabled(self):
        error = api_error("SSOCodeFlowDisabledError", CODE_FLOW_DISABLED_MESSAGE, code=403)
        with patch("dxpy.DXHTTPRequest", side_effect=error) as request:
            with self.assertRaises(sso.SSOCodeFlowDisabled) as cm:
                sso.initialize_code(AUTHSERVER, "0oa123", "challenge")
        self.assertEqual(str(cm.exception), "Code-based SSO sign-in is disabled for your identity provider.")
        request.assert_called_once()

    @parameterized.expand([
        (api_error("ResourceNotFound", code=404),),
        (api_error("RateLimitConditional", code=429),),
        (api_error("PermissionDenied", CODE_FLOW_DISABLED_MESSAGE, code=403),),
        (http_error("400 BAD REQUEST"),),
        (http_error("502 Bad Gateway"),),
    ])
    def test_other_errors_pass_through(self, error):
        with patch("dxpy.DXHTTPRequest", side_effect=error) as request:
            with self.assertRaises(type(error)) as cm:
                sso.initialize_code(AUTHSERVER, "0oa123", "challenge")
        self.assertIs(cm.exception, error)
        request.assert_called_once()


class TestInitializeLoopback(unittest.TestCase):
    """Tests for initialize_loopback() with a mocked DXHTTPRequest."""

    def test_request(self):
        response = {"sessionId": "sess123", "expiresIn": 300}
        with patch("dxpy.DXHTTPRequest", return_value=response) as request:
            self.assertIs(sso.initialize_loopback(AUTHSERVER, "0oa123", "challenge", REDIRECT_URL),
                          response)
        request.assert_called_once_with(AUTHSERVER + "/sso/initialize",
                                        {"type": "loopback", "codeChallenge": "challenge", "idpId": "0oa123",
                                         "redirectUrl": REDIRECT_URL},
                                        prepend_srv=False, auth=None, max_retries=0)


class TestFinalize(unittest.TestCase):
    """Tests for finalize() with a mocked DXHTTPRequest."""

    def test_request(self):
        with patch("dxpy.DXHTTPRequest", return_value=TOKEN) as request:
            self.assertIs(sso.finalize(AUTHSERVER, "sess123", "verifier", "ABCD2345", EXPIRES), TOKEN)
        request.assert_called_once_with(AUTHSERVER + "/sso/finalize",
                                        {"sessionId": "sess123", "cliCodeVerifier": "verifier",
                                         "oneTimeCode": "ABCD2345", "expires": EXPIRES},
                                        prepend_srv=False, auth=None, max_retries=0, log_errors=False)

    @parameterized.expand([
        ("SSOLoginFailedError", "SSO login could not be completed", 400),
        ("InvalidInput", 'Field "oneTimeCode" must be 8 unambiguous letters or digits', 422),
    ])
    def test_code_rejected(self, name, message, code):
        with patch("dxpy.DXHTTPRequest", side_effect=api_error(name, message, code)):
            with self.assertRaises(sso.SSOCodeRejected) as cm:
                sso.finalize(AUTHSERVER, "sess123", "verifier", "ABCD2345", EXPIRES)
        self.assertEqual(str(cm.exception), message)

    @parameterized.expand([
        ("SSOSessionExpiredError", 'The SSO login session has expired. Rerun "dx login".'),
        ("SSOOneTimeCodeExpiredError", 'The one-time code has expired. Rerun "dx login".'),
        ("SSONetworkChangedError", 'Can not login because your network address has changed during the login. '
                                   'Run "dx login" again.'),
    ])
    def test_login_ended(self, name, message):
        with patch("dxpy.DXHTTPRequest", side_effect=api_error(name, "server message")):
            with self.assertRaises(sso.SSOLoginEnded) as cm:
                sso.finalize(AUTHSERVER, "sess123", "verifier", "ABCD2345", EXPIRES)
        self.assertEqual(str(cm.exception), message)

    def test_network_interrupted(self):
        error = urllib3.exceptions.ProtocolError("Connection aborted.")
        with patch("dxpy.DXHTTPRequest", side_effect=error) as request:
            with self.assertRaises(sso.SSOLoginEnded) as cm:
                sso.finalize(AUTHSERVER, "sess123", "verifier", "ABCD2345", EXPIRES)
        self.assertEqual(str(cm.exception), 'Login could not be completed because the connection was interrupted. '
                                            'Check your connection and run "dx login" again.')
        request.assert_called_once_with(AUTHSERVER + "/sso/finalize",
                                        {"sessionId": "sess123", "cliCodeVerifier": "verifier",
                                         "oneTimeCode": "ABCD2345", "expires": EXPIRES},
                                        prepend_srv=False, auth=None, max_retries=0, log_errors=False)

    @parameterized.expand([
        (api_error("AccountLockoutError"),),
        (api_error("RateLimitConditional", code=429),),
        (api_error("InternalError", code=500),),
        (http_error("502 Bad Gateway"),),
        (urllib3.exceptions.SSLError("TLS error"),),
    ])
    def test_other_errors_pass_through(self, error):
        with patch("dxpy.DXHTTPRequest", side_effect=error) as request:
            with self.assertRaises(type(error)) as cm:
                sso.finalize(AUTHSERVER, "sess123", "verifier", "ABCD2345", EXPIRES)
        self.assertIs(cm.exception, error)
        request.assert_called_once()


if __name__ == "__main__":
    unittest.main()
