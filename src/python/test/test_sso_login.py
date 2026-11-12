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
from unittest.mock import ANY, Mock, call, patch

from parameterized import parameterized

import dxpy
from dxpy import sso
from dxpy.cli import sso_login
from dxpy.exceptions import DXAPIError
from dxpy_testutil import s256

AUTHSERVER = "https://auth.dnanexus.com"
REDIRECT_URL = "http://127.0.0.1:53682/callback"
INVALID_CODE_MESSAGE = "Invalid one-time code. Enter the 8-character code shown in the browser."
TOKEN = {"access_token": "token", "token_type": "bearer", "expires_in": 64800,
         "token_signature": "signature", "user_id": "user-alice"}
EXPIRES = 1800000000000


def api_error(name, message="message", code=400):
    """The exception DXHTTPRequest raises for a JSON error response."""
    error_class = getattr(dxpy.exceptions, name, DXAPIError)
    return error_class({"error": {"type": name, "message": message}}, code)


class TestRunCodeFlow(unittest.TestCase):
    """Tests for run_code_flow() with mocked initialize_code() and finalize()."""

    INSTRUCTIONS = ["To log in with single sign-on, open the following URL in a browser:",
                    AUTHSERVER + "/sso/authorize/sess123",
                    "Then enter the one-time code shown in the browser."]

    def _run_flow(self, entries, finalize_results=(TOKEN,), initialize_error=None):
        """Runs run_code_flow(). Each entry is what the user types at one prompt, or an exception
        the prompt raises. finalize() returns or raises each of finalize_results in turn. The
        prompts, the output lines and both mocks are kept on self for the test to check.
        """
        self.prompts = []
        self.output = []
        entries = iter(entries)

        def prompt(text):
            self.prompts.append(text)
            entry = next(entries)
            if isinstance(entry, BaseException):
                raise entry
            return entry

        with patch.object(sso, "initialize_code", return_value={"sessionId": "sess123", "expiresIn": 300},
                          side_effect=initialize_error) as initialize, \
                patch.object(sso, "finalize", side_effect=list(finalize_results)) as finalize:
            self.initialize, self.finalize = initialize, finalize
            return sso_login.run_code_flow(AUTHSERVER, "0oa123", EXPIRES, prompt, self.output.append)

    def _rejected(self):
        return sso.SSOCodeRejected("SSO login could not be completed")

    def test_right_code(self):
        self.assertIs(self._run_flow(["abcd-2345"]), TOKEN)
        self.assertEqual(self.output, self.INSTRUCTIONS)
        self.assertEqual(self.prompts, ["One-time code: "])
        self.initialize.assert_called_once()
        authserver, idp_id, challenge = self.initialize.call_args[0]
        self.assertEqual((authserver, idp_id), (AUTHSERVER, "0oa123"))
        self.finalize.assert_called_once()
        authserver, session_id, verifier, code, expires = self.finalize.call_args[0]
        self.assertEqual((authserver, session_id, code, expires), (AUTHSERVER, "sess123", "ABCD2345", EXPIRES))
        self.assertEqual(s256(verifier), challenge)

    def test_invalid_code_asks_again(self):
        self.assertIs(self._run_flow(["abcd", "", "abcd-2345"]), TOKEN)
        self.assertEqual(self.output[3:], [INVALID_CODE_MESSAGE, INVALID_CODE_MESSAGE])
        self.assertEqual(len(self.prompts), 3)
        self.assertEqual(self.finalize.call_args_list, [call(AUTHSERVER, "sess123", ANY, "ABCD2345", EXPIRES)])

    def test_rejected_code_then_right_code(self):
        self.assertIs(self._run_flow(["ABCD2345", "ABCD2346"], [self._rejected(), TOKEN]), TOKEN)
        self.assertEqual(self.output[3:], ["Incorrect one-time code"])
        self.assertEqual([c[0][3] for c in self.finalize.call_args_list], ["ABCD2345", "ABCD2346"])

    def test_three_rejected_codes(self):
        with self.assertRaises(sso.SSOLoginEnded) as cm:
            self._run_flow(["ABCD2345", "ABCD2346", "ABCD2347"],
                           [self._rejected(), self._rejected(), self._rejected()])
        self.assertEqual(str(cm.exception), 'Incorrect one-time code. Run "dx login" again.')
        self.assertEqual(self.output[3:], ["Incorrect one-time code", "Incorrect one-time code"])
        self.assertEqual(self.finalize.call_count, 3)
        self.assertEqual(len(self.prompts), 3)

    def test_invalid_codes_do_not_use_an_attempt(self):
        self.assertIs(self._run_flow(["ABCD2345", "x", "ABCD2346", "", "ABCD2347"],
                                     [self._rejected(), self._rejected(), TOKEN]), TOKEN)
        self.assertEqual(self.finalize.call_count, 3)

    @parameterized.expand([
        ("The SSO login session expired. Run dx login again.",),
        ("The SSO one-time code expired. Run dx login again.",),
        ("Your network address changed during login. Run dx login again.",),
    ])
    def test_login_ended_passes_through(self, message):
        error = sso.SSOLoginEnded(message)
        with self.assertRaises(sso.SSOLoginEnded) as cm:
            self._run_flow(["ABCD2345"], [error])
        self.assertIs(cm.exception, error)
        self.finalize.assert_called_once()
        self.assertEqual(len(self.prompts), 1)

    @parameterized.expand([
        (KeyboardInterrupt(),),
        (EOFError(),),
    ])
    def test_ctrl_c_and_end_of_input_pass_through(self, error):
        with self.assertRaises(type(error)):
            self._run_flow([error])
        self.finalize.assert_not_called()

    def test_sso_unavailable(self):
        with self.assertRaises(sso.SSOUnavailable):
            self._run_flow([], initialize_error=sso.SSOUnavailable("not supported"))
        self.assertEqual(self.output, [])
        self.assertEqual(self.prompts, [])

    def test_other_errors_not_retried(self):
        error = api_error("InternalError", code=500)
        with self.assertRaises(DXAPIError) as cm:
            self._run_flow(["ABCD2345", "ABCD2345"], [error])
        self.assertIs(cm.exception, error)
        self.finalize.assert_called_once()
        self.assertEqual(len(self.prompts), 1)

    def test_typed_code_never_shown(self):
        self._run_flow(["qrst-9870", "qrst-uvwx", "wxyz-2345"], [self._rejected(), TOKEN])
        for line in self.output:
            self.assertNotRegex(line.upper(), "QRST|UVWX|WXYZ")


class TestRunLoopbackFlow(unittest.TestCase):
    """Tests for run_loopback_flow() with a listener test double."""

    INSTRUCTIONS = ["Opening your browser to sign in to DNAnexus.",
                    "If it doesn't open automatically, visit this URL in a browser on this computer:",
                    "",
                    "  " + AUTHSERVER + "/sso/authorize/sess123",
                    "",
                    "Waiting for authorization. Press Ctrl-C to cancel."]

    def _run_flow(self, callback=("ABCD2345", None), initialize_error=None, finalize_error=None,
                  wait_error=None, expires_in=300):
        self.output = []
        self.listener = Mock(spec=sso_login.LoopbackListener)
        self.listener.redirect_url = REDIRECT_URL
        if wait_error is None:
            self.listener.wait_for_callback.return_value = callback
        else:
            self.listener.wait_for_callback.side_effect = wait_error

        with patch.object(sso, "initialize_loopback",
                          return_value={"sessionId": "sess123", "expiresIn": expires_in},
                          side_effect=initialize_error) as initialize, \
                patch.object(sso, "finalize", return_value=TOKEN,
                             side_effect=finalize_error) as finalize, \
                patch.object(sso_login.webbrowser, "open") as browser_open:
            self.initialize = initialize
            self.finalize = finalize
            self.browser_open = browser_open
            return sso_login.run_loopback_flow(AUTHSERVER, "0oa123", EXPIRES, self.listener,
                                               self.output.append)

    def test_success(self):
        self.assertIs(self._run_flow(), TOKEN)
        self.assertEqual(self.output, self.INSTRUCTIONS)
        self.initialize.assert_called_once()
        authserver, idp_id, challenge, redirect_url = self.initialize.call_args[0]
        self.assertEqual((authserver, idp_id, redirect_url), (AUTHSERVER, "0oa123", REDIRECT_URL))
        self.listener.set_expected_state.assert_called_once_with("sess123")
        self.browser_open.assert_called_once_with(AUTHSERVER + "/sso/authorize/sess123")
        self.listener.wait_for_callback.assert_called_once_with(300)
        self.finalize.assert_called_once()
        authserver, session_id, verifier, code, expires = self.finalize.call_args[0]
        self.assertEqual((authserver, session_id, code, expires),
                         (AUTHSERVER, "sess123", "ABCD2345", EXPIRES))
        self.assertEqual(s256(verifier), challenge)
        self.listener.report_finalize_result.assert_called_once_with()
        self.listener.close.assert_called_once_with()

    def test_received_authserver_failure(self):
        with self.assertRaises(sso.SSOLoginEnded) as cm:
            self._run_flow(callback=(None, "Access denied"))
        self.assertEqual(str(cm.exception), "Access denied")
        self.finalize.assert_not_called()
        self.listener.report_finalize_result.assert_not_called()
        self.listener.close.assert_called_once_with()

    def test_initialize_error_passes_through(self):
        error = api_error("InvalidInput", code=422)
        with self.assertRaises(DXAPIError) as cm:
            self._run_flow(initialize_error=error)
        self.assertIs(cm.exception, error)
        self.listener.set_expected_state.assert_not_called()
        self.browser_open.assert_not_called()
        self.listener.wait_for_callback.assert_not_called()
        self.finalize.assert_not_called()
        self.listener.report_finalize_result.assert_not_called()
        self.listener.close.assert_called_once_with()

    def test_rejected_code_ends_login_and_reports_failure(self):
        error = sso.SSOCodeRejected("SSO login could not be completed")
        with self.assertRaises(sso.SSOLoginEnded) as cm:
            self._run_flow(finalize_error=error)
        message = 'Login could not be completed. Run "dx login" again.'
        self.assertEqual(str(cm.exception), message)
        self.listener.report_finalize_result.assert_called_once_with(error=message)
        self.listener.close.assert_called_once_with()

    def test_other_finalize_error_is_reported_and_passes_through(self):
        error = api_error("InternalError", code=500)
        with self.assertRaises(DXAPIError) as cm:
            self._run_flow(finalize_error=error)
        self.assertIs(cm.exception, error)
        self.listener.report_finalize_result.assert_called_once_with(error=str(error))
        self.listener.close.assert_called_once_with()

    def test_timeout_ends_login(self):
        with self.assertRaises(sso.SSOLoginEnded) as cm:
            self._run_flow(wait_error=TimeoutError(), expires_in=90)
        self.assertEqual(str(cm.exception), "Sign-in did not finish within 1 minute, 30 seconds.")
        self.listener.wait_for_callback.assert_called_once_with(90)
        self.finalize.assert_not_called()
        self.listener.report_finalize_result.assert_not_called()
        self.listener.close.assert_called_once_with()

    def test_ctrl_c_passes_through(self):
        with self.assertRaises(KeyboardInterrupt):
            self._run_flow(wait_error=KeyboardInterrupt())
        self.finalize.assert_not_called()
        self.listener.report_finalize_result.assert_not_called()
        self.listener.close.assert_called_once_with()


class TestRunSsoFlow(unittest.TestCase):
    """Tests for run_sso_flow()."""

    def test_delegates_to_code_flow(self):
        with patch.object(sso_login, "run_code_flow", return_value=TOKEN) as run_code_flow:
            result = sso_login.run_sso_flow(AUTHSERVER, "0oa123", EXPIRES, "prompt", "output")
        self.assertIs(result, TOKEN)
        run_code_flow.assert_called_once_with(AUTHSERVER, "0oa123", EXPIRES, "prompt", "output")


if __name__ == "__main__":
    unittest.main()
