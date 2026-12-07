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
from unittest.mock import ANY, call, patch

from parameterized import parameterized

import dxpy
from dxpy import sso
from dxpy.cli import sso_login
from dxpy.exceptions import DXAPIError
from dxpy_testutil import s256

AUTHSERVER = "https://auth.dnanexus.com"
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


class TestRunSsoFlow(unittest.TestCase):
    """Tests for run_sso_flow()."""

    def test_delegates_to_code_flow(self):
        with patch.object(sso_login, "run_code_flow", return_value=TOKEN) as run_code_flow:
            result = sso_login.run_sso_flow(AUTHSERVER, "0oa123", EXPIRES, "prompt", "output")
        self.assertIs(result, TOKEN)
        run_code_flow.assert_called_once_with(AUTHSERVER, "0oa123", EXPIRES, "prompt", "output")


if __name__ == "__main__":
    unittest.main()
