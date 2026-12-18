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

import threading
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
CODE_FLOW_DISABLED_MESSAGE = "Code-based SSO sign-in is disabled for this identity provider."
TOKEN = {"access_token": "token", "token_type": "bearer", "expires_in": 64800,
         "token_signature": "signature", "user_id": "user-alice"}
EXPIRES = 1800000000000


def api_error(name, message="message", code=400):
    """The exception DXHTTPRequest raises for a JSON error response."""
    error_class = getattr(dxpy.exceptions, name, DXAPIError)
    return error_class({"error": {"type": name, "message": message}}, code)


class TestFindLocalBrowser(unittest.TestCase):
    """Tests for find_local_browser()."""

    def test_remote_session_has_no_browser(self):
        for variable in ("SSH_CONNECTION", "SSH_TTY"):
            with self.subTest(variable=variable), \
                    patch.dict(sso_login.os.environ, {variable: "set"}, clear=True), \
                    patch.object(sso_login.sys, "platform", "darwin"), \
                    patch.object(sso_login.webbrowser, "get") as browser_get:
                self.assertIsNone(sso_login.find_local_browser())
                browser_get.assert_not_called()

    def test_headless_linux_has_no_browser(self):
        with patch.dict(sso_login.os.environ, {"TERM": "xterm"}, clear=True), \
                patch.object(sso_login.sys, "platform", "linux"), \
                patch.object(sso_login.webbrowser, "get") as browser_get:
            self.assertIsNone(sso_login.find_local_browser())
            browser_get.assert_not_called()

    @parameterized.expand([
        ("display", {"DISPLAY": ":0"}),
        ("wayland", {"WAYLAND_DISPLAY": "wayland-0"}),
    ])
    def test_linux_graphical_browser(self, _name, environment):
        controller = object()
        with patch.dict(sso_login.os.environ, environment, clear=True), \
                patch.object(sso_login.sys, "platform", "linux"), \
                patch.object(sso_login.webbrowser, "get", return_value=controller) as browser_get:
            self.assertIs(sso_login.find_local_browser(), controller)
            browser_get.assert_called_once_with()

    def test_generic_system_browser_is_accepted(self):
        controller = object()
        with patch.dict(sso_login.os.environ, {}, clear=True), \
                patch.object(sso_login.sys, "platform", "darwin"), \
                patch.object(sso_login.webbrowser, "get", return_value=controller):
            self.assertIs(sso_login.find_local_browser(), controller)

    def test_browser_command_is_accepted(self):
        # A BROWSER command such as wslview uses the same class as text-mode browsers
        controller = sso_login.webbrowser.GenericBrowser("wslview")
        with patch.dict(sso_login.os.environ, {"DISPLAY": ":0"}, clear=True), \
                patch.object(sso_login.sys, "platform", "linux"), \
                patch.object(sso_login.webbrowser, "get", return_value=controller):
            self.assertIs(sso_login.find_local_browser(), controller)

    @parameterized.expand([
        ("www-browser",),
        ("links",),
        ("elinks",),
        ("lynx",),
        ("w3m",),
        ("/usr/bin/w3m",),
    ])
    def test_text_mode_browser_is_rejected(self, command):
        controller = sso_login.webbrowser.GenericBrowser(command)
        with patch.dict(sso_login.os.environ, {"DISPLAY": ":0"}, clear=True), \
                patch.object(sso_login.sys, "platform", "linux"), \
                patch.object(sso_login.webbrowser, "get", return_value=controller):
            self.assertIsNone(sso_login.find_local_browser())

    def test_no_registered_browser(self):
        error = sso_login.webbrowser.Error("could not locate runnable browser")
        with patch.dict(sso_login.os.environ, {}, clear=True), \
                patch.object(sso_login.sys, "platform", "darwin"), \
                patch.object(sso_login.webbrowser, "get", side_effect=error):
            self.assertIsNone(sso_login.find_local_browser())


class TestLaunchBrowser(unittest.TestCase):
    """Tests for launching the selected browser without blocking the CLI."""

    def test_blocking_browser_runs_in_a_daemon_thread(self):
        started = threading.Event()
        release = threading.Event()
        threads = []
        browser = Mock()

        def open_browser(_url, new):
            threads.append(threading.current_thread())
            started.set()
            release.wait(1)

        browser.open.side_effect = open_browser
        with patch.object(sso_login.webbrowser, "get") as browser_get:
            sso_login._launch_browser(browser, AUTHSERVER)

        self.addCleanup(release.set)
        self.assertTrue(started.wait(1))
        thread = threads[0]
        self.addCleanup(thread.join, 1)
        self.assertTrue(thread.daemon)
        self.assertEqual(thread.name, "dx-sso-browser-launcher")
        self.assertTrue(thread.is_alive())

        release.set()
        thread.join(1)
        self.assertFalse(thread.is_alive())
        browser.open.assert_called_once_with(AUTHSERVER, new=2)
        browser_get.assert_not_called()

    def test_browser_open_error_is_ignored(self):
        browser = Mock()
        browser.open.side_effect = OSError("could not open browser")
        sso_login._open_browser(browser, AUTHSERVER)
        browser.open.assert_called_once_with(AUTHSERVER, new=2)

    def test_thread_start_error_is_ignored(self):
        thread = Mock()
        thread.start.side_effect = RuntimeError("can't start new thread")
        with patch.object(sso_login.threading, "Thread", return_value=thread):
            sso_login._launch_browser(Mock(), AUTHSERVER)
        thread.start.assert_called_once_with()


class TestRunCodeFlow(unittest.TestCase):
    """Tests for run_code_flow() with mocked initialize_code() and finalize()."""

    INSTRUCTIONS = [
        "Visit the following URL in a browser, then enter the code shown in the browser.",
        "",
        AUTHSERVER + "/sso/authorize/sess123",
    ]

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
        self.assertEqual(self.prompts, ["Enter code here: "])
        self.initialize.assert_called_once()
        authserver, idp_id, challenge = self.initialize.call_args[0]
        self.assertEqual((authserver, idp_id), (AUTHSERVER, "0oa123"))
        self.finalize.assert_called_once()
        authserver, session_id, verifier, code, expires = self.finalize.call_args[0]
        self.assertEqual((authserver, session_id, code, expires), (AUTHSERVER, "sess123", "ABCD2345", EXPIRES))
        self.assertEqual(s256(verifier), challenge)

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

    @parameterized.expand([
        ('The SSO login session has expired. Rerun "dx login".',),
        ('The one-time code has expired. Rerun "dx login".',),
        ('Can not login because your network address has changed during the login. Run "dx login" again.',),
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

    INSTRUCTIONS = ["Opening browser to sign in to DNAnexus. If the browser did not open, visit the following URL on "
                    "this computer:",
                    "",
                    "  " + AUTHSERVER + "/sso/authorize/sess123",
                    "",
                    "Waiting for authorization. Press Ctrl-C to cancel."]

    def _run_flow(self, callback=("ABCD2345", None), initialize_error=None, finalize_error=None,
                  wait_error=None, expires_in=300):
        self.output = []
        self.events = []
        self.browser = Mock()
        self.listener = Mock(spec=sso_login.LoopbackListener)
        self.listener.redirect_url = REDIRECT_URL
        self.listener.set_finalize_result.side_effect = (
            lambda error=None: self.events.append(("finalize_result", error))
        )
        self.listener.close.side_effect = lambda: self.events.append(("close",))
        if wait_error is None:
            self.listener.wait_for_callback.return_value = callback
        else:
            self.listener.wait_for_callback.side_effect = wait_error

        def finish_login(*_args):
            self.events.append(("finalize",))
            if finalize_error is not None:
                raise finalize_error
            return TOKEN

        with patch.object(sso, "initialize_loopback",
                          return_value={"sessionId": "sess123", "expiresIn": expires_in},
                          side_effect=initialize_error) as initialize, \
                patch.object(sso, "finalize", side_effect=finish_login) as finalize, \
                patch.object(sso_login, "_launch_browser") as launch_browser:
            self.initialize = initialize
            self.finalize = finalize
            self.launch_browser = launch_browser
            return sso_login.run_loopback_flow(AUTHSERVER, "0oa123", EXPIRES, self.listener,
                                               self.browser, self.output.append)

    def test_success(self):
        self.assertIs(self._run_flow(), TOKEN)
        self.assertEqual(self.output, self.INSTRUCTIONS)
        self.initialize.assert_called_once()
        authserver, idp_id, challenge, redirect_url = self.initialize.call_args[0]
        self.assertEqual((authserver, idp_id, redirect_url), (AUTHSERVER, "0oa123", REDIRECT_URL))
        self.listener.set_expected_state.assert_called_once_with("sess123")
        self.launch_browser.assert_called_once_with(self.browser, AUTHSERVER + "/sso/authorize/sess123")
        self.listener.wait_for_callback.assert_called_once_with(300)
        self.finalize.assert_called_once()
        authserver, session_id, verifier, code, expires = self.finalize.call_args[0]
        self.assertEqual((authserver, session_id, code, expires),
                         (AUTHSERVER, "sess123", "ABCD2345", EXPIRES))
        self.assertEqual(s256(verifier), challenge)
        self.listener.set_finalize_result.assert_called_once_with()
        self.listener.close.assert_called_once_with()
        self.assertEqual(
            self.events,
            [("finalize",), ("finalize_result", None), ("close",)],
        )

    def test_received_authserver_failure(self):
        with self.assertRaises(sso.SSOLoginEnded) as cm:
            self._run_flow(callback=(None, "Access denied"))
        self.assertEqual(str(cm.exception), "Access denied")
        self.finalize.assert_not_called()
        self.listener.set_finalize_result.assert_called_once_with("Access denied")
        self.listener.close.assert_called_once_with()
        self.assertEqual(
            self.events,
            [("finalize_result", "Access denied"), ("close",)],
        )

    def test_initialize_error_passes_through(self):
        error = api_error("InvalidInput", code=422)
        with self.assertRaises(DXAPIError) as cm:
            self._run_flow(initialize_error=error)
        self.assertIs(cm.exception, error)
        self.listener.set_expected_state.assert_not_called()
        self.launch_browser.assert_not_called()
        self.listener.wait_for_callback.assert_not_called()
        self.finalize.assert_not_called()
        self.listener.set_finalize_result.assert_not_called()
        self.listener.close.assert_called_once_with()
        self.assertEqual(self.events, [("close",)])

    def test_rejected_code_ends_login(self):
        error = sso.SSOCodeRejected("SSO login could not be completed")
        with self.assertRaises(sso.SSOLoginEnded) as cm:
            self._run_flow(finalize_error=error)
        message = 'Login could not be completed. Run "dx login" again.'
        self.assertEqual(str(cm.exception), message)
        self.listener.set_finalize_result.assert_called_once_with(message)
        self.listener.close.assert_called_once_with()
        self.assertEqual(
            self.events,
            [("finalize",), ("finalize_result", message), ("close",)],
        )

    def test_finalize_login_ended_passes_through(self):
        error = sso.SSOLoginEnded('The SSO login session has expired. Rerun "dx login".')
        with self.assertRaises(sso.SSOLoginEnded) as cm:
            self._run_flow(finalize_error=error)
        self.assertIs(cm.exception, error)
        self.listener.set_finalize_result.assert_called_once_with(str(error))
        self.listener.close.assert_called_once_with()
        self.assertEqual(
            self.events,
            [("finalize",), ("finalize_result", str(error)), ("close",)],
        )

    def test_other_finalize_error_passes_through(self):
        error = api_error("InternalError", code=500)
        with self.assertRaises(DXAPIError) as cm:
            self._run_flow(finalize_error=error)
        self.assertIs(cm.exception, error)
        self.listener.set_finalize_result.assert_called_once_with(
            sso_login.LOOPBACK_BROWSER_FAILURE,
        )
        self.listener.close.assert_called_once_with()
        self.assertEqual(
            self.events,
            [
                ("finalize",),
                ("finalize_result", sso_login.LOOPBACK_BROWSER_FAILURE),
                ("close",),
            ],
        )

    def test_ctrl_c_during_finalize_passes_through(self):
        with self.assertRaises(KeyboardInterrupt):
            self._run_flow(finalize_error=KeyboardInterrupt())
        self.listener.set_finalize_result.assert_called_once_with(
            sso_login.LOOPBACK_BROWSER_FAILURE,
        )
        self.listener.close.assert_called_once_with()
        self.assertEqual(
            self.events,
            [
                ("finalize",),
                ("finalize_result", sso_login.LOOPBACK_BROWSER_FAILURE),
                ("close",),
            ],
        )

    def test_timeout_ends_login(self):
        with self.assertRaises(sso.SSOLoginEnded) as cm:
            self._run_flow(wait_error=TimeoutError(), expires_in=90)
        self.assertEqual(str(cm.exception), "Login attempt timed out after 1 minute, 30 seconds. Please try again.")
        self.listener.wait_for_callback.assert_called_once_with(90)
        self.finalize.assert_not_called()
        self.listener.set_finalize_result.assert_not_called()
        self.listener.close.assert_called_once_with()
        self.assertEqual(self.events, [("close",)])

    def test_ctrl_c_passes_through(self):
        with self.assertRaises(KeyboardInterrupt):
            self._run_flow(wait_error=KeyboardInterrupt())
        self.finalize.assert_not_called()
        self.listener.set_finalize_result.assert_not_called()
        self.listener.close.assert_called_once_with()
        self.assertEqual(self.events, [("close",)])


class TestRunSsoFlow(unittest.TestCase):
    """Tests for run_sso_flow()."""

    def test_no_gui_uses_code_flow_without_listener(self):
        with patch.object(sso_login, "find_local_browser", return_value=None), \
                patch.object(sso_login, "LoopbackListener") as listener_class, \
                patch.object(sso_login, "run_code_flow", return_value=TOKEN) as run_code_flow:
            result = sso_login.run_sso_flow(AUTHSERVER, "0oa123", EXPIRES, "prompt", "output")
        self.assertIs(result, TOKEN)
        listener_class.assert_not_called()
        run_code_flow.assert_called_once_with(AUTHSERVER, "0oa123", EXPIRES, "prompt", "output")

    def test_sso_code_uses_code_flow_without_browser_or_listener(self):
        with patch.object(sso_login, "find_local_browser", return_value=Mock()) as find_local_browser, \
                patch.object(sso_login, "LoopbackListener") as listener_class, \
                patch.object(sso_login, "run_code_flow", return_value=TOKEN) as run_code_flow, \
                patch.object(sso_login, "run_loopback_flow") as run_loopback_flow:
            result = sso_login.run_sso_flow(AUTHSERVER, "0oa123", EXPIRES, "prompt", "output", sso_code=True)
        self.assertIs(result, TOKEN)
        find_local_browser.assert_not_called()
        listener_class.assert_not_called()
        run_loopback_flow.assert_not_called()
        run_code_flow.assert_called_once_with(AUTHSERVER, "0oa123", EXPIRES, "prompt", "output")

    def test_bind_failure_uses_code_flow(self):
        output = Mock()
        with patch.object(sso_login, "find_local_browser", return_value=Mock()), \
                patch.object(sso_login, "LoopbackListener", side_effect=OSError("address unavailable")) \
                as listener_class, \
                patch.object(sso_login.dxpy, "_DEBUG", 0), \
                patch.object(sso_login, "run_code_flow", return_value=TOKEN) as run_code_flow, \
                patch.object(sso_login, "run_loopback_flow") as run_loopback_flow:
            result = sso_login.run_sso_flow(AUTHSERVER, "0oa123", EXPIRES, "prompt", output)
        self.assertIs(result, TOKEN)
        listener_class.assert_called_once_with(sso.normalize_one_time_code)
        output.assert_not_called()
        run_code_flow.assert_called_once_with(AUTHSERVER, "0oa123", EXPIRES, "prompt", output)
        run_loopback_flow.assert_not_called()

    def test_bind_failure_notice_is_debug_only(self):
        output = Mock()
        with patch.object(sso_login, "find_local_browser", return_value=Mock()), \
                patch.object(sso_login, "LoopbackListener", side_effect=OSError("address unavailable")), \
                patch.object(sso_login.dxpy, "_DEBUG", 1), \
                patch.object(sso_login, "run_code_flow", return_value=TOKEN), \
                patch.object(sso_login, "run_loopback_flow"):
            result = sso_login.run_sso_flow(AUTHSERVER, "0oa123", EXPIRES, "prompt", output)
        self.assertIs(result, TOKEN)
        output.assert_called_once_with("Could not start a local browser callback; using code-based sign-in.")

    def test_bind_failure_with_code_flow_disabled(self):
        output = []
        prompt = Mock()
        error = api_error("SSOCodeFlowDisabledError", CODE_FLOW_DISABLED_MESSAGE, code=403)
        with patch.object(sso_login, "find_local_browser", return_value=Mock()), \
                patch.object(sso_login, "LoopbackListener", side_effect=OSError("address unavailable")), \
                patch.object(sso_login.dxpy, "_DEBUG", 0), \
                patch("dxpy.DXHTTPRequest", side_effect=error) as request:
            with self.assertRaises(sso.SSOUnavailable) as cm:
                sso_login.run_sso_flow(AUTHSERVER, "0oa123", EXPIRES, prompt, output.append)
        self.assertEqual(str(cm.exception), 'Could not start a local SSO callback listener, and code-based SSO login '
                                            'is disabled by your SSO integration. Please log in from an environment '
                                            'with a web browser where dx is allowed to listen for SSO redirect on a '
                                            'local port or by running "dx login --token" with an API token that can '
                                            'be created from your DNAnexus profile page.')
        # No sign-in link, fallback notice, or code prompt
        self.assertEqual(output, [])
        prompt.assert_not_called()
        request.assert_called_once()
        self.assertEqual(request.call_args[0][1]["type"], "code")

    def test_bound_listener_and_found_browser_are_passed_to_loopback_flow(self):
        listener = Mock(spec=sso_login.LoopbackListener)
        browser = Mock()
        with patch.object(sso_login, "find_local_browser", return_value=browser), \
                patch.object(sso_login, "LoopbackListener", return_value=listener) as listener_class, \
                patch.object(sso_login, "run_code_flow") as run_code_flow, \
                patch.object(sso_login, "run_loopback_flow", return_value=TOKEN) as run_loopback_flow:
            result = sso_login.run_sso_flow(AUTHSERVER, "0oa123", EXPIRES, "prompt", "output")
        self.assertIs(result, TOKEN)
        listener_class.assert_called_once_with(sso.normalize_one_time_code)
        run_loopback_flow.assert_called_once_with(AUTHSERVER, "0oa123", EXPIRES, listener, browser, "output")
        run_code_flow.assert_not_called()

    def test_loopback_errors_do_not_fall_back(self):
        errors = [
            api_error("InvalidInput", code=422),
            sso.SSOLoginEnded("Login attempt timed out after 5 minutes. Please try again."),
            KeyboardInterrupt(),
        ]
        for error in errors:
            with self.subTest(error=type(error).__name__):
                listener = Mock(spec=sso_login.LoopbackListener)
                with patch.object(sso_login, "find_local_browser", return_value=Mock()), \
                        patch.object(sso_login, "LoopbackListener", return_value=listener), \
                        patch.object(sso_login, "run_code_flow") as run_code_flow, \
                        patch.object(sso_login, "run_loopback_flow", side_effect=error):
                    with self.assertRaises(type(error)) as cm:
                        sso_login.run_sso_flow(AUTHSERVER, "0oa123", EXPIRES, "prompt", "output")
                self.assertIs(cm.exception, error)
                run_code_flow.assert_not_called()


if __name__ == "__main__":
    unittest.main()
