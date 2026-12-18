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
This submodule contains the single sign-on (SSO) login used by "dx login".

When a local graphical browser is available, the Loopback flow opens it and
receives the authorization callback on a local listener. Otherwise, or with
"dx login --sso-code", the Code flow prints a link and asks the user to enter
the one-time code shown by the browser.
'''

from __future__ import print_function, unicode_literals, division, absolute_import

import os
import sys
import threading
import webbrowser

import dxpy

from .. import sso
from ..utils.pretty_print import format_timedelta
from .sso_loopback_listener import LoopbackListener

CODE_ATTEMPTS = 3
LOOPBACK_BROWSER_FAILURE = "Login could not be completed"

# Text-mode browsers that webbrowser registers when TERM is set. They run in
# the terminal and block until closed, so use Code flow instead.
TEXT_BROWSERS = ("www-browser", "links", "elinks", "lynx", "w3m")


def find_local_browser():
    """
    Returns the local graphical browser to open the sign-in link with, or None
    if there is none.

    Remote sessions, headless Linux environments and text-mode browsers use
    Code flow instead.
    """
    if os.environ.get("SSH_CONNECTION") or os.environ.get("SSH_TTY"):
        return None
    if sys.platform.startswith("linux") and not (
            os.environ.get("DISPLAY") or os.environ.get("WAYLAND_DISPLAY")):
        return None

    # webbrowser usually exposes only a generic OS launcher, not the actual
    # browser or version. The remote sign-in service sees the real browser and
    # owns compatibility checks; dxpy checks only whether a local graphical
    # browser can launch.
    try:
        browser = webbrowser.get()
    except webbrowser.Error:
        return None

    if getattr(browser, "basename", None) in TEXT_BROWSERS:
        return None
    return browser


def _open_browser(browser, url):
    try:
        browser.open(url, new=2)
    except (OSError, webbrowser.Error):
        pass


def _launch_browser(browser, url):
    thread = threading.Thread(
        target=_open_browser,
        args=(browser, url),
        name="dx-sso-browser-launcher",
        daemon=True,
    )
    try:
        thread.start()
    except RuntimeError:
        pass


def run_code_flow(authserver_base_url, idp_id, expires, prompt, output):
    """
    Prints the sign-in link, reads the one-time code with *prompt* (e.g.
    getpass.getpass), and returns the response from finalize() for a token
    that expires at *expires*. A code the auth server rejects is asked for
    again; the login ends after 3 rejected codes.
    *output* shows a line to the user (e.g. print). Never opens a browser.
    Raises SSOUnavailable (SSOCodeFlowDisabled if Code flow is turned off) or
    SSOLoginEnded if the login cannot complete.
    """
    session = sso.start_code_flow(authserver_base_url, idp_id)
    attempt = 1

    output("Visit the following URL in a browser, then enter the code shown in the browser.")
    output("")
    output(session.url)

    while True:
        code = sso.normalize_one_time_code(prompt("Enter code here: "))

        try:
            return session.finish(code, expires)
        except sso.SSOCodeRejected:
            if attempt == CODE_ATTEMPTS:
                raise sso.SSOLoginEnded('Incorrect one-time code. Run "dx login" again.')
            output("Incorrect one-time code")
            attempt += 1


def run_loopback_flow(authserver_base_url, idp_id, expires, listener: LoopbackListener, browser, output):
    """
    Runs one browser-based SSO login using an already-bound listener and the
    browser from find_local_browser().

    Waits for the callback, exchanges its code for a token, and returns the
    finalize response. Always closes the listener.
    """
    try:
        verifier, challenge = sso.make_pkce_pair()
        initialized = sso.initialize_loopback(authserver_base_url, idp_id, challenge, listener.redirect_url)
        session_id = initialized["sessionId"]
        listener.set_expected_state(session_id)
        url = sso.authorize_url(authserver_base_url, session_id)

        output("Opening browser to sign in to DNAnexus. If the browser did not open, visit the following URL on this "
               "computer:")
        # Open only the browser find_local_browser() checked. webbrowser.open()
        # tries every registered browser in turn, including text-mode ones.
        _launch_browser(browser, url)
        output("")
        output("  " + url)
        output("")
        output("Waiting for authorization. Press Ctrl-C to cancel.")

        timeout = initialized["expiresIn"]
        try:
            code, error = listener.wait_for_callback(timeout)
        except TimeoutError:
            duration = format_timedelta(timeout, in_seconds=True, auto_singulars=True)
            raise sso.SSOLoginEnded("Login attempt timed out after {}. Please try again.".format(duration))

        if error is not None:
            listener.set_finalize_result(error)
            raise sso.SSOLoginEnded(error)

        try:
            result = sso.finalize(authserver_base_url, session_id, verifier, code, expires)
        except sso.SSOCodeRejected:
            message = 'Login could not be completed. Run "dx login" again.'
            listener.set_finalize_result(message)
            raise sso.SSOLoginEnded(message)
        except sso.SSOLoginEnded as error:
            listener.set_finalize_result(str(error))
            raise
        except BaseException:
            listener.set_finalize_result(LOOPBACK_BROWSER_FAILURE)
            raise

        listener.set_finalize_result()
        return result
    finally:
        listener.close()


def run_sso_flow(authserver_base_url, idp_id, expires, prompt, output, sso_code=False):
    """
    Runs the SSO login flow and returns the response containing the API token.
    If *sso_code* is set, uses Code flow without looking for a browser.
    """
    browser = None if sso_code else find_local_browser()
    listener_unavailable = False
    if browser is not None:
        try:
            listener = LoopbackListener(sso.normalize_one_time_code)
        except OSError:
            listener_unavailable = True
            if dxpy._DEBUG > 0:
                output("Could not start a local browser callback; using code-based sign-in.")
        else:
            return run_loopback_flow(authserver_base_url, idp_id, expires, listener, browser, output)

    try:
        return run_code_flow(authserver_base_url, idp_id, expires, prompt, output)
    except sso.SSOCodeFlowDisabled:
        if sso_code:
            reason = ('Code-based SSO login is disabled by your SSO integration. Log in from an environment with a '
                      'web browser, or by running "dx login --token" with an API token that can be created from your '
                      'DNAnexus profile page.')
        elif listener_unavailable:
            reason = ('Could not start a local SSO callback listener, and code-based SSO login is disabled by your '
                      'SSO integration. Please log in from an environment with a web browser where dx is allowed to '
                      'listen for SSO redirect on a local port or by running "dx login --token" with an API token that '
                      'can be created from your DNAnexus profile page.')
        else:
            reason = ('Browser-based SSO login failed, and code-based SSO login is disabled by your SSO integration. '
                      'Log in from an environment with a web browser, or by running "dx login --token" with an API '
                      'token that can be created from your DNAnexus profile page.')
        raise sso.SSOUnavailable(reason)
