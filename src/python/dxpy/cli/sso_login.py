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
"dx login --no-browser", the Code flow prints a link and asks the user to enter
the one-time code shown by the browser.
'''

from __future__ import print_function, unicode_literals, division, absolute_import

import os
import sys
import threading
import webbrowser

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


def run_code_flow(authserver, idp_id, expires, prompt, output):
    """
    Prints the sign-in link, reads the one-time code with *prompt* (e.g.
    getpass.getpass), and returns the response from finalize() for a token
    that expires at *expires*. A code that is not valid is asked for again;
    the login ends after 3 rejected codes.
    *output* shows a line to the user (e.g. print). Never opens a browser.
    Raises SSOUnavailable (SSOCodeFlowDisabled if Code flow is turned off) or
    SSOLoginEnded if the login cannot complete.
    """
    session = sso.start_code_flow(authserver, idp_id)
    attempt = 1

    output("To log in with single sign-on, open the following URL in a browser:")
    output(session.url)
    output("Then enter the one-time code shown in the browser.")

    while True:
        try:
            code = sso.normalize_one_time_code(prompt("One-time code: "))
        except ValueError as e:
            output(str(e))
            continue
        try:
            return session.finish(code, expires)
        except sso.SSOCodeRejected:
            if attempt == CODE_ATTEMPTS:
                raise sso.SSOLoginEnded('Incorrect one-time code. Run "dx login" again.')
            output("Incorrect one-time code")
            attempt += 1


def run_loopback_flow(authserver, idp_id, expires, listener: LoopbackListener, browser, output):
    """
    Runs one browser-based SSO login using an already-bound listener and the
    browser from find_local_browser().

    Waits for the callback, exchanges its code for a token, and returns the
    finalize response. Always closes the listener.
    """
    try:
        verifier, challenge = sso.make_pkce_pair()
        initialized = sso.initialize_loopback(authserver, idp_id, challenge, listener.redirect_url)
        session_id = initialized["sessionId"]
        listener.set_expected_state(session_id)
        url = sso.authorize_url(authserver, session_id)

        output("Opening your browser to sign in to DNAnexus.")
        # Open only the browser find_local_browser() checked. webbrowser.open()
        # tries every registered browser in turn, including text-mode ones.
        _launch_browser(browser, url)
        output("If it doesn't open automatically, visit this URL in a browser on this computer:")
        output("")
        output("  " + url)
        output("")
        output("Waiting for authorization. Press Ctrl-C to cancel.")

        timeout = initialized["expiresIn"]
        try:
            code, error = listener.wait_for_callback(timeout)
        except TimeoutError:
            duration = format_timedelta(timeout, in_seconds=True, auto_singulars=True)
            raise sso.SSOLoginEnded("Sign-in did not finish within {}.".format(duration))

        if error is not None:
            listener.set_finalize_result(error)
            raise sso.SSOLoginEnded(error)

        try:
            result = sso.finalize(authserver, session_id, verifier, code, expires)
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


def run_sso_flow(authserver, idp_id, expires, prompt, output, no_browser=False):
    """
    Runs the SSO login flow and returns the response containing the API token.
    If *no_browser* is set, uses Code flow without looking for a browser.
    """
    browser = None if no_browser else find_local_browser()
    if browser is not None:
        try:
            listener = LoopbackListener(sso.normalize_one_time_code)
        except OSError:
            output("Could not start a local browser callback; using code-based sign-in.")
        else:
            return run_loopback_flow(authserver, idp_id, expires, listener, browser, output)

    try:
        return run_code_flow(authserver, idp_id, expires, prompt, output)
    except sso.SSOCodeFlowDisabled:
        if no_browser:
            reason = ('Code-based SSO sign-in is disabled for your identity provider. Run "dx login" without '
                      '--no-browser in an environment with a graphical browser.')
        else:
            reason = ('Code-based SSO sign-in is disabled for your identity provider, and browser-based sign-in is '
                      'unavailable in this environment. Run "dx login" in an environment with a graphical browser.')
        raise sso.SSOUnavailable(reason + ' If your identity provider permits API tokens, you can instead create '
                                 'one on the Profile page of the DNAnexus website, then run "dx login --token".')
