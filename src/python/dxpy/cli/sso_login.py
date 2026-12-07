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

In the code flow, "dx login" asks the API server whether the user signs in
with SSO. If so, it starts an SSO session on the auth server and prints a link.
The user opens the link in a browser on any computer, signs in with their
identity provider, and types the one-time code shown in the browser back into
the terminal. The code is then exchanged for an API token.

The code flow never opens a browser and never polls for the code: the user
typing the code is what ties the browser sign-in to this terminal.
'''

from __future__ import print_function, unicode_literals, division, absolute_import

from .. import sso

CODE_ATTEMPTS = 3


def run_code_flow(authserver, idp_id, expires, prompt, output):
    """
    Prints the sign-in link, reads the one-time code with *prompt* (e.g.
    getpass.getpass), and returns the response from finalize() for a token
    that expires at *expires*. A code that is not valid is asked for again;
    the login ends after 3 rejected codes.
    *output* shows a line to the user (e.g. print). Never opens a browser.
    Raises SSOUnavailable or SSOLoginEnded if the login cannot complete.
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


def run_sso_flow(authserver, idp_id, expires, prompt, output):
    """
    Runs the SSO login flow and returns the response containing the API token.
    """
    return run_code_flow(authserver, idp_id, expires, prompt, output)
