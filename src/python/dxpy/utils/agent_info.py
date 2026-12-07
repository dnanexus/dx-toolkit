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
Best-effort detection of the AI coding agent driving the current process,
reported as a token appended to the dxpy User-Agent::

    ai-agent/<label>

The first match wins:

1. a known agent name in ``AI_AGENT``
2. a variable that a known agent sets
3. a known agent name in a variable name without a skip word
4. the ``AI_AGENT`` value itself, kept to a-z, 0-9, "." and "-"

Names are compared as whole words, ignoring case. The information is
client-reported and non-authoritative.
'''

from __future__ import print_function, unicode_literals, division, absolute_import

import os
import re

OPT_OUT_VAR = "DX_USER_AGENT_NO_AGENT_INFO"
MAX_SUFFIX_LENGTH = 128
MAX_FREE_FORM_LENGTH = 32

FIELD_AGENT = "ai-agent"

OTHER = "other"

# Variables any agent may set to name itself
_UNIVERSAL_VARS = ("AI_AGENT",)

_DISALLOWED = re.compile(r"[^a-z0-9.]+")


def _words(text):
    '''Lowercase words of *text*, for example ["my", "codex", "thread"] for "MY_Codex-thread"'''
    return [word for word in _DISALLOWED.sub("-", text.lower()).split("-") if word]


def _joined(words):
    '''*words* as "-my-codex-thread-", so that "-codex-" matches whole words only'''
    return "-" + "-".join(words) + "-"


def _has_name(joined, name):
    '''Whether *joined* has *name* as whole words, for example "claude-code" in
    "-my-claude-code-agent-" or "-claudecode-agent-"'''
    return "-" + name + "-" in joined or "-" + name.replace("-", "") + "-" in joined


def _read(env):
    '''Reads *env* once. Returns the values by lowercase name, and the joined names of the
    non-empty variables, all of them and only those without a skip word.'''
    values = {}
    names, unskipped_names = [], []
    for key, value in env.items():
        lower = key.lower()
        if value or lower not in values:
            values[lower] = value
        if not value:
            continue
        words = _words(key)
        names.append(_joined(words))
        if not _SKIP_WORDS.intersection(words):
            unskipped_names.append(_joined(words))
    # "|" keeps a match from spanning two names
    return values, "|".join(names), "|".join(unskipped_names)


def _present(name):
    name = name.lower()
    return lambda values, names: bool(values.get(name))


def _contains(name):
    '''A non-empty variable whose name has the words of *name* anywhere, for example
    MY_CODEX_THREAD_ID_2 for "CODEX_THREAD_ID"'''
    name = "-".join(_words(name))
    return lambda values, names: _has_name(names, name)


def _equals(name, value):
    name, value = name.lower(), value.lower()
    return lambda values, names: (values.get(name) or "").lower() == value


# (label, signals), checked in order. Amp also sets CLAUDECODE, so it comes before claude-code.
# Product-name signals stay exact, so that settings such as CLAUDE_CODE_USE_BEDROCK do not count.
_AGENTS = (
    ("amp", (_contains("AMP_CURRENT_THREAD_ID"),)),
    ("claude-code",  (_present("CLAUDECODE"), _present("CLAUDE_CODE"), _contains("CLAUDE_CODE_IS_COWORK"))),
    ("codex", (_contains("CODEX_THREAD_ID"), _contains("CODEX_CI"), _contains("CODEX_SANDBOX"))),
    ("gemini", (_contains("GEMINI_CLI"),)),
    ("antigravity", (_contains("ANTIGRAVITY_AGENT"),)),
    ("cursor", (_contains("CURSOR_AGENT"), _equals("CURSOR_EXTENSION_HOST_ROLE", "agent-exec"))),
    ("copilot", (_contains("COPILOT_AGENT"), _contains("COPILOT_CLI"), _contains("COPILOT_MODEL"),
                 _contains("COPILOT_ALLOW_ALL"))),
    ("opencode", (_present("OPENCODE"), _contains("OPENCODE_CLIENT"))),
    ("augment", (_contains("AUGMENT_AGENT"),)),
    ("qoder", (_contains("QODER_AGENT"),)),
    ("windsurf", (_equals("WINDSURF_CASCADE_TERMINAL", "1"),)),
    ("kiro", (_contains("KIRO_SESSION_ID"),)),
    ("grok", (_contains("GROK_SESSION_ID"), _contains("GROK_AGENT"))),
    ("replit", (_contains("REPL_ID"),)),
    ("goose", (_contains("GOOSE_PROVIDER"),)),
)

# Known agent names and their labels, matched in AI_AGENT and in variable names
_AI_AGENT_VALUES = {
    "claude": "claude-code",
    "claude-code": "claude-code",
    "cowork": "claude-code",
    "github-copilot": "copilot",
    "github-copilot-cli": "copilot",
    "copilot": "copilot",
    "cursor": "cursor",
    "cursor-cli": "cursor",
    "augment": "augment",
    "augment-cli": "augment",
    "gemini": "gemini",
    "gemini-cli": "gemini",
}

_AI_AGENT_VALUES.update((label, label) for label in (
    "codex", "antigravity", "opencode", "amp", "grok", "replit", "goose", "v0",
    "kiro", "qoder", "muse-code", "windsurf", "aider",
))

# A variable name with one of these is not matched against known agent names, which keeps
# out settings such as CLAUDE_CODE_USE_BEDROCK, GEMINI_API_KEY or CURSOR_TRACE_ID
_SKIP_WORDS = frozenset((
    "key", "token", "secret", "password", "auth", "credential", "credentials", "api",
    "url", "use", "trace", "home", "path", "dir", "config", "host", "terminal",
))


def _token(field, label):
    return field + "/" + label


def _universal_value(values):
    for name in _UNIVERSAL_VARS:
        value = (values.get(name.lower()) or "").strip()
        if value:
            return value
    return ""


def _find_known_name(joined):
    for name, label in _AI_AGENT_VALUES.items():
        if _has_name(joined, name):
            return label
    return None


def _free_form_label(value):
    label = "-".join(_words(value))[:MAX_FREE_FORM_LENGTH].strip("-.")
    return label or OTHER


def _detect_agent(env):
    values, names, unskipped_names = _read(env)
    universal = _universal_value(values)
    label = _find_known_name(_joined(_words(universal)))
    if label is not None:
        return label
    for label, signals in _AGENTS:
        if any(signal(values, names) for signal in signals):
            return label
    label = _find_known_name(unskipped_names)
    if label is not None:
        return label
    if universal:
        return _free_form_label(universal)
    return None


def detect_agent_tokens(environ=None):
    '''
    :param environ: environment to inspect; defaults to ``os.environ``
    :returns: list with the ``ai-agent/<label>`` token, empty when no agent is detected
    '''
    env = os.environ if environ is None else environ

    agent = _detect_agent(env)
    if agent is None:
        return []
    return [_token(FIELD_AGENT, agent)]


def agent_user_agent_suffix(environ=None):
    '''
    :returns: the agent token to append to the User-Agent, or ``""``

    Returns ``""`` when ``DX_USER_AGENT_NO_AGENT_INFO=1``, no agent is detected, or the
    token is longer than ``MAX_SUFFIX_LENGTH`` characters.
    '''
    env = os.environ if environ is None else environ
    if env.get(OPT_OUT_VAR) == "1":
        return ""

    suffix = " ".join(detect_agent_tokens(env))
    return suffix if len(suffix) <= MAX_SUFFIX_LENGTH else ""
