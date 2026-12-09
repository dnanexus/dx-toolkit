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

import re
import unittest
from unittest import mock

from dxpy.utils import agent_info
from dxpy.utils.agent_info import agent_user_agent_suffix, detect_agent_tokens

LABEL_TOKEN = re.compile(r"^ai-agent/[a-z0-9.-]+$")


def tokens(env):
    return detect_agent_tokens(env)


def suffix(env):
    return agent_user_agent_suffix(env)


class TestAgentDetection(unittest.TestCase):
    def test_no_agent(self):
        self.assertEqual(tokens({}), [])
        self.assertEqual(suffix({}), "")

    def test_each_env_signal(self):
        cases = [
            ({"CLAUDECODE": "1"}, "claude-code"),
            ({"CLAUDE_CODE": "1"}, "claude-code"),
            ({"CLAUDE_CODE_IS_COWORK": "1"}, "claude-code"),
            ({"CODEX_THREAD_ID": "abc"}, "codex"),
            ({"CODEX_CI": "1"}, "codex"),
            ({"CODEX_SANDBOX": "seatbelt"}, "codex"),
            ({"GEMINI_CLI": "1"}, "gemini"),
            ({"ANTIGRAVITY_AGENT": "1"}, "antigravity"),
            ({"CURSOR_AGENT": "1"}, "cursor"),
            ({"CURSOR_EXTENSION_HOST_ROLE": "agent-exec"}, "cursor"),
            ({"COPILOT_AGENT": "1"}, "copilot"),
            ({"COPILOT_CLI": "1"}, "copilot"),
            ({"COPILOT_MODEL": "gpt"}, "copilot"),
            ({"COPILOT_ALLOW_ALL": "1"}, "copilot"),
            ({"OPENCODE": "1"}, "opencode"),
            ({"OPENCODE_CLIENT": "cli"}, "opencode"),
            ({"AUGMENT_AGENT": "1"}, "augment"),
            ({"QODER_AGENT": "1"}, "qoder"),
            ({"WINDSURF_CASCADE_TERMINAL": "1"}, "windsurf"),
            ({"AMP_CURRENT_THREAD_ID": "T-1"}, "amp"),
            ({"GROK_SESSION_ID": "s"}, "grok"),
            ({"GROK_AGENT": "1"}, "grok"),
            ({"REPL_ID": "r"}, "replit"),
            ({"GOOSE_PROVIDER": "openai"}, "goose"),
        ]
        for env, label in cases:
            with self.subTest(env=env):
                self.assertEqual(tokens(env), ["ai-agent/" + label])

    def test_contains_signal_names(self):
        cases = [
            ({"MY_CODEX_THREAD_ID_2": "abc"}, "codex"),
            ({"codex_ci": "1"}, "codex"),
            ({"X_REPL_ID": "r"}, "replit"),
            ({"GOOSE_PROVIDER_NAME": "openai"}, "goose"),
            ({"COPILOT_MODEL_OVERRIDE": "gpt"}, "copilot"),
            ({"OpenCode_Client": "cli"}, "opencode"),
        ]
        for env, label in cases:
            with self.subTest(env=env):
                self.assertEqual(tokens(env), ["ai-agent/" + label])

    def test_kiro_session_id(self):
        for name in ("KIRO_SESSION_ID", "MY_KIRO_SESSION_ID_2", "kiro_session_id"):
            with self.subTest(name=name):
                self.assertEqual(tokens({name: "sess_1"}), ["ai-agent/kiro"])
        self.assertEqual(tokens({"KIRO_SESSION_ID": ""}), [])

    def test_kiro_settings_are_not_kiro(self):
        for name in ("KIRO_HOME", "KIRO_API_KEY", "KIROV_SESSION_ID"):
            with self.subTest(name=name):
                self.assertEqual(tokens({name: "1"}), [])

    def test_contains_signal_names_need_whole_words(self):
        self.assertEqual(tokens({"REPLY_ID": "r"}), [])
        self.assertEqual(tokens({"CODEX_CIRCLE_TOKEN": "1"}), [])

    def test_product_name_signals_stay_exact(self):
        for name in ("CLAUDE_CODE_USE_BEDROCK", "OPENCODE_API_KEY"):
            with self.subTest(name=name):
                self.assertEqual(tokens({name: "1"}), [])

    def test_signals_ignore_case(self):
        self.assertEqual(tokens({"claudecode": "1"}), ["ai-agent/claude-code"])
        self.assertEqual(tokens({"cursor_extension_host_role": "Agent-Exec"}), ["ai-agent/cursor"])
        self.assertEqual(tokens({"Windsurf_Cascade_Terminal": "1"}), ["ai-agent/windsurf"])
        self.assertEqual(tokens({"ai_agent": "devin"}), ["ai-agent/devin"])

    def test_agent_variable_is_not_read(self):
        self.assertEqual(tokens({"AGENT": "amp"}), [])
        self.assertEqual(tokens({"AGENT": "someone"}), [])

    def test_empty_and_mismatched_values_are_ignored(self):
        self.assertEqual(tokens({"CLAUDECODE": ""}), [])
        self.assertEqual(tokens({"CURSOR_EXTENSION_HOST_ROLE": "user"}), [])
        self.assertEqual(tokens({"WINDSURF_CASCADE_TERMINAL": "0"}), [])

    def test_settings_that_are_not_agents(self):
        for env in ({"CURSOR_TRACE_ID": "t", "TERM_PROGRAM": "vscode"},
                    {"COPILOT_GITHUB_TOKEN": "secret"},
                    {"CLAUDE_CODE_USE_BEDROCK": "1"},
                    {"GEMINI_API_KEY": "key"},
                    {"CODEX_HOME": "/x"},
                    {"CLAUDE_CONFIG_DIR": "/x"},
                    {"AUGMENT_API_URL": "https://x"},
                    {"TERM_SESSION_ID": "s"},
                    {"SSH_AGENT_PID": "1"}):
            with self.subTest(env=env):
                self.assertEqual(tokens(env), [])

    def test_only_first_agent_is_reported(self):
        self.assertEqual(tokens({"CLAUDECODE": "1", "CODEX_CI": "1", "GEMINI_CLI": "1"}), ["ai-agent/claude-code"])

    def test_amp_wins_over_claude_code(self):
        self.assertEqual(tokens({"AMP_CURRENT_THREAD_ID": "T-1", "CLAUDECODE": "1"}), ["ai-agent/amp"])

    def test_known_name_anywhere_in_ai_agent(self):
        cases = [
            ("v0", "v0"),
            ("claude", "claude-code"),
            ("cowork", "claude-code"),
            ("github-copilot-cli", "copilot"),
            ("cursor-cli", "cursor"),
            ("  Kiro  ", "kiro"),
            ("CLAUDE_CODE", "claude-code"),
            # Claude Code sets the product, version and role joined by "_"
            ("claude-code_2-1-326_agent", "claude-code"),
            ("codex_1-0", "codex"),
            ("my_github-copilot-cli", "copilot"),
            ("run-by-cursor-cli_v2", "cursor"),
        ]
        for value, label in cases:
            with self.subTest(value=value):
                self.assertEqual(tokens({"AI_AGENT": value}), ["ai-agent/" + label])

    def test_known_name_in_ai_agent_needs_whole_words(self):
        self.assertEqual(tokens({"AI_AGENT": "examples"}), ["ai-agent/examples"])
        self.assertEqual(tokens({"AI_AGENT": "ampere"}), ["ai-agent/ampere"])

    def test_known_name_in_ai_agent_wins_over_signals(self):
        self.assertEqual(tokens({"AI_AGENT": "codex", "CLAUDECODE": "1"}), ["ai-agent/codex"])

    def test_unknown_ai_agent_does_not_override_a_detected_agent(self):
        self.assertEqual(tokens({"AI_AGENT": "devin", "CLAUDECODE": "1"}), ["ai-agent/claude-code"])
        self.assertEqual(tokens({"AI_AGENT": "devin", "MY_CODEX_SESSION": "1"}), ["ai-agent/codex"])

    def test_ai_agent_free_form(self):
        cases = [
            ("devin", "devin"),
            ("Devin_1.0", "devin-1.0"),
            ("Evil/1.0 (x) injected", "evil-1.0-x-injected"),
            ("..my agent..", "my-agent"),
            ("!!!", "other"),
        ]
        for value, label in cases:
            with self.subTest(value=value):
                self.assertEqual(suffix({"AI_AGENT": value}), "ai-agent/" + label)

    def test_ai_agent_free_form_is_cut_to_length(self):
        label = tokens({"AI_AGENT": "x" * 30 + "_yz_more"})[0].split("/", 1)[1]
        self.assertLessEqual(len(label), agent_info.MAX_FREE_FORM_LENGTH)
        self.assertEqual(label, "x" * 30 + "-y")
        self.assertEqual(tokens({"AI_AGENT": "x" * 31 + "_more"}), ["ai-agent/" + "x" * 31])

    def test_empty_ai_agent_is_ignored(self):
        self.assertEqual(tokens({"AI_AGENT": "  "}), [])

    def test_known_name_in_variable_name(self):
        cases = [
            ({"CODEX_SANDBOX_NETWORK_DISABLED": "1"}, "codex"),
            ({"VSCODE_CLAUDE_AGENT_ID": "x"}, "claude-code"),
            ({"CLAUDE_SESSION_ID": "x"}, "claude-code"),
            ({"CLAUDECODE_SESSION": "1"}, "claude-code"),
            ({"MY_GROK_RUN_ID": "r"}, "grok"),
            ({"kiro_agent": "1"}, "kiro"),
            ({"AIDER_CLI": "1"}, "aider"),
            ({"AMP_THREAD": "1"}, "amp"),
            ({"GITHUB_COPILOT_SESSION": "1"}, "copilot"),
            # No signal word is needed
            ({"CLAUDE_CODE_ENTRYPOINT": "cli"}, "claude-code"),
            ({"MY_CLAUDECODE": "1"}, "claude-code"),
            ({"GEMINI_MODEL": "pro"}, "gemini"),
        ]
        for env, label in cases:
            with self.subTest(env=env):
                self.assertEqual(tokens(env), ["ai-agent/" + label])

    def test_variable_name_needs_whole_words(self):
        for name in ("EXAMPLE_AGENT_ID", "TIMESTAMP_SESSION", "RAIDER_CLI_RUN"):
            with self.subTest(name=name):
                self.assertEqual(tokens({name: "1"}), [])

    def test_variable_name_with_skip_word_or_empty_value(self):
        self.assertEqual(tokens({"MY_GROK_SESSION_TOKEN": "t"}), [])
        self.assertEqual(tokens({"CODEX_SANDBOX_NETWORK_DISABLED": ""}), [])

    def test_no_host_or_provider_tokens(self):
        env = {"CLAUDECODE": "1", "TERM_PROGRAM": "vscode", "CLAUDE_CODE_USE_BEDROCK": "1",
               "TERMINAL_EMULATOR": "JetBrains-JediTerm"}
        self.assertEqual(suffix(env), "ai-agent/claude-code")

    def test_opt_out(self):
        env = {"CLAUDECODE": "1", "DX_USER_AGENT_NO_AGENT_INFO": "1"}
        self.assertEqual(suffix(env), "")
        self.assertEqual(suffix(dict(env, DX_USER_AGENT_NO_AGENT_INFO="0")), "ai-agent/claude-code")

    def test_cap_drops_the_token(self):
        with mock.patch.object(agent_info, "MAX_SUFFIX_LENGTH", 10):
            self.assertEqual(suffix({"CLAUDECODE": "1"}), "")

    def test_every_label_matches_pattern(self):
        labels = set(agent_info._AI_AGENT_VALUES.values())
        labels.update(label for label, _ in agent_info._AGENTS)
        for label in labels:
            self.assertRegex("ai-agent/" + label, LABEL_TOKEN)
        for value in ("Evil/1.0 (x) injected", "ÄÖÜ agent", "a" * 100):
            self.assertRegex(suffix({"AI_AGENT": value}), LABEL_TOKEN)


if __name__ == '__main__':
    unittest.main()
