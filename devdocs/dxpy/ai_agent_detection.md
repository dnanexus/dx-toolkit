# AI agent detection in the User-Agent

When an AI coding agent runs dx, dxpy adds one token to the User-Agent of every API request:

```
<dxpy User-Agent> ai-agent/claude-code
```

dxpy finds the agent from the environment variables of the running process. When dxpy starts, it
matches those variables against the patterns that each agent sets while it runs, listed in
[Supported agents](#supported-agents).

The token is reported by the client and is not verified. Use it for usage statistics only, never for
access control. Set `DX_USER_AGENT_NO_AGENT_INFO=1` to leave it out.

## Supported agents

| Label | Names | Agent variables |
| :---- | :---- | :---- |
| `amp` | `amp` | contains `AMP_CURRENT_THREAD_ID` |
| `claude-code` | `claude`, `claude-code`, `cowork` | exact `CLAUDECODE`, exact `CLAUDE_CODE`, contains `CLAUDE_CODE_IS_COWORK` |
| `codex` | `codex` | contains `CODEX_THREAD_ID`, `CODEX_CI`, `CODEX_SANDBOX` |
| `gemini` | `gemini`, `gemini-cli` | contains `GEMINI_CLI` |
| `antigravity` | `antigravity` | contains `ANTIGRAVITY_AGENT` |
| `cursor` | `cursor`, `cursor-cli` | contains `CURSOR_AGENT`, value `CURSOR_EXTENSION_HOST_ROLE=agent-exec` |
| `copilot` | `copilot`, `github-copilot`, `github-copilot-cli` | contains `COPILOT_AGENT`, `COPILOT_CLI`, `COPILOT_MODEL`, `COPILOT_ALLOW_ALL` |
| `opencode` | `opencode` | exact `OPENCODE`, contains `OPENCODE_CLIENT` |
| `augment` | `augment`, `augment-cli` | contains `AUGMENT_AGENT` |
| `qoder` | `qoder` | contains `QODER_AGENT` |
| `windsurf` | `windsurf` | value `WINDSURF_CASCADE_TERMINAL=1` |
| `kiro` | `kiro` | contains `KIRO_SESSION_ID` |
| `grok` | `grok` | contains `GROK_SESSION_ID`, `GROK_AGENT` |
| `replit` | `replit` | contains `REPL_ID` |
| `goose` | `goose` | contains `GOOSE_PROVIDER` |
| `v0` | `v0` | none |
| `muse-code` | `muse-code` | none |
| `aider` | `aider` | none |

An agent is found by any of these:

- **A name in `AI_AGENT`.** For example, `AI_AGENT=claude-code_2-1-326_agent` gives `claude-code`.
- **An agent variable.** For example, `CODEX_THREAD_ID=abc` gives `codex`.
- **A name in any variable name**, unless the name has a [skip word](#skip-words). For example,
  `VSCODE_CLAUDE_AGENT_ID=x` gives `claude-code`.

When more than one matches, a name in `AI_AGENT` wins, then an agent variable, then a name in a
variable name. Agent variables are checked from the top of the list. Amp also sets `CLAUDECODE`, so
it comes before Claude Code.

If no agent in the list matches, the label falls back to the `AI_AGENT` value, formatted as lowercase
words joined by `-` and at most 32 characters, for example `AI_AGENT=Devin_1.0` gives `devin-1.0`.

### Kinds of agent variable

| Kind | Matches | Example |
| :---- | :---- | :---- |
| exact | a variable with exactly this name | `CLAUDE_CODE` matches `claude_code`, not `CLAUDE_CODE_USE_BEDROCK` |
| contains | a variable whose name contains these words anywhere | `CODEX_THREAD_ID` matches `MY_CODEX_THREAD_ID_2` |
| value | a variable with exactly this name and value | `CURSOR_EXTENSION_HOST_ROLE=agent-exec` matches `Agent-Exec` |

Use **exact** for a variable that is only the product name, such as `CLAUDE_CODE` or `OPENCODE`. Skip
words do not apply to agent variables, so as **contains** it would also match settings such as
`CLAUDE_CODE_USE_BEDROCK` or `OPENCODE_API_KEY`.

## Skip words

A variable name with one of these words is not searched for names. This keeps out settings that people
keep in their shell profile, such as `CLAUDE_CODE_USE_BEDROCK`, `GEMINI_API_KEY` or `CURSOR_TRACE_ID`.

`key`, `token`, `secret`, `password`, `auth`, `credential`, `credentials`, `api`, `url`, `use`,
`trace`, `home`, `path`, `dir`, `config`, `host`, `terminal`

## Matching rules

- **Words.** Names and values are split into words on `_`, `-` and any character outside `a-z`,
  `0-9` and `.`. `MY_Codex-thread` becomes `my`, `codex`, `thread`.
- **Whole words.** `amp` does not match `EXAMPLE` or `TIMESTAMP`.
- **One word.** `claude-code` also matches `CLAUDECODE`.
- **Case.** Case is ignored. `claudecode=1` is the same as `CLAUDECODE=1`.
- **Empty values.** A variable with an empty value is ignored.
