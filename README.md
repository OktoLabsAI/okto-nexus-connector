# Okto Nexus Connector

**Let your AI agents work on your other computers.**

[Okto Nexus](https://oktolabs.ai/platform/nexus/) runs a team of AI agents on your computer. The
Connector lends it the harnesses of another one: Claude Code, Codex, Antigravity and Pi. You see their
terminals, folders, sessions and models in the same Nexus pages. Each harness uses the account that you
have on that computer. Nothing is copied.

[Documentation](https://oktolabs.ai/platform/nexus/docs/computers) ·
[Commands](https://github.com/OktoLabsAI/okto-nexus-connector/blob/main/docs/cli.md) ·
[Troubleshooting](https://github.com/OktoLabsAI/okto-nexus-connector/blob/main/docs/runbook.md) ·
[Okto Nexus](https://github.com/OktoLabsAI/okto-nexus)

## Connect a computer

The other computer needs macOS or Linux, Python 3.11 or newer, and harnesses that are installed and
signed in.

1. In Nexus, select **Agents → Connect a computer**. It shows a command with its address.
2. On the other computer, install the Connector and run that command:

   ```sh
   uv tool install okto-nexus-connector
   okto-nexus-connector connect 192.168.0.146:8210 --name studio
   ```

3. Both screens show the same code. Answer `y` in the terminal and select **Allow** in Nexus.
4. When you create or edit an agent, choose this computer.

Without `--name`, Nexus chooses a name. `pipx install okto-nexus-connector` works too.

## Every day

There is nothing to do. The Connector runs in the background, and at login if you accept that. After a
network failure it connects again by itself and never stops trying. The terminals and the answers
continue while the connection is away, also when Nexus restarts. An answer can take as long as it needs, if
nobody chose a limit in the **Settings** of Nexus.

| Command | Use it to |
|---|---|
| `okto-nexus-connector status` | See the connection, the open terminals and the cause of a problem |
| `okto-nexus-connector reconnect` | Try now. Terminals stay open |
| `okto-nexus-connector logs --errors` | Read what went wrong |
| `okto-nexus-connector daemon stop` | Stop it. This closes the terminals here, and waits for an answer in work |
| `okto-nexus-connector clean` | Delete the identity and the settings of this computer |

## Update

Update Nexus and the Connector together. Stop the Connector first, because a new version cannot stop the
process of an old one:

```sh
okto-nexus-connector daemon stop
uv tool upgrade okto-nexus-connector
okto-nexus-connector daemon start
```

On a Mac where the Connector starts at login, macOS starts it again after `daemon stop`. There, run
`okto-nexus-connector service uninstall` before these commands, and `okto-nexus-connector service install`
in place of `daemon start`.

The stop closes the terminals on this computer. The conversations stay in the harnesses.

## Security

- The connection is encrypted (TLS 1.3). The code that you compare covers the certificate of Nexus, so
  the Connector trusts only that Nexus. Each computer has its own credential.
- The Connector connects outward. This computer opens no port to the network.
- **Somebody who controls that Nexus can run programs here, with your account.** Connect only to a Nexus
  that you trust.
- To end it, remove the computer in Nexus, or run `okto-nexus-connector clean` here.

More in the [threat model](https://github.com/OktoLabsAI/okto-nexus-connector/blob/main/docs/threat-model.md).

## Windows, and agents with limits

A Windows computer has no terminals of this kind. It can run tasks for one agent, with the key of that
agent, a time limit and approvals. This also works on macOS and Linux:

```sh
okto-nexus-connector connect --server http://192.168.0.146:8202 --agent claude-coder
```

The command asks for the key of the agent, shows what it will do, and waits for the approval in Nexus.
Follow the [connection guide](https://github.com/OktoLabsAI/okto-nexus-connector/blob/main/docs/connection-configuration.md).

## Documentation

- [CLI guide](https://github.com/OktoLabsAI/okto-nexus-connector/blob/main/docs/cli.md): the tasks, step by step
- [Command reference](https://github.com/OktoLabsAI/okto-nexus-connector/blob/main/docs/cli-reference.md): every command and flag
- [Connection guide](https://github.com/OktoLabsAI/okto-nexus-connector/blob/main/docs/connection-configuration.md) and [harness settings](https://github.com/OktoLabsAI/okto-nexus-connector/blob/main/docs/harness-configuration.md), for the connection with an agent key
- [MCP inheritance](https://github.com/OktoLabsAI/okto-nexus-connector/blob/main/docs/mcp-inheritance.md): which MCP servers a harness gets
- [Background service](https://github.com/OktoLabsAI/okto-nexus-connector/blob/main/docs/service-lifecycle.md) and [troubleshooting](https://github.com/OktoLabsAI/okto-nexus-connector/blob/main/docs/runbook.md)
- [Architecture](https://github.com/OktoLabsAI/okto-nexus-connector/blob/main/docs/architecture.md) and [threat model](https://github.com/OktoLabsAI/okto-nexus-connector/blob/main/docs/threat-model.md)

## Development

```sh
git clone https://github.com/OktoLabsAI/okto-nexus-connector.git
cd okto-nexus-connector
python -m pip install --find-links vendor/wheels -e ".[test]"
python -m pytest -q
```

`vendor/wheels` has the exact [Core](https://github.com/OktoLabsAI/okto-nexus-connector-core) that this
version needs. After a change of a command, run `python tools/generate_cli_reference.py`. See
[CONTRIBUTING.md](https://github.com/OktoLabsAI/okto-nexus-connector/blob/main/CONTRIBUTING.md). Documents under `plans/` and `FIX_UPDATE_PLAN/` are history.

## License

Copyright 2026 Okto Labs. Elastic License 2.0 with an addendum about hosted services, competing services
and branding, the same as Okto Nexus. The [LICENSE](https://github.com/OktoLabsAI/okto-nexus-connector/blob/main/LICENSE) is what counts.
