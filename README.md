# Okto Nexus Connector

Let a Nexus on another computer use the harnesses of this one: Claude Code, Codex, Antigravity and Pi. The CLI makes the connection; the daemon keeps it and runs the harnesses through Core.

## Install

Python 3.11 or newer is required. This checkout is `0.0.19` and requires `okto-nexus-connector-core==0.0.20`.

Install the published release with `uv tool install okto-nexus-connector` or `python -m pip install okto-nexus-connector`.

From a checkout, using the included Core wheel:

```sh
python -m pip install --find-links vendor/wheels ".[keyring]"
okto-nexus-connector --version
okto-nexus-connector doctor
```

For supplied release wheels, install the exact Core wheel and Connector wheel with pip. After an upgrade, stop and start the daemon so it loads the new code.

Windows, Linux and macOS have platform-specific execution backends. Native execution still requires a successful containment preflight and a qualified harness installation. Discovery alone does not prove runtime readiness.

## Connect this computer to a Nexus

This is the usual way, for macOS and Linux with Nexus 0.5.0 or newer. Install and sign in to your harnesses first.

1. In Nexus, open **Agents** and select **Connect a computer**. It shows this command with its address:

```sh
okto-nexus-connector connect 192.168.0.146:8210 --name studio
```

2. Compare the code of both screens, answer `y` here and select **Allow** in Nexus.
3. In Nexus, choose this computer when you create an agent. Its folders, sessions, models and terminals appear there.

Without `--name`, Nexus chooses a name. The connection comes back by itself and never stops trying. Use `status` to see it, `reconnect` to try now, and run the same command again for another name or address. More in the [CLI guide](docs/cli.md#connect-this-computer-to-a-nexus).

## Connect one agent with its key

Use this way on Windows, or when an agent needs time limits and approvals for its work.

1. In Nexus, create/select the agent, obtain its canonical agent key and select **Remote** execution.
2. On the computer that will run the harness, install the harness and complete its provider login.
3. Check the server address, then run the wizard:

```sh
okto-nexus-connector reach --server http://192.168.0.146:8202
okto-nexus-connector connect --server http://192.168.0.146:8202 --agent claude-coder
```

Replace the address and agent name with your values. `--agent` is a name/hint, not a credential. The CLI requests the canonical agent key through hidden input. On another computer, `127.0.0.1` means that other computer, not the Nexus server.

4. Review the current project and recommended installation. Choose an installation only when several match, and select the Nexus workspace when necessary. Defaults preserve harness settings and request 60 minutes/20 actions with Nexus tool approval. Use `--customize` to edit preferences. On Windows, optionally choose startup at user login in the same review, then confirm submission. Version/protocol checks and host registration start after confirmation; keeping the current service mode preserves on-demand use.
5. Give the printed approval ID to the operator. On their authenticated client, they can run `okto-nexus operator approval APPROVAL_ID --profile NAME --decision approve`. The CLI can exit while the daemon completes setup asynchronously. See [terminal approval](docs/connection-configuration.md#operator-decision-from-another-terminal).
6. Check the connection, then send a message through Nexus Meta-harness:

```sh
okto-nexus-connector status
okto-nexus-connector logs --errors
```

`CONNECTED` confirms the connection. A running daemon, an approved request, or a successful `reach` alone does not confirm that the harness can execute a turn.

On later visits, run `okto-nexus-connector connect` in the same project. It reuses
the saved Server, identity, key and request, checks current binding approval, and
starts/reuses the daemon without repeating setup. Use `--identity ALIAS` or
`--request-id ID` to select explicitly. Revoked or changed scope requires resolution;
reconnect does not renew execution grants.

## Documentation

- [CLI usage guide](docs/cli.md): identities, daily operations, automation, proxy and cleanup.
- [Complete command reference](docs/cli-reference.md): every command, argument and required flag.
- [Connection wizard and JSON](docs/connection-configuration.md): execution location, imports and resuming setup.
- [Harness parameters](docs/harness-configuration.md): model, reasoning and native settings.
- [Troubleshooting runbook](docs/runbook.md): status meanings, failures and recovery.
- [Architecture](docs/architecture.md) and [threat model](docs/threat-model.md): internal design.

User-facing guides describe the current source tree. Documents under `plans/`, `FIX_UPDATE_PLAN/` and the original implementation plan are historical design/evidence, not current CLI instructions. Features in a checkout may require installing that checkout before use.

## Development

```sh
python -m pip install --find-links vendor/wheels ".[test]"
python -m pytest -q
python tools/generate_cli_reference.py
python -m build
```

## License

Elastic License 2.0 with the Okto Labs SaaS/Branding Addendum. [LICENSE](LICENSE) is authoritative and matches the Nexus license. See [CONTRIBUTING.md](CONTRIBUTING.md) for branch and review rules.

## Global harness MCPs

See [MCP inheritance](docs/mcp-inheritance.md) for host-local MCP configuration,
agent/global policy inheritance and version requirements.
