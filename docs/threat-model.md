# Threat model — okto-nexus-connector (plan C00.4)

Assets, boundaries and the honest limits of what this application can
and cannot protect against. There is **no Nexus user entity** anywhere:
the OS account running a service is only a local permission boundary.

## Trust boundaries

```text
Nexus Server ─(R4 HTTPS / ticketed WSS)─ daemon ─(Core native protocols)─ harness
     │                                        └─(IPC, per-user token)─ CLI/TUI
     └─(direct HTTP, capability)─ harness MCP client (no connector in path)
```

| Boundary | Mechanism | Residual risk (stated honestly) |
|---|---|---|
| OS account → daemon | Per-user state dir (0o700 / user-profile ACL), lock with process birth token, IPC hello-token | A malicious process under the **same OS account** can read the vault and control the daemon; this is the trust domain, not a bug we can fix in-process |
| Daemon → Server | Canonical management identity, scoped executor tickets, exact R4 revision and redirect refusal; TLS when using HTTPS/WSS | HTTP/WS is allowed by the default server policy and does not encrypt credentials or traffic. Use HTTPS/WSS for transport confidentiality. A compromised Server can send authorized intents; Core still requires locally approved realization, qualified binaries and applied authority |
| Daemon → harness child | Core-owned argv (no shell), whitelisted environment, secret refs resolved per launch, Job Object/guardian containment | Provider sandbox ≠ account isolation; hooks in an approved provider home run with that consent only |
| CLI → daemon | Loopback/unix IPC with 256-bit token in a user-only file; unauthenticated peers are refused before any dispatch (TC-08) | Same-account local attackers are inside the domain |
| Journal/state at rest | User-only permissions; secrets only as references; redaction on every IPC/log/export surface | Disk compromise of the account equals domain compromise |

## A Nexus that uses this computer (`connect ADDRESS`)

```text
Nexus, port 8210 ─(TLS 1.3, pinned certificate, WebSocket)─ daemon ─ terminals and answers of the harnesses
                                                             └─(loopback HTTP, key per process)─ harness MCP client
```

The purpose of this connection is to give that Nexus the power of a terminal of this account.
It can open a harness in any folder that the account can read, list folder names and sessions,
and write the files that a person attached to a message. A Nexus that somebody else controls is therefore
a compromise of this account. The controls are about who gets that power:

- **First contact** — nothing is trusted before a person compared one code on both screens. The code covers
  the certificate of Nexus, the credential of this computer and one random number of each side. The computer
  commits to its number before it sees the one of Nexus, so each try of somebody in the middle succeeds once in
  about a billion, and Nexus stops the wait after 30 tries. Both sides ask the person: Nexus before it accepts the
  computer, and this command before it trusts Nexus. Until then, the command shows nothing that came from the other
  side, except a name that is valid.
- **Later contacts** — the daemon accepts only the pinned certificate, whatever the address, and sends its
  credential only after that check. Nexus keeps a digest of the credential. A person can remove each computer alone.
- **Local files** — `links.json` holds the credential and the environment of the harnesses, with access for the
  account only. Passwords of proxy addresses are not saved there. Another process of the same account can read it,
  as it can read the login of each harness.
- **Tools** — a harness gets a loopback address and a key that ends with its process, not the credential of the
  computer. Nexus runs each call as the agent of that process and refuses an agent of another computer.
- **No inbound port** — the daemon only opens connections. The gateway of the tools listens on the loopback address.

## Threats considered

- **Credential scavenging** — no scanning of files/keychains; import is
  explicit; entries from MCP configs require origin match + explicit
  selection (TC-04/TC-05).
- **Hint/payload spoofing** — the Server derives `agent_id` from the key;
  client hints are compared, never trusted (AGENT_ID_MISMATCH abort).
- **Ticket/capability theft** — derivative credentials have explicit audiences
  and Server/executor/session scopes. They cannot substitute for canonical agent
  identity; tickets are not placed in URLs, logs or the ordinary state journal.
- **Revocation races** — revocation invalidates tickets/lanes; the local
  lease fence (monotonic, rollback-fenced) bounds offline authority; no
  auto-renewal can resurrect a rotated canonical key.
- **Hostile config** — path traversal, foreign MCP entries and hooks fail
  closed; owned-entry edits require exact predecessor match (CAS);
  concurrent edits produce drift errors, not overwrites.
- **Resource exhaustion** — bounded IPC frames/connections, finite event
  queues with an urgent budget, journal quotas with critical reserve;
  saturation reports honestly instead of dropping terminals silently.
- **Uncertain-effect replay** — operation IDs are durable before effects;
  duplicates return known receipts; conflicts raise; unknowns never
  auto-retry (A.9).
- **Process spoofing** — PID alone is never identity: readiness requires
  the process birth token and a live authenticated IPC ping (C02.1).
- **Observation spoofing/drift** — passive discovery does not execute providers.
  Explicit version probes use Core containment and a sealed environment. Retained
  observations bind full candidate evidence, Core version and platform; changed
  bytes/configuration invalidate reuse. A version or READY technical assessment
  is not execution authorization.

## Out of scope / not promised

- Protection against the OS account itself (same-user malware).
- Hardware attestation or clone discrimination beyond journal CAS and
  generations (A.12: no host identity claims).
- Exactly-once external effects; MCP termination or proxying (there is
  none); surviving logout/boot without a qualified service manager.
