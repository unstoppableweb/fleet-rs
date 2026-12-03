# Security policy

fleet is experimental early software (see the [README](README.md)). It runs
coding agents on your machine with the permissions you give them, and it
stores credentials for MCP servers and account proxies. Please report
security problems privately so we can fix them before they are public.

## Report a vulnerability

Do **not** open a public issue, discussion or pull request for a security
problem.

Use GitHub's private vulnerability reporting:

1. Go to the repository's **Security** tab.
2. Click **Report a vulnerability**.
3. Fill in the form.

<!-- Maintainers: turn on private vulnerability reporting (Settings, Code security) before the repository is public; without it these steps fail. If you choose an email address instead, replace the steps above with it. -->
Contact for reports that cannot use GitHub: _not set yet_.

If the **Report a vulnerability** button is missing, open a public issue that
asks for a private contact. Put no details of the problem in that issue.

Include:

- the fleet commit you tested (`git rev-parse HEAD`) and your OS;
- which part is affected (for example `fleetd`, the CLI, the MCP server, the
  gateway, the desktop app, or a harness adapter);
- the steps to reproduce, and what an attacker can do;
- a proof of concept, if you have one.

Never send real tokens, keys or private transcripts. Use test credentials.

## What to expect

- We confirm that we received the report.
- We investigate, and we tell you whether we accept it.
- We fix accepted issues on `main` and publish an advisory when the fix is
  available. We credit you in the advisory unless you ask us not to.

There are no release branches. Only the latest `main` gets fixes.

## Scope

In scope: the code in this repository, including the daemon's socket
authentication, the loopback HTTP endpoints (MCP and the gateway), secret
storage, permission and approval handling, and process supervision.

Out of scope: vulnerabilities in the agent CLIs that fleet runs (Claude Code,
Codex, ACP agents) and in third-party services. Report those to their
maintainers.
