# Plugins, endpoints and importing (fleet CLI)

Deeper notes for `fleet-cli`. Everything here is a thin client of the daemon.

## Plugins and marketplaces

A **plugin** bundles skills, slash commands, agents and MCP servers. fleet ingests
plugins in Claude, Codex, agent-plugins or Antigravity layout into a content-addressed
catalog and prepares them for supported harnesses. The catalog key is the
manifest name; adding a name again replaces it, except the reserved built-in
`fleet-tools` (updated with fleetd, never externally replaced or removed).

```bash
fleet plugin add ~/code/my-plugin                      # a directory ...
fleet plugin add https://github.com/org/repo.git --rev v1 --subdir plugins/x   # ... or a git URL
fleet plugin add-marketplace https://github.com/org/agent-plugins.git --preview # what it holds; adds nothing
fleet plugin add-marketplace https://github.com/org/agent-plugins.git --only ud-rust --only ud-perf
fleet plugins                                          # list the catalog (including built-ins)
fleet plugin list                                      # the same catalog (SOURCE shows where from)
fleet plugin skills ud-rust                            # skills, commands, agents, MCP servers and extension
fleet plugin update ud-rust                            # re-read from its recorded source (--all for every plugin)
fleet plugin usage ud-rust                             # which project defaults and sessions select it
fleet plugin approvals                                # local person only, all current approvals, newest first
fleet plugin rm ud-rust                                # also removes it from every selection
```

- Plugins can run programs with the person's rights. The text output of `plugin add`,
  `add-marketplace`, `update` and `import canopy` says so in one sentence. `--json` does not.
- Hooks: Claude can run a plugin's hook files with the person's rights. Codex and
  sessions of the built-in `claude-acp` preset get the files, but Fleet does not know
  if they run them. Other agents get no hooks.
- `--preview` shows an EFFECT per plugin (`new`, `unchanged`, `replaces`). `--only` is
  all-or-nothing: if any named plugin is missing, nothing is added. `--preview` and
  `--only` cannot be combined. `--rev` and `--subdir` apply to git sources only.
- A git source is cloned each time (preview, then add, fetches twice).
- Discovery prefers agent-plugins source roots over generated copies. An explicit
  Claude marketplace list supplies the roots if no source roots exist, limits
  additional native Antigravity plugins to listed paths, and suppresses fallback
  discovery even when no listed entry matches. Marketplace source paths use
  forward slashes; an empty or `./` source refers to the marketplace root, and
  Windows rejects drive prefixes, colons, backslashes, and leading slashes.
  Without a list, discovery checks for native plugins at the top level and under
  `plugins/`. A matching generated Claude copy with a native manifest does not
  replace its authored source. A standalone plugin is read from its root, not
  its manifest folder.
- Preview shows candidates with duplicate manifest names as skipped. Name checks
  ignore ASCII letter case, including checks against the catalog and the reserved
  `fleet-tools` name. Add refuses an ambiguous selection and
  leaves the catalog unchanged. Preview the marketplace, then use `--only` for
  unambiguous names or `fleet plugin add` to choose a specific source.
- A local entry updates only if its recorded source root still resolves to the
  same path. For an older entry without a source root, fleet checks the recorded
  plugin path instead. If `fleet plugin update` asks you to re-add it, use
  `fleet plugin add-marketplace <src> --only NAME` from the original marketplace,
  or `fleet plugin add <dir>` for a directly chosen plugin. Verify the source
  before re-adding it.
- Run `fleet plugin usage NAME` before `plugin rm` to see who is affected; live sessions
  keep their loaded copy until their next turn.
- Removing an imported Canopy wrapper preserves its files under
  `$FLEET_HOME/imports/canopy/.retired-<uuid>/`. Fleet skips these folders
  during import. You may remove them by hand when you no longer need them.
- By default, Fleet keeps an unpinned root until its modification time is at least 24 hours old.
  A path in a prompt does not pin the root.
- A plugin that is turned off or updated is not loaded any more, but its old folder
  stays readable for at least 24 hours by default. "Off" does not mean "deleted".
- VERSION `unreadable` in `fleet plugin list` marks a stored entry that Fleet cannot read.
  Fleet refuses its update, replacement and import. The person can remove it with
  `fleet plugin rm` and the exact name. Its files stay; a folder `imports/canopy/<name>`
  can hold the only copy of the source, so keep it. A new session that
  selects the plugin is refused. An existing session runs without it, and the chat says so at
  the start of each turn.
- `fleet plugin skills` marks a valid extension as `executable`. In JSON,
  `inventory.extension` gives its ID, `executable: true`, and sorted `grants`.
  Older entries can omit `grants`. Fleet omits the extension field if there is no
  valid extension. A refusal adds one fixed warning. The rest of the plugin
  stays available.
- A root file named exactly `fleet-extension.toml` opts in to extension handling.
  Without that file, Fleet treats `extension.wasm` as an ordinary asset.
- A native Antigravity plugin has `plugin.json` or `.antigravity-plugin/plugin.json`.
  A native-only plugin supplies only its selected skills to Antigravity sessions.
  Other harnesses skip it. Fleet does not run MCP servers or hooks declared in a
  native Antigravity manifest.
- In JSON catalog entries and marketplace previews, `layouts` lists only `claude`,
  `codex` and `source`. `agy_layout: true` marks a native Antigravity layout.
  A native-only plugin has `layouts: []`. If `agy_layout` is absent, it is false.

### Selecting plugins

A selection contains enabled plugins, disabled skills, managed MCP servers and
separate extension approvals. It exists at two levels:

```bash
fleet project plugins app                               # show the project default (for NEW sessions)
fleet project plugins app --enable ud-rust --disable-skill ud-rust:rust-docs
fleet project plugins app --only ud-rust,ud-perf        # replace the default with exactly these
fleet project plugins app --none                        # no default plugins (MCP servers stay)
fleet project plugins app --enable-mcp github           # a managed MCP server for new sessions

fleet session plugins <ses>                             # show a session's selection and generation
fleet session plugins <ses> --enable ud-perf            # add for this session
fleet session plugins <ses> --enable-skill ud-rust:rust-docs
fleet session new ... --plugin ud-rust,ud-perf          # at creation: replaces the project default
fleet session new ... --no-plugins                      # at creation: none
fleet session plugins <ses> --disable-mcp github        # managed MCP server off for this session
fleet session new ... --mcp-server github               # at creation: replaces the project's MCP servers
```

Flags (both commands): `--enable P`, `--disable P`, `--enable-skill P:S`,
`--disable-skill P:S`, `--enable-mcp NAME`, `--disable-mcp NAME` (repeatable), `--none`,
`--only P1,P2`. `--none` and `--only` exclude the other flags and replace the plugins only;
the managed MCP servers are kept. `P:S` names a skill, command or agent of plugin `P`.
`fleet session new --mcp-server NAME` (repeatable) sets a session's MCP servers at
creation, independently of `--plugin`.

**Extension consent (person only).** Agents cannot approve, change mode or disable
an extension. Ask the person. Installation and `--enable` do not grant consent.
The store upgrade for extension approvals makes earlier approvals stale once.
Only the person can approve the current content again for each project or session.
The person can use these repeatable flags on `fleet session plugins` and
`fleet project plugins`. Do not combine them with `--none` or `--only`.

- `--enable-extension ID:DIGEST:GRANTS:MODE` approves the reviewed member.
  Read `fleet plugin skills <plugin>` first. Use the complete root SHA-256 and all
  manifest grants, even for a restricted mode. Separate grants with `+`. Use `-` for none.
  If grants are unknown, the person must update the plugin and review it again.
  If a stale approval would allow a new operation, the CLI refuses the entire change.
  This includes a new grant with `declared`. The first choice keeps only the previous
  operations that remain available. The second removes the approval, then approves
  all current grants. Both choices keep saved lists.
- `--extension-mode ID:DIGEST:GRANTS:MODE` changes a current approval.
  `declared` uses the manifest grants. `tools_only` requires `tools`.
  `panel_only` requires `ui.session_panel`.
- `--disable-extension ID` removes only the approval. A changed digest or grant
  makes an approval stale. A different source also makes the approval stale,
  even for identical content. Review the current member before enabling it again.

For example, the person can use `fleet session plugins <ses> --disable-extension notes`.
`fleet plugin approvals` reads all pages without marking rows seen. It shows the
time, caller class and source. Text shows session IDs beside titles. JSON puts
the known requesting session ID in `approval.session`. The notice reports a change but
does not prove who made it. A project change does not revoke ready session copies.
`fleet project plugins <project> --disable-extension ID` reports copies with the
plugin on and off (`copies` in JSON). The list includes both. Text quotes titles.
One snapshot supplies all pages. `--json` returns an object, not an array.
Read `rows`, `session_totals` (on, off) and `unseen`. Each project row has
`session_copies` for that extension, with a pending count if any copies are pending. Without `extensions.copies`, the command
omits these counts and writes a notice to stderr. Without snapshot support,
the command accepts only a complete first page. Otherwise it shows no rows
and says that it works after the person restarts Fleet.
Text counts stale approvals separately. It names up to five approvals and their projects or sessions, then gives the remaining count.
Older daemons give only the count. Use the review commands shown after the count.
A Fleet update or an extension change can require another review. JSON lists only current approvals.
With `extensions.approval_snapshot`, a list over 16,384 rows, 16 MiB total or
64 KiB per row returns no rows. The error gives the limit and the amount found.
The project command above removes the project approval and pending session copies.
The list marks a copy `pending` until an Idle successfully settles the copy. JSON uses `approval.pending_from`.
`fleet plugin rm <name>` removes the plugin and its approvals everywhere.
If Fleet reports saved lists, stop. Tell the person the number of lists.
Only the person can confirm with `fleet plugin rm <name> --delete-lists`.
This deletes all lists under that name, including later saves and reinstalls.
Disabling a plugin keeps its lists. A new approved version from the same
source can read them. Fleet compares the stored sources exactly. If an add
conflicts with saved lists, use the original source. Do not delete the lists.
If both lists are busy, wait and retry. If a list has closed, load it again.
`--no-plugins`, `--none`, `--only` and ordinary toggles keep consent. Only an
effective plugin can use it. An approval alone does not run code.
New project sessions, forks and delegated children copy current project approvals
at admission. A resume uses the saved session choices. A checkout path alone
does not give consent. JSON omits `extensions` when the selection has no approvals.
An approval with an unknown field or mode is inactive. Only a person can use
`fleet project rm` while the project has any extension approval, even an inactive
or stale one.

- A project default applies to **new** sessions. A change can remove pending approval copies during opening.
- Fleet stores a session change at once. A running turn continues with its current configuration.
  Claude managed MCP changes stay pending until restart or park. This includes catalog removal, credential clearing, or a per-session disable.
  The CLI and GUI use a general pending label
  until the harness has caught up. The composer's command list
  (`fleet session commands <ses>`) follows the stored selection immediately and
  overlays only plugins that the harness can load.
- Disabling a skill does not disable separately selected skills nested under it.
- Claude can add plugin directories in place. Replacing or removing a loaded
  directory (including a skill toggle) or changing plugin MCP servers requires
  restart and resume. A new environment or header value of such a server is a change, too.
  A busy session keeps its old plugins and reports a notice.
- If a live plugin reload times out, Fleet must restart the agent before sending. If it refuses the send, retry after background
  work and delegates finish, or stop and resume the session. If the session cannot
  resume, stop it and start a new one.

## The account proxy (`fleet proxy`)

fleet connects to **one** account proxy ([CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI),
"CPA", which pools accounts): a base URL plus an optional client key given as a
**reference**. This is the simple way to route agents through it; the endpoint profiles
below are the general mechanism it builds on.

```bash
fleet proxy set --url https://proxy.example.com --key-ref env:CPA_KEY   # check, then save
fleet proxy set --url http://127.0.0.1:8317                             # a proxy that wants no key
fleet proxy show          # same as bare `fleet proxy`: url, source, key reference, routes, last check, models
fleet proxy test          # check the displayed connection and refresh default route catalogs
fleet proxy rm            # forget the connection
fleet proxy show --json   # the connection as JSON; `null` when none is saved
```

- `--url`: the proxy's address; plain `http://` only for this machine. `--key-ref` takes
  `env:NAME` (read from the **daemon's** environment), `file:PATH` (mode 0600) or
  `keychain:SERVICE/ACCOUNT`, never the key itself: any other value is refused before the
  daemon is contacted, and the error does not repeat it. Omit it for a proxy without keys.
- `set` first does `GET <url>/v1/models` with the key and saves **only when that is ok**; a
  failed `set` prints `nothing was saved` and leaves the current connection as it was.
  `set` and `test` exit 1 when the check fails (also with `--json`, which prints the check).
  `test` errors when no connection is configured or saved. With named config connections,
  it also refreshes each harness default's connection. It reports the displayed connection's result.
  `show` names Antigravity when that connection is its default, not all ACP agents.
- **Nothing re-probes on its own, and a rejected key is never retried.** CPA bans an address
  for 30 minutes after 5 wrong keys (and the ban rejects the right key too). After
  `unauthorized`, fix what the reference points at, then run `fleet proxy test` once. Do not
  loop `set`/`test` on a failure.
- Failure kinds (printed as `check: <kind>` with one line of advice, and in `--json` as
  `check.failure`): `bad_url`, `dns`, `refused`, `tls`, `timeout`, `not_proxy`,
  `unauthorized`, `blocked` (the server banned this address; wait 30 minutes),
  `credentials` (the key reference could not be read by the daemon), `server_error`,
  `other`.
- A saved connection derives the endpoint profiles `cpa-claude` (Anthropic Messages),
  `cpa-codex` (OpenAI Responses) and `cpa-chat` (OpenAI chat-completions, for ACP agents;
  never a default). New Claude and Codex sessions route through it unless config.toml says
  otherwise; the models it serves appear in the harness model lists. `fleet endpoint list`
  shows the connection name in its PROXY column.
- A connection declared in `config.toml` (`[[account_proxy]]`) shows with source `config`;
  `set` and `rm` are refused ("defined in config.toml; edit it there"); `test` works and
  refreshes its models. While it exists, a stored connection is ignored.

## Endpoints

An **endpoint profile** is a route a harness's model traffic goes through: an account
proxy ([CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI) pooling accounts), or a
generic gateway for an Anthropic-, OpenAI-, or Gemini-compatible API. Default routing is set in
`$FLEET_HOME/config.toml` (`[[account_proxy]]` plus `[claude] account_proxy = "name"`,
`[codex] account_proxy = "name"`), which creates the read-only profiles `<name>-claude`,
`<name>-codex` and `<name>-chat` (for example `cpa-claude`, `cpa-codex`, `cpa-chat`). The daemon reads the config
at start-up.

`[antigravity] account_proxy = "name"` opts the already enabled `antigravity`
ACP preset into a named `[[account_proxy]]` connection via `<name>-gemini`.
Gemini API-key mode has a Gemini-only model list and different defaults. Use
`--no-endpoint` on a new session for native sign-in; the two modes cannot share
an existing conversation. Removing the config switch removes the derived
Gemini profile; sessions that recorded it cannot resume until it is restored.
Use a current fleet client to list Gemini profiles. Older clients still list
the endpoint APIs they understand.

```bash
fleet endpoint list                                    # stored + config profiles
fleet endpoint test cpa-claude                         # one GET /v1/models: status, proxy version, models, a hint on failure
fleet endpoint add mygw --api openai-responses --url https://gw.example/v1 \
  --auth bearer --secret env:MYGW_KEY --via gateway    # create or update a stored profile
fleet endpoint add mygw2 --api anthropic --url http://127.0.0.1:9 --header X-Team=infra
fleet endpoint rm mygw
fleet session new --harness claude --worktree app/x --endpoint cpa-claude --prompt "..."
fleet session new --harness claude --worktree app/x --no-endpoint   # skip the default route
fleet session set <ses> --endpoint cpa-claude            # change auth on the same conversation
fleet session set <ses> --no-endpoint                   # native sign-in, bypass defaults
fleet session route <ses>                              # requests, rejections, serving accounts
```

- `--api`: `anthropic`, `openai-responses`, `openai-chat`, `gemini`. For `gemini`, pass
  the URL before `/v1beta`; `endpoint test` sends `GET /v1beta/models`.
  Antigravity requires `--via gateway`. `--auth`: `none` (default),
  `bearer`, `api-key`. `--via`: `gateway` (default; the harness only ever sees a loopback
  route, never the real key) or `direct` (the harness gets the real URL and key).
- `--secret` takes a **reference**: `env:NAME` (read from the daemon's environment),
  `file:PATH` (mode 0600, regular file, first line) or `keychain:SERVICE/ACCOUNT` (macOS).
  The value is never sent to, stored by or logged by fleet. Do not pass a raw key.
  Static `--header` values are stored as written: not for credentials.
- Gateway `--secret`, proxy `--key-ref`, and the `client_key` and `management_key`
  fields in `[[account_proxy]]` cannot use `env:` with these reserved process names:
  `FLEET_SESSION_HOME`, `FLEET_SESSION_CREDENTIAL`,
  `FLEET_ENDPOINT_API_KEY`, `PATH`, `HOME`, `CODEX_HOME`, `USER`, `SHELL`, `TMPDIR`,
  or `LANG`. On Windows, matching ignores ASCII letter case and also reserves
  `FLEET_SESSION_ID`, `LOGNAME`, `LC_ALL`, `LC_CTYPE`, `TERM`, `TZ`, `SYSTEMROOT`,
  `WINDIR`, `SYSTEMDRIVE`, `COMSPEC`, `PATHEXT`, `TEMP`, `TMP`, `USERPROFILE`,
  `HOMEDRIVE`, `HOMEPATH`, `APPDATA`, `LOCALAPPDATA`, `PROGRAMDATA`,
  `PROGRAMFILES`, `PROGRAMFILES(X86)`, `COMMONPROGRAMFILES`, `OS`,
  `NUMBER_OF_PROCESSORS`, and `PROCESSOR_ARCHITECTURE`. A switch to a profile with
  one of these references is refused and leaves the current selection unchanged.
  `fleet endpoint test` also refuses direct profiles with these references.
- Codex, Claude (including model discovery), and ACP do not inherit daemon variables
  named by a gateway credential or a proxy client or management key, even for sessions
  with no endpoint. Explicit session assignments still apply. ACP also keeps explicit
  agent or preset values unless the session overrides them.
  After removing or changing every entry that names the variable, normal
  inheritance returns after the person restarts Fleet.
- A session picks its route once per open. A resumed session gets a fresh route from its
  recorded profile, or native sign-in when none is recorded; defaults are not reapplied.
  `session set --endpoint` (name or id) and `--no-endpoint` change that selection on a
  settled, resumable session. Use either flag alone; settings flags cannot be combined
  with it. A changed selection parks a live idle agent (it must be parkable without
  background work); parked/stopped sessions stay cold. The next message resumes the same
  conversation with the chosen auth. Selecting the current endpoint does not
  restart the harness. `--no-endpoint` records the opt-out even if the route is
  already native. Only the person, as verified by the daemon, can change to an
  endpoint or clear a native choice. An agent within reach can select native sign-in.
  A successful live switch resets usage warnings from the previous endpoint.
  Antigravity delegates stay native if any ancestor chose native sign-in,
  even through another harness. A legacy ancestor with no endpoint and no
  recorded choice also keeps them native. Fleet checks the lineage again at
  driver open. A queued delegate that switches to native drops inherited proxy
  model and effort settings but keeps explicit settings. It uses native defaults
  for omitted settings. Fleet refuses to reopen a cold delegate with a
  conflicting proxy route. Start a new delegate instead. A later ancestor opt-out does not move
  live descendants: they keep their route until they end or the person stops them.
  Setting `[antigravity] account_proxy` is the user's daemon-wide opt-in. An
  independent root that an agent creates uses that default, not the creator's lineage.
- `session route` prints "no live gateway route" for a session that was not routed or is
  parked. For an account proxy it lists which proxy accounts served the chat; a
  durable `account_transition` transcript item records each move with its timestamp
  and account IDs. `session route` JSON includes `observation_drops` when
  delivery exceeds its five-millisecond deadline. Only older daemons emit the `account_proxy_switch` notice.
- `endpoint list` has a PROXY column naming the account-proxy connection a profile
  comes from (`-` for the others) and a DEFAULT column: `claude`, `codex`, or
  `antigravity` for defaults. `-` means no default. JSON uses `default_for_agents`
  for defaults that apply to an individual agent rather than its whole family.
- `endpoint test` exits non-zero on failure and prints `proxy version`, `models: N (first
  ids...)` and, on failure, a `hint:` (unreachable, timeout, unauthorized, not found,
  server error). A wrong URL shows as unreachable (host, port or scheme) or "not found"
  (use the proxy root; only OpenAI-style profiles end in `/v1`). An older daemon prints
  only the status line.
- Config-file profiles are read-only and win a name clash with a stored one.

## Importing from Canopy

`fleet import canopy` reads another tool's data directory and brings pieces into fleet.
It is **read-only on Canopy** and a plan comes first.
Discovery checks `~/.canopy` and `~/.unstoppable-code`, each with `-rc`, `-dev`
and `-internal` variants, plus `$CANOPY_DATA_DIR` and any explicit `--from` root.
Import from Canopy is not available on Windows yet.

```bash
fleet import canopy                      # the plan: what Canopy holds, what fleet has, per item state
fleet import canopy --list --json        # same, machine-readable (with several installs: the installs)
fleet import canopy --from ~/.canopy-dev # name the data directory when more than one is found
fleet import canopy --skills --mcp --dry-run          # preview a selection, change nothing
fleet import canopy --projects --attach-worktrees     # all NEW projects, then attach their existing worktrees
fleet import canopy --projects app-one app-two        # only the named projects (name or id)
fleet import canopy --all                # everything the app would pre-select
```

- `--from DIR` (alias `--canopy-home`) is the Canopy directory. The global `--home` is
  fleet's own data root: do not confuse them.
- With no selection flag the command shows the plan and stops. A selection flag
  (`--projects`, `--plugins`, `--marketplaces`, `--skills`, `--mcp`), each optionally
  followed by names, imports those kinds: with no names, every item in that kind that is
  new; with names, only those. `--all` selects new projects, skills, MCP servers and the
  plugins you selected in Canopy; it never includes marketplaces or MCP migrations.
  `--mcp` includes `mcp_server` and `mcp_migration` items; name a migration id
  from the plan to migrate one specific wrapper plugin.
- Per item states in the plan: `new`, `in fleet` (already imported; `already_imported` in JSON),
  `conflict`, `unavailable`.
  Re-running is safe: an imported item shows as `in fleet` and nothing
  changes. A failure is reported on that item only; the batch continues.
- Projects: a checkout you made is mirrored; a clone inside Canopy's own directory
  becomes a project on its `origin`, seeded from Canopy's clone so nothing is downloaded.
  `--attach-worktrees` attaches the worktrees Canopy lists (it never scans your repo).
  Canopy's checkouts are only read. A worktree Canopy's user named keeps that name as its
  fleet label when it is newly tracked (`fleet wt label` changes it; never overwritten).
- Skills become small **wrapper plugins** under `$FLEET_HOME/imports/`
  (`canopy-custom-skills`, ...). Content is copied; nothing keeps pointing at Canopy.
  If a wrapper folder exists without a catalog entry, scan reports a conflict.
  Inspect the folder, move it aside and rescan before importing.
- MCP configurations become managed server records, carrying `source: import`
  provenance. Enable them afterwards with `fleet project plugins --enable-mcp NAME`
  or `fleet session new --mcp-server NAME`.
- **Secrets are never copied.** Every environment/header value and bearer token
  becomes an unfilled slot. Supply it with `fleet mcp-server secret set`.
  OAuth imports keep the public client id, scopes and fixed callback; run
  `fleet mcp-server login NAME` to sign in. Endpoint overrides are omitted with
  a note. A credential in arguments makes the item unavailable; add that server
  manually with the secret in an environment slot.
- `mcp_migration` items explicitly replace older importer-created `canopy-mcp-*`
  wrappers. Whole-value placeholders become `env:` references. One atomic
  transaction creates the server, rewrites every enabled project/session selection
  (plugin off, server on), and removes the plugin catalog entry. Live sessions
  settle at the next turn. A missing Canopy config (auth unknown), `Basic ${...}`
  or an argument placeholder makes migration unavailable and changes nothing.
  `--dry-run` also changes nothing. Non-importer plugins are never migrated.
- Not imported: chats and transcripts, account-proxy settings, default plugin selection
  (which plugins are *on*), automations.
- A name already in the catalog that the importer did not create is a `conflict`: the
  item is skipped and the existing plugin or managed server is never replaced.
- Ask the user before importing items they did not select; the plan is the place to let
  them choose.


### Gateway request buffers

In fleetd `config.toml`, `[gateway] max_request_mib` (default 8) bounds each
request held for replay or cache-control rewriting. Larger requests stream
through once without retries, including unknown/chunked lengths. Required
`strip_cache_control` routes instead return `413 rewrite_request_too_large`:
increase this setting if that upstream needs large requests rewritten, and
raise `max_buffered_mib` to at least **4 times** `max_request_mib`. Unknown-length
requests reserve the full configured limit even when the actual body is small
(four times it for rewrites); retry routes need a budget at least as large as
the limit to retain replay. The shared budget is capped just under 4 GiB (`u32::MAX` bytes). A smaller budget
intentionally streams retry-only requests once; impossible rewrite reservations
return 503 with a message naming `max_buffered_mib`, not a promise that waiting
will make them fit.
`max_buffered_mib` (default 256) is the shared buffer budget; requests that cannot
reserve stream once (required rewrites return `503 gateway_busy`).
`request_body_timeout_secs` (default 60) bounds buffered uploads (408 on timeout).
