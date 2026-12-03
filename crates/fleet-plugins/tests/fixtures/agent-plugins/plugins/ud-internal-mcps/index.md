# Demo MCPs

Demo MCP server bundle with stdio servers for test environments.

This plugin holds only MCP server definitions, so a runtime can attach the tools when it installs the plugin.

## Included MCP Servers

- `demo-notes-mcp-staging`
- `demo-notes-mcp-sandbox`
- `demo-notes-mcp-prod`
- `demo-files-mcp-test`
- `demo-files-mcp-prod`

## Requirements

- Node.js and npm.
- A checkout that defines the `demo-notes-mcp` and `demo-files-mcp` scripts.

## Local Validation

```bash
npm run demo-notes-mcp -- stdio --env=sandbox
```
