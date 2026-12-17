# Built-in MCP server

The API exposes a stateless streamable MCP endpoint at `POST /v1alpha/envs/{id}/mcp` serving
built-in tools. Outside the `ate-env` atespace, add `?atespace=<name>` to the URL. Each request
carries the caller credential (`Authorization: Bearer <token>`, an OIDC ID token, or a client
certificate); the examples read the static token from `SUBSTRATE_ENV_AUTH_TOKEN`. With
`--authz-policy-file`, the caller's principal must be bound to the `atespace` query parameter
(default `ate-env`), and a non-DNS-label `id` or `atespace` gets 400 before the policy lookup. Leave
the header out for an `ate-env-api` deployed with `--insecure-no-auth`.

## Available Tools

| Tool | Category | Description |
| ---- | -------- | ----------- |
| `read_file` | Filesystem | Read a file |
| `write_file` | Filesystem | Create or overwrite a file |
| `shell` | Shell | Run a shell command line inside the environment |

## JSON-RPC Over HTTP

Clients communicate with the MCP server at `/v1alpha/envs/{id}/mcp` using JSON-RPC 2.0:

### Initialize

```bash
curl --cacert ca.pem --resolve ate-env-api.ate-env.svc:7777:127.0.0.1 \
     -X POST https://ate-env-api.ate-env.svc:7777/v1alpha/envs/dev1/mcp \
     -H "Authorization: Bearer $SUBSTRATE_ENV_AUTH_TOKEN" \
     -H "Content-Type: application/json" \
     -H "Accept: application/json, text/event-stream" \
     -d '{
       "jsonrpc": "2.0",
       "id": 1,
       "method": "initialize",
       "params": {
         "protocolVersion": "2025-11-25",
         "capabilities": {},
         "clientInfo": {"name": "curl", "version": "1.0.0"}
       }
     }'
```

### List Tools (`tools/list`)

```bash
curl --cacert ca.pem --resolve ate-env-api.ate-env.svc:7777:127.0.0.1 \
     -X POST https://ate-env-api.ate-env.svc:7777/v1alpha/envs/dev1/mcp \
     -H "Authorization: Bearer $SUBSTRATE_ENV_AUTH_TOKEN" \
     -H "Content-Type: application/json" \
     -H "Accept: application/json, text/event-stream" \
     -d '{
       "jsonrpc": "2.0",
       "id": 2,
       "method": "tools/list"
     }'
```

### Call Tool (`tools/call`)

```bash
curl --cacert ca.pem --resolve ate-env-api.ate-env.svc:7777:127.0.0.1 \
     -X POST https://ate-env-api.ate-env.svc:7777/v1alpha/envs/dev1/mcp \
     -H "Authorization: Bearer $SUBSTRATE_ENV_AUTH_TOKEN" \
     -H "Content-Type: application/json" \
     -H "Accept: application/json, text/event-stream" \
     -d '{
       "jsonrpc": "2.0",
       "id": 3,
       "method": "tools/call",
       "params": {
         "name": "shell",
         "arguments": {"command": "echo hello from mcp"}
       }
     }'
```
