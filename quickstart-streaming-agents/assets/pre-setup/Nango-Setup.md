# Nango MCP Setup for Confluent Streaming Agents Labs 1 and 3

This guide explains how to evaluate or integrate Nango's hosted MCP server with Confluent `quickstart-streaming-agents` Labs 1 and 3.

> Important: Nango's hosted MCP endpoint requires three HTTP headers for each request: an environment secret key, a provider/integration ID, and a user connection ID. Confluent Cloud's published `MCP_SERVER` connection syntax supports bearer/API-key/basic/OAuth authentication, but does not currently expose arbitrary static HTTP headers. Use the Nango option in this repo with a small header-injecting MCP gateway, not by pointing Confluent directly at `https://api.nango.dev/mcp`.

## Architecture

Nango exposes its hosted MCP service through Streamable HTTP:

```text
Confluent Streaming Agent / Flink SQL
  -> MCP connection
  -> https://api.nango.dev/mcp
       Authorization: Bearer <NANGO_SECRET_KEY>
       provider-config-key: <INTEGRATION_ID>
       connection-id: <CONNECTION_ID>
  -> Nango integration
  -> Authorized third-party API account
```

- `NANGO_SECRET_KEY`: An environment secret key managed in Nango. Keep it server-side.
- `provider-config-key`: The Nango integration ID, for example `github-getting-started`.
- `connection-id`: The Nango connection for the account on whose behalf the tool operates.

For a real multi-tenant product, the last two values must be resolved per tenant or per user. Do not hard-code a shared user connection in production.

## Prerequisites

- A free Nango account: <https://app.nango.dev/signup>
- Access to Confluent Cloud and the Lab 1 quickstart repository
- A supported integration, such as GitHub, Slack, Google Drive, or Gmail
- A tool or function enabled for the integration
- Confirmation that your Confluent MCP connection supports custom HTTP headers

## Step 1: Create a Nango Project

1. Sign in to the Nango dashboard.
2. Select your environment, typically `Development` for the lab.
3. Open **Environment Settings** -> **API Keys**.
4. Create or copy an environment secret key.
5. Store it in a local secret file; never commit it.

Suggested local variable name:

```bash
export NANGO_SECRET_KEY_DEV='replace-with-your-nango-secret-key'
```

## Step 2: Create an Integration

1. Open **Integrations** in the Nango dashboard.
2. Choose **Set up new integration**.
3. Select an API to test. GitHub is a low-risk starting point because Nango provides a starter integration named `github-getting-started`.
4. Complete the provider OAuth configuration if prompted.
5. Copy the integration ID, called the provider config key by the MCP endpoint.

Example:

```bash
export NANGO_PROVIDER_CONFIG_KEY='github-getting-started'
```

## Step 3: Authorize a Test Connection

1. In the integration, open **Connections**.
2. Select **Add Test Connection**.
3. Complete the provider authorization flow with a non-production test account where possible.
4. Copy the generated Nango connection ID.

Example:

```bash
export NANGO_CONNECTION_ID='replace-with-nango-connection-id'
```

The connection ID scopes tool calls to one authorized account. It is not a general API key.

## Step 4: Enable a Function or Tool

Nango exposes configured integration functions as tools. In the selected integration:

1. Open the **Functions** tab.
2. Enable a read-only function first, such as GitHub repository retrieval.
3. Note the function/tool name shown in the dashboard.
4. Test it from Nango's own tools or a local MCP-capable client before integrating it with Confluent.

Start read-only. Only enable write actions, such as posting messages or creating issues, after you have explicit authorization, idempotency controls, and audit logging.

## Step 5: Validate Nango Independently

Nango's MCP endpoint is:

```text
https://api.nango.dev/mcp
```

It uses Streamable HTTP and requires these headers:

```text
Authorization: Bearer <NANGO_SECRET_KEY>
provider-config-key: <INTEGRATION_ID>
connection-id: <CONNECTION_ID>
```

For a local MCP client that supports static headers, the conceptual configuration is:

```json
{
  "mcpServers": {
    "nango-github": {
      "url": "https://api.nango.dev/mcp",
      "headers": {
        "Authorization": "Bearer ${NANGO_SECRET_KEY_DEV}",
        "provider-config-key": "github-getting-started",
        "connection-id": "${NANGO_CONNECTION_ID}"
      }
    }
  }
}
```

Do not put real secret values into source-controlled JSON files.

## Step 6: Assess Lab 1 Compatibility

The original Lab 1 Zapier setup typically configures an MCP connection with an endpoint and bearer token. Nango also needs `provider-config-key` and `connection-id` headers.

Before editing Terraform, determine which path applies:

| Result | What to do |
|---|---|
| Confluent MCP connection supports arbitrary custom headers | Configure all three Nango headers and continue with the hosted MCP design |
| Confluent supports endpoint plus one bearer token only | Do not claim direct hosted Nango compatibility; add a proxy/adapter or choose a server with bearer-only authentication |
| You need per-user or per-tenant Nango connections | Build a tenant-aware MCP gateway that resolves and injects the two routing headers safely |

A static `connection-id` is reasonable only for a personal lab. It makes every agent invocation act through the same connected account.

## Step 7: Repository Deployment Inputs

The deployment script now includes **Nango MCP gateway** as a backend option for Lab 1, Lab 3, and `--lab all`.

For interactive deployment, run:

```bash
uv run deploy
```

Choose **Nango MCP gateway** when prompted for the remote MCP backend, then enter:

- `Nango MCP Gateway Endpoint`: a public HTTPS URL for your gateway
- `Nango MCP Gateway Bearer Token`: the token your gateway expects from Confluent

For automated deployment, set these values in `credentials.env`:

```bash
TF_VAR_mcp_backend='nango'
TF_VAR_nango_mcp_gateway_endpoint='https://your-gateway.example.com/mcp'
TF_VAR_nango_mcp_gateway_token='replace-with-gateway-bearer-token'
```

The gateway, not Terraform, should hold the raw Nango values:

```bash
NANGO_SECRET_KEY_DEV='replace-with-your-nango-secret-key'
NANGO_PROVIDER_CONFIG_KEY='github-getting-started'
NANGO_CONNECTION_ID='replace-with-nango-connection-id'
```

Validate the gateway configuration before deployment:

```bash
uv run validate mcp
```

## Step 8: Terraform Inputs for Direct Header Support

Add the following variables to the Lab 1 module only after confirming custom-header support:

```hcl
variable "nango_secret_key" {
  type        = string
  description = "Nango environment secret key used as MCP bearer authentication"
  sensitive   = true
}

variable "nango_endpoint" {
  type        = string
  description = "Nango hosted MCP endpoint"
  default     = "https://api.nango.dev/mcp"
}

variable "nango_provider_config_key" {
  type        = string
  description = "Nango integration ID used in the provider-config-key header"
  sensitive   = true
}

variable "nango_connection_id" {
  type        = string
  description = "Nango connection ID used in the connection-id header"
  sensitive   = true
}
```

Example `terraform.tfvars` values:

```hcl
nango_secret_key          = "replace-with-secret-key"
nango_endpoint            = "https://api.nango.dev/mcp"
nango_provider_config_key = "github-getting-started"
nango_connection_id       = "replace-with-connection-id"
```

Add `terraform.tfvars`, `.env`, and any credential exports to `.gitignore`.

## Step 9: Connection Configuration Patterns

### Pattern A: Native custom headers supported

Use the exact connection resource and property names supported by your installed Confluent Terraform provider and Flink SQL runtime. The required request semantics are:

```text
endpoint: https://api.nango.dev/mcp
transport: STREAMABLE_HTTP
Authorization: Bearer <nango_secret_key>
provider-config-key: <nango_provider_config_key>
connection-id: <nango_connection_id>
```

Conceptual SQL only:

```sql
CREATE CONNECTION `nango-mcp-connection`
WITH (
  'type' = 'mcp_server',
  'endpoint' = 'https://api.nango.dev/mcp',
  'transport-type' = 'STREAMABLE_HTTP'
  -- Supply Authorization, provider-config-key, and connection-id
  -- using the exact header mechanism supported by your runtime.
);
```

Do not copy invented connection-property names into a production deployment. Consult the `CREATE CONNECTION` syntax for the Confluent Cloud version you use and inspect the Lab 1 module's existing `confluent_flink_statement` pattern.

### Pattern B: Header-injecting MCP gateway

If direct custom-header configuration is unavailable, deploy a small MCP gateway under your control:

```text
Confluent Lab 1
  -> your gateway (bearer-token authenticated)
  -> Nango https://api.nango.dev/mcp
       adds provider-config-key and connection-id
```

The gateway should:

- Authenticate Confluent requests.
- Restrict the allowed Nango integration and tool list.
- Inject server-side Nango credentials; never expose them to prompts, logs, or models.
- Enforce timeouts, retries, rate limits, and idempotency keys for mutating actions.
- Emit structured audit records containing tenant, tool, action class, result, and correlation ID.

For a lab, this gateway can map one identity to one fixed Nango connection. For production, it must resolve the correct tenant/user connection from a trusted identity claim, not from model-provided arguments.

## Step 10: Tool Allowlisting

Use least privilege. Begin with a read-only integration and explicitly allow only the few tools Lab 1 needs.

Example policy:

```text
Allowed: github_get_repository, github_list_issues
Denied: github_create_issue, github_delete_repository, arbitrary HTTP tools
```

The actual tool identifiers are generated from your Nango integration and enabled functions. Obtain them from Nango tool discovery; do not assume names from other MCP platforms.

## Step 11: Deploy and Test

1. Run Terraform validation and inspect the plan:

```bash
terraform fmt -recursive
terraform validate
terraform plan
```

2. Deploy using the repository's documented Lab 1 command.
3. Invoke one read-only tool with a known, non-sensitive resource.
4. Check Confluent statement logs, your gateway logs if used, and Nango logs.
5. Confirm that the observed request includes all three Nango headers and that the tool is scoped to the intended connection.

## Operational Guardrails

- Treat MCP tools as privileged remote procedure calls, not unrestricted model capabilities.
- Do not allow arbitrary URL fetching, shell execution, deletion, or external messaging in an initial deployment.
- Use separate Nango environments and keys for development, staging, and production.
- Add idempotency for state-changing actions, especially because streaming retries can replay events.
- Carry a stable event/correlation ID from Kafka through the agent and tool invocation for deduplication and auditability.
- Put timeouts and circuit breakers around external calls so third-party outages do not stall stream processing.
- Store secrets in your cloud secret manager or Terraform secret injection workflow, not in Terraform state where avoidable.

## Troubleshooting

### 401 or authentication failure

- Confirm the endpoint is `https://api.nango.dev/mcp`.
- Ensure the `Authorization` header includes the `Bearer ` prefix.
- Verify that the Nango secret key belongs to the intended environment.

### Integration or tool is unavailable

- Confirm `provider-config-key` exactly matches the integration ID.
- Enable the required function/tool in the Nango integration.
- Re-run tool discovery after changing enabled functions.

### Connection is unauthorized

- Confirm `connection-id` exists in the same Nango environment as the secret key.
- Reauthorize the connection if the upstream OAuth grant was revoked.
- Verify that the connected account has the necessary provider permissions.

### Works locally but not from Confluent

- Verify whether the Confluent MCP client sends all required custom headers.
- Check outbound-network and TLS restrictions.
- If custom headers are unsupported, use a hardened gateway or select a bearer-token-only MCP provider for this lab.

## References

- Nango MCP implementation guide: <https://nango.dev/docs/implementation-guides/ai-tool-calling/implement-mcp-server>
- Nango quickstart: <https://nango.dev/docs/getting-started/quickstart>
- Nango agent tool-calling guide: <https://nango.dev/docs/guides/agent-sessions>
- Nango GitHub agent example: <https://nango.dev/blog/build-a-github-api-integration-for-ai-agents>
- Confluent `CREATE CONNECTION` reference: <https://docs.confluent.io/cloud/current/flink/reference/statements/create-connection.html>
