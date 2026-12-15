# Pipedream MCP Setup for Confluent Streaming Agents Labs 1 and 3

This guide walks you through using **Pipedream MCP** in the Confluent `quickstart-streaming-agents` Lab 1 and Lab 3 deployments.

The repo now supports `pipedream` as a first-class `mcp_backend`. Unlike Nango, Pipedream's developer MCP server can receive the required routing values as query parameters, so this path does not require a header-injecting proxy for a single app/user lab setup.

---

## Why Pipedream?

- **Larger catalog**: 3,000+ APIs, 10,000+ tools
- **Developer-focused**: Code-editable workflows (Node.js/Python)
- **Production-ready**: Per-customer embedding model, per-user auth
- **Self-hosting option**: Full control if needed
- **Free tier available**: Good for experimentation

---

## Prerequisites

- A [Pipedream account](https://pipedream.com/auth/signup)
- A [Pipedream project](https://pipedream.com/docs/projects/) created in your dashboard
- Confluent Cloud account with Streaming Agents enabled
- Local development environment set up for the quickstart repo (Terraform, `uv`, etc.)

---

## Step 1: Create Pipedream Account and Project

1. Sign up at [https://pipedream.com/auth/signup](https://pipedream.com/auth/signup)
2. After logging in, go to **Projects** in the left sidebar
3. Click **Create Project**
4. Give it a name (e.g., `confluent-streaming-agents`)
5. Note your **Project ID** (format: `proj_xxxxxxx`)

---

## Step 2: Get OAuth Credentials

1. In your Pipedream dashboard, go to **Settings** → **API** → **OAuth Applications**
2. Click **Create OAuth Application**
3. Fill in:
   - **Name**: `Confluent MCP Client`
   - **Redirect URI**: (leave default or use `https://oauth.pipedream.com`)
4. Copy and save:
   - **Client ID**
   - **Client Secret**

> ⚠️ Keep these credentials secure. You'll need them if running a self-hosted MCP server.

---

## Step 3: Set Up MCP Server Connection

1. Open the current Pipedream MCP developer docs: [https://pipedream.com/docs/connect/mcp/developers](https://pipedream.com/docs/connect/mcp/developers)
2. Click **Connect** and sign in with your Pipedream account
3. Select your project from the dropdown
4. **Enable the apps/APIs** you want your agent to access:
   - For Lab 1, enable at minimum:
     - **Webhooks by Pipedream** (for HTTP calls)
     - **Gmail** (for email notifications)
     - Any other APIs you plan to use
5. After connecting, click on the connection to view credentials
6. Generate or copy a developer MCP access token (this is your `pipedream_mcp_token`)

---

## Step 4: Configure Allowed Tools

1. In your Pipedream dashboard, go to **Connect** → **MCP**
2. Click on your connected project
3. Review the list of available tools
4. Note the exact tool names you want to expose (e.g.):
   - `webhooks_by_pipedream_get`
   - `webhooks_by_pipedream_post`
   - `gmail_send_email`
   - `slack_post_message`
5. You'll use these names in the `allowed_tools` parameter in Step 6

---

## Step 5: Configure This Repo

Run `uv run deploy` and choose **Pipedream** when prompted for the remote MCP backend, or set these values in `credentials.env` for non-interactive deployment:

```dotenv
TF_VAR_mcp_backend='pipedream'
TF_VAR_pipedream_mcp_endpoint='https://remote.mcp.pipedream.net/v3'
TF_VAR_pipedream_mcp_token='replace-with-pipedream-access-token'
TF_VAR_pipedream_project_id='proj_xxxxxxx'
TF_VAR_pipedream_environment='development'
TF_VAR_pipedream_external_user_id='sparkfuture21'
TF_VAR_pipedream_app_slug='helper_functions'
TF_VAR_pipedream_http_app_slug='helper_functions'
TF_VAR_pipedream_email_app_slug='gmail'
```

Lab 1 uses `helper_functions-send-http-request` for competitor-page fetches and `gmail-send-email` for notifications. Pipedream exposes those from separate app slugs, so Lab 1 uses both `TF_VAR_pipedream_http_app_slug` and `TF_VAR_pipedream_email_app_slug`.

Lab 3 uses `helper_functions-send-http-request` for both the vessel-catalog GET and dispatch POST, so set `TF_VAR_pipedream_app_slug='helper_functions'` for Lab 3 or single-app testing.

Validate before deploying:

```bash
uv run validate mcp
```

The Terraform modules build this Streamable HTTP endpoint for Confluent:

```text
https://remote.mcp.pipedream.net/v3?projectId=<project>&environment=<env>&externalUserId=<user>&app=<app>
```

Confluent supplies the Pipedream access token with its normal MCP bearer-token field.

## Legacy Manual Terraform Notes

The repository deploy script and Terraform modules now handle these values directly. The older manual Terraform notes below are kept only as implementation background.

### Step 5: Update Terraform Configuration

### 5.1 Update `variables.tf`

In `aws/lab1-tool-calling/variables.tf` (or `azure/lab1-tool-calling/variables.tf`), add:

```hcl
variable "pipedream_mcp_token" {
  type        = string
  description = "Pipedream MCP Bearer token for Streamable HTTP authentication"
  sensitive   = true
}

variable "pipedream_mcp_endpoint" {
  type        = string
  description = "Pipedream MCP server endpoint URL"
  default     = "https://remote.mcp.pipedream.net/v3"
}

variable "pipedream_project_id" {
  type        = string
  description = "Pipedream project ID (proj_xxxxxxx)"
  sensitive   = true
}
```

> You can comment out or remove the `zapier_token` variable if you're not using Zapier.

---

### 5.2 Update `main.tf`

In `aws/lab1-tool-calling/main.tf` (or `azure/lab1-tool-calling/main.tf`), replace the Zapier MCP connection with Pipedream:

#### Remove or comment out Zapier connection:

```hcl
# OLD Zapier connection (comment out or remove):
# resource "confluent_flink_statement" "zapier_mcp_connection" {
#   statement = <<-EOT
#     CREATE CONNECTION IF NOT EXISTS `zapier-mcp-connection`
#     WITH (
#       'type' = 'mcp_server',
#       'endpoint' = 'https://mcp.zapier.com/api/v1/connect',
#       'token' = '${var.zapier_token}',
#       'transport-type' = 'STREAMABLE_HTTP'
#     );
#   EOT
#   # ... rest of config
# }
```

#### Add Pipedream connection:

```hcl
resource "confluent_flink_statement" "pipedream_mcp_connection" {
  statement = <<-EOT
    CREATE CONNECTION IF NOT EXISTS \`pipedream-mcp-connection\`
    WITH (
      'type' = 'mcp_server',
      'endpoint' = '${var.pipedream_mcp_endpoint}',
      'token' = '${var.pipedream_mcp_token}',
      'transport-type' = 'STREAMABLE_HTTP'
    );
  EOT

  organization_id = var.organization_id
  environment_id  = var.environment_id
  compute_pool_id = var.compute_pool_id
  properties      = var.default_flink_statement_properties
}
```

#### Update the Tool definition:

```hcl
resource "confluent_flink_statement" "pipedream_tool" {
  statement = <<-EOT
    CREATE TOOL IF NOT EXISTS \`pipedream\`
    USING CONNECTION \`pipedream-mcp-connection\`
    WITH (
      'type' = 'mcp',
      'allowed_tools' = 'webhooks_by_pipedream_get,webhooks_by_pipedream_post,gmail_send_email',
      'request_timeout' = '30'
    );
  EOT

  organization_id = var.organization_id
  environment_id  = var.environment_id
  compute_pool_id = var.compute_pool_id
  properties      = var.default_flink_statement_properties

  depends_on = [confluent_flink_statement.pipedream_mcp_connection]
}
```

> Adjust the `allowed_tools` list based on the tools you enabled in Step 4.

#### Update the Model binding:

```hcl
resource "confluent_flink_statement" "pipedream_mcp_model" {
  statement = <<-EOT
    CREATE MODEL IF NOT EXISTS \`pricematchagent\`
    USING CONNECTION \`openai-connection\`
    WITH (
      'provider' = 'openai',
      'model-name' = 'gpt-4o',
      'mcp.connection' = 'pipedream-mcp-connection',
      'max-tokens' = '50000',
      'temperature' = '0.7'
    );
  EOT

  organization_id = var.organization_id
  environment_id  = var.environment_id
  compute_pool_id = var.compute_pool_id
  properties      = var.default_flink_statement_properties

  depends_on = [confluent_flink_statement.pipedream_tool]
}
```

---

### 5.3 Update Credentials File

In your `credentials.env` or `terraform.tfvars` file, add:

```ini
# Pipedream MCP credentials
TF_VAR_pipedream_mcp_token='your_pipedream_bearer_token_here'
TF_VAR_pipedream_mcp_endpoint='https://remote.mcp.pipedream.net/v3'
TF_VAR_pipedream_project_id='proj_xxxxxxx'
TF_VAR_pipedream_environment='development'
TF_VAR_pipedream_external_user_id='your-user-id'
TF_VAR_pipedream_app_slug='helper_functions'
TF_VAR_pipedream_http_app_slug='helper_functions'
TF_VAR_pipedream_email_app_slug='gmail'

# Optional: OAuth credentials (only needed for self-hosted MCP server)
# pipedream_client_id=your_client_id
# pipedream_client_secret=your_client_secret
```

> ⚠️ Do not commit this file to version control. Add it to `.gitignore` if not already excluded.

---

## Step 6: Update Agent Prompt (Optional)

If your agent's system prompt references Zapier, update it in your `CREATE AGENT` statement or prompt file:

```sql
-- OLD:
-- 'You are a price matching agent that uses Zapier tools to scrape competitor websites and send email notifications.'

-- NEW:
-- 'You are a price matching agent that uses Pipedream tools to scrape competitor websites and send email notifications.'
```

---

## Step 7: Deploy

From the root of the `quickstart-streaming-agents` repository:

```bash
# Ensure you're in the correct lab directory
cd aws/lab1-tool-calling  # or azure/lab1-tool-calling

# Deploy with Terraform
uv run deploy
```

Watch for any Terraform errors related to the MCP connection or tool creation.

---

## Step 8: Test the Connection

After deployment, test the Pipedream MCP connection in Confluent Cloud:

### 8.1 Open Confluent Cloud Console

1. Go to [Confluent Cloud](https://confluent.cloud)
2. Navigate to **Streaming Agents** → **SQL Workspace**
3. Select your environment and compute pool

### 8.2 Run Test Query

```sql
-- Test Pipedream webhook tool
SELECT AI_TOOL_INVOKE(
  'pipedream',
  'webhooks_by_pipedream_get',
  JSON_OBJECT('url': 'https://httpbin.org/get')
);
```

Expected output: A JSON response from httpbin.org confirming the HTTP GET succeeded.

### 8.3 Test Email Tool (if enabled)

```sql
-- Test Gmail tool (replace with your email)
SELECT AI_TOOL_INVOKE(
  'pipedream',
  'gmail_send_email',
  JSON_OBJECT(
    'to': 'your-test-email@example.com',
    'subject': 'Pipedream MCP Test',
    'body': 'This is a test email from Confluent Streaming Agents!'
  )
);
```

---

## Step 9: Verify Agent Execution

Run your Lab 1 agent query to ensure it can invoke Pipedream tools:

```sql
SELECT * FROM TABLE(
  AI_RUN(
    MODEL `pricematchagent`,
    TABLE `input_stream`,
    TABLE `output_stream`
  )
);
```

Check the output stream for agent responses that include tool invocations.

---

## Troubleshooting

### Issue: "Authentication failed" or "Invalid token"

**Solution**:
- Verify your `TF_VAR_pipedream_mcp_token` is correct. For the developer MCP server, generate it from your Pipedream Connect OAuth client credentials.
- Ensure the token hasn't expired (regenerate if needed)
- Check that your Pipedream project is active

### Issue: "Tool not found" or "Tool not allowed"

**Solution**:
- Verify the tool names in `allowed_tools` match exactly what's shown in Pipedream dashboard
- Ensure you've enabled the corresponding app in your Pipedream connection
- Tool names are case-sensitive

### Issue: "Connection timeout" or "Request timeout"

**Solution**:
- Increase `request_timeout` in the `CREATE TOOL` statement (e.g., `'request_timeout' = '60'`)
- Check your network connectivity to `https://remote.mcp.pipedream.net`
- Verify Pipedream service status at [https://status.pipedream.com](https://status.pipedream.com)

### Issue: Terraform deployment fails with "resource already exists"

**Solution**:
- Run `uv run destroy` to clean up existing resources
- Or add `IF NOT EXISTS` clauses to your Flink SQL statements (already included in the examples above)

---

## Self-Hosted Option (Advanced)

If you need to run your own MCP server for compliance or customization:

### 1. Clone the Pipedream MCP repo

```bash
git clone https://github.com/PipedreamHQ/pipedream
cd pipedream/modelcontextprotocol
```

### 2. Configure environment

```bash
cp .env.example .env
```

Edit `.env`:

```ini
PIPEDREAM_CLIENT_ID=your_client_id
PIPEDREAM_CLIENT_SECRET=your_client_secret
PIPEDREAM_PROJECT_ID=proj_xxxxxxx
PIPEDREAM_ENVIRONMENT=development
PORT=3010
```

### 3. Run locally

```bash
pnpm install
pnpm dev:http  # Streamable HTTP transport
```

### 4. Update Terraform endpoint

```hcl
variable "pipedream_mcp_endpoint" {
  type        = string
  description = "Pipedream MCP server endpoint URL"
  default     = "http://localhost:3010"  # or your server URL
}
```

> ⚠️ Self-hosted mode requires your Confluent Flink compute pool to have network access to your MCP server.

---

## Comparison: Zapier vs Pipedream

| Feature | Zapier MCP | Pipedream MCP |
|---------|------------|---------------|
| **Catalog size** | 8,000+ apps | 3,000+ APIs, 10,000+ tools |
| **Target use case** | Personal productivity | Developer/production integrations |
| **Auth model** | Zapier-branded, per-user | Per-customer embedding supported |
| **Pricing** | Task-based consumption | Free tier + paid plans |
| **Self-hosting** | No | Yes |
| **Code-editable workflows** | Limited | Yes (Node.js/Python) |
| **Endpoint** | `https://mcp.zapier.com/api/v1/connect` | `https://remote.mcp.pipedream.net/v3` |
| **Transport** | Streamable HTTP | Streamable HTTP (or SSE) |

---

## Next Steps

- Explore additional Pipedream tools in your agent's `allowed_tools` list
- Build custom Pipedream workflows and expose them as MCP tools
- Integrate with other Confluent Intelligence features (RAG, embeddings, etc.)
- Move to production with self-hosted MCP server if needed

---

## Resources

- [Pipedream MCP Documentation](https://pipedream.com/docs/connect/mcp)
- [Pipedream MCP for Developers](https://pipedream.com/docs/connect/mcp/developers)
- [Confluent Streaming Agents Docs](https://docs.confluent.io/cloud/current/ai/streaming-agents/overview.html)
- [Confluent CREATE CONNECTION Reference](https://docs.confluent.io/cloud/current/flink/reference/statements/create-connection.html)
- [Pipedream GitHub MCP Server](https://github.com/PipedreamHQ/pipedream/tree/master/modelcontextprotocol)

---

**Questions or issues?** Open a GitHub issue in the `quickstart-streaming-agents` repo or check the [Troubleshooting guide](../../6-troubleshooting.md).