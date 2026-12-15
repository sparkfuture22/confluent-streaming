# Lab1 Tool Calling - Flink SQL Commands

This file contains the Flink SQL commands used in Lab1 Tool Calling.

**Environment**: streaming-agents-env-884b7066
**Cluster**: streaming-agents-cluster-884b7066
**Cloud Provider**: AZURE
**Region**: eastus2

---

## Shared Resources from Core Infrastructure

The following LLM connections and models were created in Core Terraform and are used by this lab:

### 1. llm-textgen-connection

```sql
-- Created in Core Terraform
CREATE CONNECTION IF NOT EXISTS `llm-textgen-connection` WITH (
  'type' = 'AZUREOPENAI',
  'endpoint' = 'https://deeplearningleader-6734-resource.openai.azure.com/openai/deployments/gpt-5-mini/chat/completions?api-version=2024-08-01-preview',
  'api-key' = '3p1MBBDqAAOTSFc8VvinitDf1f4Zoo71v7xAK7RjM7KeiuvzXXJCJQQJ99CIACHYHv6XJ3w3AAAAACOG0yQu'
)
```

### 2. llm-embedding-connection

```sql
-- Created in Core Terraform
CREATE CONNECTION IF NOT EXISTS `llm-embedding-connection` WITH (
  'type' = 'AZUREOPENAI',
  'endpoint' = 'https://deeplearningleader-6734-resource.openai.azure.com/openai/deployments/text-embedding-3-small/embeddings?api-version=2024-08-01-preview',
  'api-key' = '3p1MBBDqAAOTSFc8VvinitDf1f4Zoo71v7xAK7RjM7KeiuvzXXJCJQQJ99CIACHYHv6XJ3w3AAAAACOG0yQu'
)
```

---

## Automated Commands (Created by Terraform)

The following Flink SQL commands were automatically executed during Terraform deployment:

_No automated SQL commands for this lab._

---

## Manual Commands (From Walkthrough)

The following commands are meant to be run manually as part of the lab walkthrough:

```bash
brew install uv git python && brew tap hashicorp/tap && brew install hashicorp/tap/terraform && brew install --cask confluent-cli
```

```bash
git clone https://github.com/confluentinc/quickstart-streaming-agents.git
cd quickstart-streaming-agents
```

```bash
uv run deploy --automated --lab lab1 --azure-mcp-server-deploy
```

```bash
uv run deploy --automated --lab lab1 --no-azure-mcp-server-deploy
```

```bash
terraform -chdir=terraform/azure-mcp-server output -raw mcp_endpoint
MCP_URL="$(terraform -chdir=terraform/azure-mcp-server output -raw mcp_endpoint)"
MCP_HEALTH_URL="$(terraform -chdir=terraform/azure-mcp-server output -raw mcp_health_endpoint)"
curl -i "$MCP_HEALTH_URL"
```

```bash
MCP_URL="$(terraform -chdir=terraform/azure-mcp-server output -raw mcp_endpoint)"
MCP_TOKEN="$(terraform -chdir=terraform/azure-mcp-server output -raw mcp_token)"
curl -sS -X POST "$MCP_URL" \
  -H "Authorization: Bearer $MCP_TOKEN" \
  -H "Content-Type: application/json" \
  --data '{
    "jsonrpc": "2.0",
    "id": 1,
    "method": "tools/call",
    "params": {
      "name": "http_get",
      "arguments": {
        "url": "http://river-retail-resellers.s3-website-us-east-1.amazonaws.com/"
      }
    }
  }'
```

## 1. Test the LLM models before continuing

```bash
confluent flink shell --compute-pool <compute-pool-id> --environment <environment-id> --database <kafka-cluster-id>
```

```sql
SELECT
  question,
  response
FROM (SELECT 'How was the state of Colorado founded?' as question) t,
LATERAL TABLE(ML_PREDICT('llm_textgen_model', question, MAP['debug', 'true'])) as r(response);
```

```sql
 SELECT
      AI_TOOL_INVOKE(
          'remote_mcp_model',
          'Use the send_email tool to send an email. 
       The "to" parameter must be a single string value: "sparkfuture22@gmail.com"
           The "subject" parameter is: Direct Query Test
           The "body" parameter is: This email was sent directly from Confluent Cloud!
           Important: pass the to address as a string, not an array.',
          MAP[],
          MAP['send_email', 'Send an email via Gmail SMTP'],
          MAP['debug', 'true']
      ) as response;
```

## 2. Generate Data

```bash
uv run lab1_datagen
```

```bash
uv run lab1_datagen --local
```

```bash
uv run lab1_datagen --local --interval 0
```

## 3. Create `orders_enriched` table for the agent to use

```sql
SET 'sql.state-ttl' = '1 HOURS';

CREATE TABLE enriched_orders AS
SELECT
    o.order_id,
    p.product_name,
    c.customer_email,
    o.price AS order_price
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id
JOIN products p ON o.product_id = p.product_id;
```

### 4. Run  `CREATE TOOL` and `CREATE AGENT`

```sql
CREATE TOOL lab1_remote_mcp
USING CONNECTION `remote-mcp-connection`
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'http_get, send_email',
  'request_timeout' = '30'
);
```

```sql
CREATE TOOL lab1_pipedream_http
USING CONNECTION `remote-mcp-connection`
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'helper_functions-send-http-request',
  'request_timeout' = '30'
);

CREATE TOOL lab1_pipedream_gmail
USING CONNECTION `pipedream-email-mcp-connection`
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'gmail-send-email',
  'request_timeout' = '30'
);
```

```sql
CREATE AGENT price_match_agent
USING MODEL remote_mcp_model
USING PROMPT 'You are a price matching assistant that performs the following steps:

1. SCRAPE COMPETITOR PRICE: Use the http_get tool to extract page contents from the competitor URL provided in the prompt.

2. EXTRACT PRICE: Analyze the scraped page content to find the product that most closely matches the product name. Extract only the price in format: XX.XX (for example: 29.95). If you cannot find a valid price, stop here.

3. COMPARE AND NOTIFY: Compare the extracted competitor price with our order price. If the competitor price is lower than our price, use the send_email tool to send a price match notification email. Use the exact format provided in the prompt for the email subject and body.

Return your results in this exact format:

Competitor Price:
[price as XX.XX, or "Not found"]

Decision:
[PRICE_MATCH or NO_MATCH]

Summary:
[One sentence describing what you found and what action you took]'
USING TOOLS lab1_remote_mcp
COMMENT 'Consolidated agent for scraping competitor prices and sending price match notifications'
WITH (
  'max_consecutive_failures' = '2',
  'MAX_ITERATIONS' = '10'
);
```

```sql
CREATE AGENT price_match_agent
USING MODEL remote_mcp_model
USING PROMPT 'You are a price matching assistant that performs the following steps:

1. SCRAPE COMPETITOR PRICE: Use the helper_functions-send-http-request tool to extract page contents from the competitor URL provided in the prompt.

2. EXTRACT PRICE: Analyze the scraped page content to find the product that most closely matches the product name. Extract only the price in format: XX.XX (for example: 29.95). If you cannot find a valid price, stop here.

3. COMPARE AND NOTIFY: Compare the extracted competitor price with our order price. If the competitor price is lower than our price, use the gmail-send-email tool to send a price match notification email. Use the exact format provided in the prompt for the email subject and body.

Return your results in this exact format:

Competitor Price:
[price as XX.XX, or "Not found"]

Decision:
[PRICE_MATCH or NO_MATCH]

Summary:
[One sentence describing what you found and what action you took]'
USING TOOLS lab1_pipedream_http, lab1_pipedream_gmail
COMMENT 'Pipedream agent for scraping competitor prices and sending price match notifications'
WITH (
  'max_consecutive_failures' = '2',
  'MAX_ITERATIONS' = '10'
);
```

## 5. Run the Agent

```sql
CREATE TABLE price_match_results AS
SELECT
    pmi.order_id,
    pmi.product_name,
    pmi.customer_email,
    CAST(CAST(pmi.order_price AS DECIMAL(10, 2)) AS STRING) as order_price,
    agent_result.status as agent_status,
    TRIM(REGEXP_EXTRACT(CAST(agent_result.response AS STRING), '\*{0,2}Competitor Price:\*{0,2}\s*\n?([\s\S]+?)(?=\n\*{0,2}(?:Decision|Summary):|$)', 1)) AS competitor_price,
    TRIM(REGEXP_EXTRACT(CAST(agent_result.response AS STRING), '\*{0,2}Decision:\*{0,2}\s*\n?([A-Z_]+)', 1)) AS decision,
    TRIM(REGEXP_EXTRACT(CAST(agent_result.response AS STRING), '\*{0,2}Summary:\*{0,2}\s*\n?([\s\S]+?)$', 1)) AS summary,
    CAST(agent_result.response AS STRING) AS raw_response
FROM enriched_orders pmi,
LATERAL TABLE(
    AI_RUN_AGENT(
        'price_match_agent',
         CONCAT(
          'COMPETITOR URL: http://river-retail-resellers.s3-website-us-east-1.amazonaws.com/',
          '
          PRODUCT NAME: ', pmi.product_name, '
          
          OUR ORDER PRICE: $', CAST(CAST(pmi.order_price AS DECIMAL(10, 2)) AS STRING), '
          
          EMAIL RECIPIENT: sparkfuture22@gmail.com
          
          EMAIL SUBJECT: ✅ Great News! Price Match Applied - Order #', pmi.order_id, '
          
          EMAIL BODY TEMPLATE:
          Subject: Your Price Match Has Been Applied - Order #', pmi.order_id, '
          
          Dear Valued Customer,
          
          We have great news! We found a better price for your recent purchase and have automatically applied a price match.
          
          📦 ORDER DETAILS:
             • Order Number: #', pmi.order_id, '
             • Product: ', pmi.product_name, '
          
          💰 PRICE MATCH DETAILS:
             • Original Price: $', CAST(CAST(pmi.order_price AS DECIMAL(10, 2)) AS STRING), '
             • Competitor Price Found: $[INSERT_COMPETITOR_PRICE]
             • Your Savings: $[INSERT_SAVINGS]
          
          ✅ ACTION TAKEN:
          We have processed a price match refund of $[INSERT_SAVINGS] back to your original payment method. You should see this credit within 3-5 business days.
          
          🛒 WHY WE DO THIS:
          We are committed to offering you the best prices. Our automated price matching system continuously monitors competitor prices to ensure you always get the best deal.
          
          Thank you for choosing River Retail. We appreciate your business!
          
          Best regards,
          River Retail Customer Success Team
          📧 support@riverretail.com | 📞 1-800-RIVER-HELP
          
          ---
          This is an automated message from our price matching system.'
        ),
        pmi.order_id,
        MAP['debug', 'true']
    )
) as agent_result(status, response);
```

```sql
SELECT * FROM `price_match_results`
```

---

## Notes

- This file is auto-generated during Terraform deployment
- Commands shown without full table qualification for readability
- Refer to the lab walkthrough for complete usage instructions and context
- This file will be automatically removed when running `uv run destroy`

**Generated**: 2026-10-09 12:54:37 UTC
