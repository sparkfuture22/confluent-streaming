# Lab2 Vector Search - Flink SQL Commands

This file contains the Flink SQL commands used in Lab2 Vector Search.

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
git clone https://github.com/confluentinc/quickstart-streaming-agents.git
cd quickstart-streaming-agents
```

```bash
uv run deploy
```

```bash
uv run python create_mongodb_embedding.py \
  --input ./my-document.md \
  --document-id my-document \
  --dry-run

uv run python create_mongodb_embedding.py \
  --input ./my-document.md \
  --document-id my-document
```

```bash
uv run python create_mongodb_embedding_direct.py \
  --input ./my-document.md \
  --document-id my-document \
  --dry-run
```

```bash
uv run publish_queries # starts interactive mode (recommended), or:
uv run publish_queries "How do window functions work in Flink SQL?"
```

```sql
-- Check data flow through pipeline
SELECT
  (SELECT COUNT(*) FROM queries) AS queries_count,                                    -- Your questions
  (SELECT COUNT(*) FROM queries_embed) AS queries_embed_count,                        -- Your questions in vector form
  (SELECT COUNT(*) FROM search_results) AS search_results_count,                      -- Vector search results
  (SELECT COUNT(*) FROM search_results_response) AS search_results_response_count;    -- RAG based on vector search results

-- See vector search results
SELECT * FROM search_results LIMIT 5;

-- View final RAG responses
SELECT query, response FROM search_results_response LIMIT 5;
```

---

## Notes

- This file is auto-generated during Terraform deployment
- Commands shown without full table qualification for readability
- Refer to the lab walkthrough for complete usage instructions and context
- This file will be automatically removed when running `uv run destroy`

**Generated**: 2026-10-09 12:54:37 UTC
