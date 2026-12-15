# Lab2: Vector Search / RAG Walkthrough

In this lab, we'll create a Retrieval-Augmented Generation (RAG) pipeline using Confluent Cloud for Apache Flink's vector search capabilities. The pipeline processes documents, creates embeddings, and enables semantic search to power intelligent responses through retrieval of relevant context.

<img src="./assets/lab2/00_lab2_architecture.png" alt="Lab2 Architecture Diagram"/>

## Prerequisites

> [!NOTE]
>
> These prerequisites are not required in instructor-led workshops — credentials will be provided for you.

- **LLM Access:** AWS Bedrock API keys **OR** Azure OpenAI endpoint + API key
  - **Easy key creation:** Run `uv run api-keys create` to quickly generate ready-to-use credentials
- **MongoDB Atlas:** The deployment configures the connection. Lab 2 stores vectors in
  `vector_search.documents_lab2`.

> [!WARNING]
>
> **AWS Bedrock Users:** You must request access to Claude Sonnet 4.5 by filling out an Anthropic use case form. Visit the [Model Catalog](https://console.aws.amazon.com/bedrock/home#/model-catalog), select Claude Sonnet 4.5, open it in the Playground, and send a message - the form will appear automatically.

## Deployment

If you haven't already, clone the repo:

```bash
git clone https://github.com/confluentinc/quickstart-streaming-agents.git
cd quickstart-streaming-agents
```

Use the setup script and select "Lab2" when prompted to automatically deploy Lab2 infrastructure:

```bash
uv run deploy
```

The deployment script will:
- Prompt you to choose AWS or Azure for your LLM provider
- Ask for your LLM API credentials (Bedrock keys or Azure OpenAI endpoint/key)
- Automatically configure the MongoDB connection
- Deploy the query side of the RAG pipeline, which reads from
  `vector_search.documents_lab2`:
- **5 Flink tables** for query embedding, vector search, and response generation:
  - `documents_vectordb_lab2` (external MongoDB vector-search table)
  - `queries`
  - `queries_embed`
  - `search_results`
  - `search_results_response`

- **LLM models** for embeddings and text generation: `llm_textgen_model` and `llm_embedding_model`
- **MongoDB connection** to read document embeddings from Atlas

Lab 2 does not use the remote MCP backend used by Labs 1 and 3. Therefore,
`uv run deploy --automated --lab lab2` does not register an MCP server for a
coding agent. If you separately want Claude Code to use Confluent Cloud MCP
tools for this project's deployed Confluent environment, run the following
after the core environment is deployed, then restart Claude Code:

```bash
uv run setup-mcp --agent claude
```

This optional setup reads the core Terraform outputs and writes a
project-scoped `confluent-cloud-mcp-server` entry to `~/.claude.json`. Claude
Code uses that entry to launch `npx -y @confluentinc/mcp-confluent` with the
Confluent connection details. The config includes credentials, so do not share
it. This is a local developer integration, not an Azure MCP server deployment
or part of Lab 2's Flink RAG pipeline.

## Using the RAG Pipeline

### Prepare the Lab 2 vector collection

Lab 2 searches the `vector_search.documents_lab2` Atlas collection using the
`vector_index` vector search index. Existing documents in the former shared
`documents` collection are not copied automatically. Ingest a document into
the Lab 2 collection with the embedding utility; it creates the collection and
index if missing, then upserts its chunks:

```bash
uv run python create_mongodb_embedding.py \
  --input ./my-document.md \
  --document-id my-document \
  --dry-run

uv run python create_mongodb_embedding.py \
  --input ./my-document.md \
  --document-id my-document
```

The dry run validates the input, chunking parameters, chunk IDs, and target
collection without contacting Confluent or MongoDB. Omit `--dry-run` to use
the deployed cloud and region from Terraform state, read the Lab 2 MongoDB
credentials configured in Terraform (or the Lab 2 workshop defaults), use the
Confluent Flink embedding model, create the collection and index if needed, and
upsert the generated `{document_id, chunk, embedding}` records. The script uses
the same MongoDB collection as the deployed `documents_vectordb_lab2` external
table. It does not only publish source text to Kafka: it consumes the Flink
embedding results and writes the vectors to MongoDB before it reports success.
Use `--cloud aws` or `--cloud azure` only to confirm that the requested cloud
matches the deployment; the script does not use that option to switch providers.
The collection must be populated before queries can retrieve documents. The
ingestion pipeline performs these steps:

For direct Azure OpenAI embeddings instead, the direct script uses the Azure
endpoint/key in `credentials.env` and the same Terraform/workshop MongoDB
credential selection and Lab 2 target collection. It supports the same dry-run
preview:

```bash
uv run python create_mongodb_embedding_direct.py \
  --input ./my-document.md \
  --document-id my-document \
  --dry-run
```

Remove `--dry-run` to call Azure OpenAI, create/check the Atlas collection and
index, and upsert the resulting chunks.

1. **Embedded** using an LLM embedding model
2. **Stored** in MongoDB Atlas with a vector search index (Atlas is the RAG
   backend for both AWS and Azure deployments; the Atlas endpoint can vary with
   the workshop profile, while Flink/model configuration remains cloud-specific)
3. **Made searchable** for semantic queries

### Query the RAG System

```bash
uv run publish_queries # starts interactive mode (recommended), or:
uv run publish_queries "How do window functions work in Flink SQL?"
```

Your queries land in the `queries` topic, which immediately feeds into `queries_embed`, where we instantly create and save embeddings for each query.

The vector search results can be found in the `search_results` table, and the RAG (retrieval-augmented generation) results can be found in the  `search_results_response` table. They contain:

- Source document snippets with similarity scores comparing query to document text
- Document ID
- AI-generated RAG response to your question based on retrieved documents from the vector store / knowledge base

### View Results in Confluent Cloud

Monitor the pipeline in Confluent Cloud SQL workspace:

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

## Troubleshooting

<details>
<summary>Click to expand</summary>

### Common Issues

1. **Pipeline not processing**: Wait 30-60 seconds after publishing documents for initial processing
2. **No query responses**: Check that LLM models are deployed. [Run test query #1](./LAB1-Walkthrough.md#test-query-1-base-llm-model) to verify `llm_textgen_model` is working
3. **Empty results**: Verify MongoDB sink connector status in Confluent Cloud UI
4. **Deployment failed**: Ensure you have valid LLM credentials (Bedrock keys or Azure OpenAI endpoint/key)

</details>

## Navigation

- **← Back to Overview**: [Main README](./README.md)
- **← Previous Lab**: [Lab1: Tool Calling Agent](./LAB1-Walkthrough.md)
- **→ Next Lab**: [Lab3: Agentic Fleet Management](./LAB3-Walkthrough.md)
- **🧹 Cleanup**: [Cleanup Instructions](./README.md#cleanup)
