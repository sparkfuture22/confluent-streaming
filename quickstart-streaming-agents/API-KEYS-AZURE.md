# Workshop Credentials (Azure)

## IMPORTANT: Region Requirement

**Azure deployment MUST use region: eastus2**

The hardcoded MongoDB clusters for Lab2 and Lab3 are located in eastus2.
Using any other region will cause MongoDB connection failures. Labs 2–4 use
separate Atlas collections (`documents_lab2`, `documents_lab3`, and
`documents_lab4`); ingestion creates each collection and its `vector_index`
when the MongoDB credentials have the required permissions.

## Azure OpenAI Credentials

Use these credentials when running `uv run deploy`:

```
Azure OpenAI Endpoint: https://deeplearningleader-6734-resource.openai.azure.com/
Azure OpenAI API Key:  3p1MBBDqAAOTSFc8VvinitDf1f4Zoo71v7xAK7RjM7KeiuvzXXJCJQQJ99CIACHYHv6XJ3w3AAAAACOG0yQu
```

## Usage Instructions

### For Workshop Participants

1. Clone the repository:
   ```bash
   git clone https://github.com/confluentinc/quickstart-streaming-agents
   cd quickstart-streaming-agents
   ```

2. Run deployment:
   ```bash
   uv run deploy
   ```

3. When prompted, enter the credentials above:
   - Azure OpenAI Endpoint: `https://deeplearningleader-6734-resource.openai.azure.com/`
   - Azure OpenAI API Key: `3p1MBBDqAAOTSFc8VvinitDf1f4Zoo71v7xAK7RjM7KeiuvzXXJCJQQJ99CIACHYHv6XJ3w3AAAAACOG0yQu`

## Security Notes

- **Do NOT commit these credentials to Git**
- These credentials provide access only to the workshop Azure OpenAI account
- No broader Azure subscription access is granted
- Keys should be revoked immediately after the workshop
- Each participant will use the same shared credentials

## After Workshop (For Organizers)

To revoke these credentials and clean up resources, run:

```bash
uv run api-keys destroy
```

Or delete the resource group directly in Azure CLI:

```bash
# Delete resource group directly in Azure
az group delete --name rg-deeplearningleader-0423 --yes --no-wait
```

The api-keys destroy command will:
1. Delete model deployments (`gpt-5-mini`, `text-embedding-3-small`)
2. Ask if you want to delete the entire resource group
3. Clean up state files

---

## Resource Details

**Resource Group:** `rg-deeplearningleader-0423`
**Cognitive Account:** `deeplearningleader-6734-resource`
**Region:** `eastus2`

**Deployments:**
- `gpt-5-mini` - Chat completions model (version: 2025-08-07)
- `text-embedding-3-small` - Embeddings model (version: 2)

**Tags:**
**Owner:** `deeplearningleader@outlook.com`
**Project:** `https://github.com/confluentinc/quickstart-streaming-agents`
**Environment:** `workshop`
**ManagedBy:** `workshop-key-manager`

**Created:** 2026-09-14 20:11:28 UTC
