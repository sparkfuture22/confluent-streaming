# Confluent Streaming Labs

This repository contains three independent Confluent Cloud projects for building
real-time data pipelines and AI agents with Kafka, Flink SQL, Lightning Tables,
 and Streaming Agents.

Each project has its own Python package, dependency lockfile, deployment
automation, and project-specific documentation. Run project commands from that
project's directory.

## Projects

| Project | Purpose | Highlights |
| --- | --- | --- |
| [DataGuard](./dataguard/) | Contract enforcement and approval-gated incident response | Validates Kafka events, quarantines invalid records, calculates a five-minute null-rate metric, and uses a Streaming Agent to recommend incident response |
| [Streaming Agents Quickstart](./quickstart-streaming-agents/) | Hands-on Streaming Agents labs | Price matching, vector-search RAG, agentic fleet management, and public-sector claims fraud detection |
| [Streamhouse Quickstart](./quickstart-streamhouse/) | Production-style Streamhouse demonstrations | Agentic airline operations and F1 pit decisions, with real-time serving, Lightning Tables, and Streaming Agents |

## DataGuard

[DataGuard](./dataguard/README.md) is a Terraform-managed Confluent Cloud
pipeline for validating `orders` events.

- Parses event time from `order_ts` with a five-second watermark
- Quarantines records with a missing `customer_id`
- Routes valid records to a downstream topic
- Calculates a five-minute event-time tumbling null-rate metric
- Opens incidents when the configured threshold is exceeded
- Uses a Streaming Agent with RTCE MCP tools to produce evidence-based,
  proposal-only recommendations

Start here:

```bash
cd dataguard
cp infra/terraform/terraform.tfvars.example infra/terraform/terraform.tfvars
# Edit terraform.tfvars with your Confluent Cloud credentials.
./deploy.sh
```

The deployment creates the Confluent environment and Kafka resources, Flink
tables and statements, the LLM model, MCP connection, agent, and Lightning
Tables. See the [DataGuard README](./dataguard/README.md), [stream
lineage](./dataguard/stream-lineage.md), and [deployment
flow](./dataguard/deployment-flow.md) for details.

## Streaming Agents Quickstart

[Streaming Agents Quickstart](./quickstart-streaming-agents/README.md) contains
four Terraform-managed labs:

| Lab | Scenario |
| --- | --- |
| Lab 1 | Price-matching orders with MCP tool calling |
| Lab 2 | Vector search and retrieval-augmented generation |
| Lab 3 | Agentic fleet management with anomaly detection |
| Lab 4 | Public-sector insurance claims fraud detection |

Start here:

```bash
cd quickstart-streaming-agents
uv run api-keys create
uv run deploy
```

The deploy command guides you through credentials and lab selection. The
project includes Terraform modules, Flink SQL, data generators, testing tools,
and walkthroughs for each lab.

## Streamhouse Quickstart

[Streamhouse Quickstart](./quickstart-streamhouse/README.md) provides two
hands-on labs:

- **Agentic Airline Operations:** recovers passengers after flight disruptions
  by coordinating flight impact, passenger state, hotel inventory, and
  real-time recommendations.
- **F1 Agentic Pit Decisions:** combines telemetry, anomaly detection,
  forecasting, and a Streaming Agent for race strategy.

Start here:

```bash
cd quickstart-streamhouse
uv run deploy
```

The deploy command provisions shared Confluent resources and asks which lab to
deploy. The project also includes a local airport UI, data generators,
Tableflow support, and an optional always-on AWS deployment.

See the [Streamhouse README](./quickstart-streamhouse/README.md), the
[airline workshop](./quickstart-streamhouse/docs/flight-disruptions/workshop.md),
and the [F1 walkthrough](./quickstart-streamhouse/docs/agentic-pit-decisions/walkthrough.md).

## Common prerequisites

Requirements vary by project and lab, but most deployments need:

- A Confluent Cloud account
- Git
- [uv](https://docs.astral.sh/uv/)
- [Terraform](https://developer.hashicorp.com/terraform/)
- The [Confluent CLI](https://docs.confluent.io/confluent-cli/current/overview.html)

Selected labs may also require Docker, AWS CLI or Azure CLI, MongoDB, or a
supported LLM provider. Check each project's README before deploying.

## Repository layout

```text
.
├── dataguard/                         # DataGuard contract-enforcement pipeline
├── quickstart-streaming-agents/       # Four Streaming Agents labs
├── quickstart-streamhouse/            # Streamhouse airline and F1 labs
├── .gitignore                         # Shared local and secret-file exclusions
└── .gitattributes                     # Git LFS rules for CSV and ZIP files
```

## Security and local files

- Never commit `.env`, `credentials.env`, API keys, Terraform variable files,
  Terraform state, or other secrets.
- The repository's `.gitignore` excludes environment files, virtual
  environments, Terraform state, and local tool caches.
- Git LFS is configured for `*.csv` and `*.zip` files.
- Use each project's example configuration file as the template for local
  credentials and deployment settings.

## Cleanup

Use the cleanup command documented by the project you deployed:

- DataGuard: `./deploy.sh --destroy`
- Streaming Agents: `uv run destroy`
- Streamhouse: `uv run destroy`

Always review the project-specific cleanup documentation before deleting
Confluent Cloud resources.
