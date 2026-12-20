# 🧬 Data Lineage Mapper

© 2026 Imudaypamu · Source: [github.com/Imudaypamu/data-lineage-mapper](https://github.com/Imudaypamu/data-lineage-mapper)

![VS Code](https://img.shields.io/badge/VS%20Code-%5E1.85-007ACC?logo=visualstudiocode) ![License](https://img.shields.io/badge/license-MIT-green) ![Dependencies](https://img.shields.io/badge/runtime%20deps-0-brightgreen)

**"If I change this table, what breaks?"** Data Lineage Mapper reads the SQL, PySpark, AWS Glue and dbt code in your repo, works out which datasets each job reads and writes, and draws the end-to-end lineage, from S3 landing zones through the Glue Catalog to Redshift and dbt models. Click any dataset for instant upstream and downstream impact analysis.

No catalog, agent or cluster needed: it works on code alone.

---

## Features

### 🔎 What gets detected
| Source | Reads | Writes |
|---|---|---|
| **PySpark** | `spark.table()`, `spark.read…parquet/csv/json/orc/load/table()`, `readStream` | `.write…saveAsTable/insertInto/parquet/save()`, `writeTo().append()`, `writeStream` |
| **Spark SQL in Python** | `spark.sql("""SELECT … FROM … JOIN …""")` | `INSERT OVERWRITE/INTO`, `CREATE TABLE AS`, `MERGE INTO` |
| **AWS Glue** | `create_dynamic_frame.from_catalog/from_options` | `write_dynamic_frame.from_catalog/from_options`, `getSink().setCatalogInfo()` |
| **SQL** (Athena, Redshift, Spark, Trino) | `FROM`, `JOIN`, `USING`, `COPY … FROM 's3://'` | `INSERT`, `CREATE [EXTERNAL] TABLE/VIEW`, `MERGE`, `UPDATE`, `DELETE`, `LOCATION`, `UNLOAD … TO` |
| **dbt** | `{{ ref() }}`, `{{ source() }}` | the model itself |
| **Other** | pandas / awswrangler `read_*`, Delta `DeltaTable.forName/forPath`, boto3 `put_object` | `to_parquet/csv` |

- Python string constants and f-strings are resolved: `f"{CURATED}/sales_agg/"` becomes `s3://acme-curated/sales_agg`.
- S3 paths are normalized: `s3a://` becomes `s3://`, and partition folders (`dt=…`), Jinja placeholders, part files and trailing slashes are folded, so one dataset is one node.
- CTE names are excluded from reads. Jupyter notebooks (`.ipynb`) are supported.

### 🗺 Interactive lineage graph
- Left-to-right graph of sources → jobs → targets, coloured by type (table, S3, dbt model, job).
- **Impact analysis**: click a node to list every downstream dataset and job (with hop distance) and every upstream dependency. Filter the graph to *Upstream*, *Downstream* or *Both*.
- KPIs: datasets, jobs, sources, sinks and **multi-writer datasets** (possible write conflicts).
- Datasets and Jobs tables with readers, writers and detection method. Click to open the code.

### 💡 In the editor
- CodeLens at the top of each file: `Lineage: reads 3 · writes 2`, and on each write: `writes mart.daily_sales · show impact`.
- The graph refreshes automatically on save.

### 📤 Export
**Mermaid** (paste into GitHub/Confluence docs), **Graphviz DOT** and **JSON**, for the full graph or the current impact subgraph.

## Commands
| Command | Description |
|---|---|
| `Data Lineage: Open Lineage Map` | Scan the workspace and open the graph |
| `Data Lineage: Show Lineage for This File` | Open the graph focused on the current job |
| `Data Lineage: Export Lineage as Mermaid` | Mermaid flowchart in a new editor |

## Settings
| Setting | Default | Description |
|---|---|---|
| `lineage.include` | `**/*.{py,sql,hql,ipynb,scala}` | Files scanned |
| `lineage.exclude` | | Extra exclude glob |
| `lineage.maxFiles` | `5000` | Scan limit |
| `lineage.codeLens` | `true` | Reads/writes CodeLens |

## Samples
[`samples/lakehouse/`](samples/lakehouse/) is a mini lakehouse: two Glue ingestion jobs, a PySpark mart builder, a Redshift load script and two dbt models. Open it as a folder and run **Open Lineage Map**.

## Limitations
Static analysis: dynamically built table names (loops, config files) are resolved only when they come from string constants in the same file. Column-level lineage is not included.

<!-- common:start -->
## Installation

**From a release (recommended)**

1. Download `data-lineage-mapper-x.y.z.vsix` from the [Releases](https://github.com/Imudaypamu/data-lineage-mapper/releases) page.
2. In VS Code, open the Extensions view → `⋯` menu → **Install from VSIX…** and pick the file.
   Or from a terminal: `code --install-extension data-lineage-mapper-1.0.0.vsix`

**From source**

```bash
git clone https://github.com/Imudaypamu/data-lineage-mapper.git
cd data-lineage-mapper
code .        # then press F5 to launch an Extension Development Host
```

The extension is written in plain JavaScript with **zero runtime dependencies**. There's no `npm install` and no build step.

## Development

| Task | Command |
|---|---|
| Run unit tests | `node test/run.js` (or `npm test`) |
| Debug the extension | Open the folder in VS Code and press **F5** |
| Build a `.vsix` | `npx @vscode/vsce package` |
| Publish to the Marketplace | `npx @vscode/vsce publish` (requires a publisher + PAT) |

Project layout:

```
extension.js      # activation, commands, providers
lib/              # analysis engine (unit-tested, no VS Code dependency) + webview helper
media/            # dashboard UI: app.js, ui.css and charts.js (self-contained SVG charts, no CDN)
samples/          # example inputs to try the extension instantly
test/             # zero-dependency unit tests
```

## Branching model

| Branch | Purpose |
|---|---|
| `main` | Stable, released code. Every commit is tagged and shippable. |
| `develop` | Integration branch. Feature branches merge here first. |
| `release` | Release staging: version bumps, changelog and final QA before merging into `main`. |

Workflow: `feature/*` → `develop` → `release` → `main` (tagged `vX.Y.Z`).

## License

[MIT](LICENSE) · © 2026 Imudaypamu · Source: [github.com/Imudaypamu/data-lineage-mapper](https://github.com/Imudaypamu/data-lineage-mapper)
<!-- common:end -->
