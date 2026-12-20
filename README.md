# 🌬 Airflow DAG Visualizer

© 2026 Imudaypamu · Source: [github.com/Imudaypamu/airflow-dag-visualizer](https://github.com/Imudaypamu/airflow-dag-visualizer)

![VS Code](https://img.shields.io/badge/VS%20Code-%5E1.85-007ACC?logo=visualstudiocode) ![License](https://img.shields.io/badge/license-MIT-green) ![Dependencies](https://img.shields.io/badge/runtime%20deps-0-brightgreen) ![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.x-017CEE?logo=apacheairflow&logoColor=white)

**See your Airflow DAG while you write it, with no Airflow install, no scheduler and no `airflow dags test`.** The extension statically parses DAG files and draws an interactive task graph. It highlights the critical path, shows parallelism, and reviews the DAG for common production mistakes. Works for Amazon MWAA, Astronomer, Cloud Composer and self-hosted Airflow.

---

## Features

### 🗺 Interactive graph
- Understands `with DAG(...)`, `dag = DAG(...)` and `@dag`, classic **operators and sensors** (any provider), **TaskFlow** (`@task`, `@task.branch`, `@task.sensor`, `.override(task_id=…)`, `.expand()`), and **TaskGroups** (nested, with `group.task` ids).
- Dependencies from `a >> b`, `a << b`, lists `a >> [b, c] >> d`, `chain()`, `cross_downstream()`, `set_upstream/set_downstream`, TaskGroup-to-TaskGroup links, and **TaskFlow data passing** (`load(transform(extract()))`).
- Nodes are coloured by kind: Sensor, Python/TaskFlow, AWS (Glue, EMR, S3, Redshift, Lambda…), Spark, SQL, Bash/Container, Branch, Trigger and Empty. Lint flags appear on the nodes.
- **Critical path**, depth, **max parallelism by level**, roots and leaves. Click a task for its upstream/downstream, retries, trigger rule and sensor mode, and jump to source.
- **Live update** while you type, plus a **CodeLens** above each DAG: `Visualize "sales_lakehouse_nightly" · 12 tasks · score 77`.

### ✅ Best-practice checks (Problems panel + dashboard)
| Code | Check |
|---|---|
| AF001 / AF002 | Duplicate or invalid `task_id` |
| AF003 | Dependency cycle |
| AF010 / AF011 | Sensors in poke mode, sensors without timeout |
| AF012 / AF013 / AF014 | SubDagOperator, DummyOperator, `provide_context` (deprecated) |
| AF015 | Lambda callables |
| AF016 | Hard-coded passwords or AWS keys in operator args |
| AF020 | Tasks with no dependencies |
| AF030 | `schedule_interval` (deprecated, removed in Airflow 3) |
| AF031 | Dynamic `start_date` (`datetime.now()`, `days_ago`) |
| AF032 / AF033 / AF034 | `catchup` not set, no tags, no retries |
| AF040 | `Variable.get()` at module level (DB hit on every parse) |
| AF041 | Heavy top-level imports (pandas, numpy, torch…) |
| AF050 | Very large DAGs |

### 📚 Workspace view
Every DAG in the repo with schedule, task count, depth, tags and health score. Click one to open its graph.

## Commands
| Command | Keybinding | Description |
|---|---|---|
| `Airflow: Visualize DAG` | `Ctrl+Alt+D` | Graph for the current file (also in the editor title and Explorer menus) |
| `Airflow: Show All DAGs in Workspace` | | Workspace overview |
| `Airflow: Open Sample DAG` | | Bundled lakehouse DAG |

## Settings
| Setting | Default | Description |
|---|---|---|
| `airflowDag.codeLens` | `true` | CodeLens above DAG definitions |
| `airflowDag.diagnostics` | `true` | Lint findings in the Problems panel |
| `airflowDag.minSeverity` | `warning` | Lowest diagnostic severity |
| `airflowDag.liveUpdate` | `true` | Refresh the graph while editing |
| `airflowDag.dagsGlob` | `**/*.py` | Files scanned for the workspace view |
| `airflowDag.maxFiles` | `3000` | Scan limit |

## Samples
- [`sales_lakehouse_dag.py`](samples/sales_lakehouse_dag.py): S3 sensors → Glue TaskGroup → EMR TaskGroup → Redshift, with a few deliberate issues.
- [`clickstream_taskflow_dag.py`](samples/clickstream_taskflow_dag.py): TaskFlow with `.override`, data passing and a branch.

## How it works
The DAG file is parsed as text (comments stripped, brackets and strings respected). Nothing is executed, so dynamic DAGs built in loops or from config files are shown as far as they can be resolved statically.

<!-- common:start -->
## Installation

**From a release (recommended)**

1. Download `airflow-dag-visualizer-x.y.z.vsix` from the [Releases](https://github.com/Imudaypamu/airflow-dag-visualizer/releases) page.
2. In VS Code, open the Extensions view → `⋯` menu → **Install from VSIX…** and pick the file.
   Or from a terminal: `code --install-extension airflow-dag-visualizer-1.0.0.vsix`

**From source**

```bash
git clone https://github.com/Imudaypamu/airflow-dag-visualizer.git
cd airflow-dag-visualizer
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

[MIT](LICENSE) · © 2026 Imudaypamu · Source: [github.com/Imudaypamu/airflow-dag-visualizer](https://github.com/Imudaypamu/airflow-dag-visualizer)
<!-- common:end -->
