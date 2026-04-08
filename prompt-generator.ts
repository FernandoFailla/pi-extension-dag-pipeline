/**
 * Prompt Generator
 *
 * Generates implementation prompts for the data pipeline based on the DAG structure.
 */

import { type DAGState, type DAGNode, topologicalSort, validateDAG, getNodeInputs, getNodeOutputs } from "./dag-types";

export function generatePipelinePrompt(
  state: DAGState,
  language: string = "typescript",
  framework?: string
): string {
  if (state.nodes.length === 0) {
    return `# Data Pipeline Implementation Request

The DAG is currently empty. Please use the /dag command to visually create a pipeline, or use the dag_add_node and dag_connect tools to build one programmatically.

Once you have defined your pipeline structure, run /dag-prompt again to generate implementation instructions.`;
  }

  const validation = validateDAG(state);
  const lines: string[] = [];

  // Header
  lines.push("# Data Pipeline Implementation Request");
  lines.push("");
  lines.push(`Please implement the following data pipeline in **${language}**${framework ? ` using the **${framework}** framework` : ""}.`);
  lines.push("");

  // Pipeline metadata
  if (state.metadata.name !== "Untitled Pipeline") {
    lines.push(`## Pipeline: ${state.metadata.name}`);
    lines.push("");
  }
  if (state.metadata.description) {
    lines.push(state.metadata.description);
    lines.push("");
  }

  // Validation warnings
  if (!validation.valid || validation.errors.length > 0) {
    lines.push("## ⚠️ Validation Issues");
    lines.push("");
    for (const error of validation.errors) {
      lines.push(`- ${error}`);
    }
    lines.push("");
    lines.push("Please address these issues in the implementation or suggest corrections.");
    lines.push("");
  }

  // Pipeline structure overview
  lines.push("## Pipeline Structure");
  lines.push("");
  lines.push("```");
  lines.push(generateAsciiDiagram(state));
  lines.push("```");
  lines.push("");

  // Execution order
  const sortedNodes = topologicalSort(state);
  lines.push("## Execution Order");
  lines.push("");
  lines.push("The pipeline should execute in the following order:");
  lines.push("");
  for (let i = 0; i < sortedNodes.length; i++) {
    const node = sortedNodes[i];
    lines.push(`${i + 1}. **${node.name}** (${node.type}${node.subtype ? `: ${node.subtype}` : ""})`);
  }
  lines.push("");

  // Detailed node specifications
  lines.push("## Node Specifications");
  lines.push("");

  const sources = state.nodes.filter(n => n.type === "source");
  const transforms = state.nodes.filter(n => n.type === "transform");
  const sinks = state.nodes.filter(n => n.type === "sink");

  if (sources.length > 0) {
    lines.push("### Data Sources");
    lines.push("");
    for (const node of sources) {
      lines.push(...generateNodeSpec(state, node, language));
    }
  }

  if (transforms.length > 0) {
    lines.push("### Data Transformations");
    lines.push("");
    for (const node of transforms) {
      lines.push(...generateNodeSpec(state, node, language));
    }
  }

  if (sinks.length > 0) {
    lines.push("### Data Sinks");
    lines.push("");
    for (const node of sinks) {
      lines.push(...generateNodeSpec(state, node, language));
    }
  }

  // Implementation requirements
  lines.push("## Implementation Requirements");
  lines.push("");
  lines.push("Please implement this pipeline with the following considerations:");
  lines.push("");
  lines.push("1. **Error Handling**: Each node should handle errors gracefully and provide meaningful error messages.");
  lines.push("2. **Logging**: Include appropriate logging for debugging and monitoring.");
  lines.push("3. **Type Safety**: Use proper typing for data flowing between nodes.");
  lines.push("4. **Streaming**: Where possible, use streaming/lazy evaluation to handle large datasets efficiently.");
  lines.push("5. **Testing**: Include unit tests for individual transformations.");
  lines.push("6. **Configuration**: Make connection strings, file paths, and other settings configurable.");
  lines.push("");

  // Language-specific suggestions
  lines.push(...getLanguageSpecificGuidelines(language, framework, state));

  // Data flow
  lines.push("## Data Flow");
  lines.push("");
  for (const node of sortedNodes) {
    const inputs = getNodeInputs(state, node.id);
    const outputs = getNodeOutputs(state, node.id);

    if (inputs.length > 0 || outputs.length > 0) {
      lines.push(`### ${node.name} (${node.id})`);
      lines.push("");
      if (inputs.length > 0) {
        lines.push(`- **Receives from**: ${inputs.map(n => n.name).join(", ")}`);
      }
      if (outputs.length > 0) {
        lines.push(`- **Sends to**: ${outputs.map(n => n.name).join(", ")}`);
      }
      if (node.description) {
        lines.push(`- **Purpose**: ${node.description}`);
      }
      lines.push("");
    }
  }

  // Final notes
  lines.push("---");
  lines.push("");
  lines.push("Please provide:");
  lines.push("");
  lines.push("1. The complete implementation code");
  lines.push("2. A brief explanation of key design decisions");
  lines.push("3. Instructions for running the pipeline");
  lines.push("4. Any dependencies that need to be installed");
  lines.push("");

  return lines.join("\n");
}

function generateNodeSpec(state: DAGState, node: DAGNode, language: string): string[] {
  const lines: string[] = [];
  const inputs = getNodeInputs(state, node.id);
  const outputs = getNodeOutputs(state, node.id);

  lines.push(`#### ${node.name} (\`${node.id}\`)`);
  lines.push("");

  // Basic info
  lines.push(`- **Type**: ${node.type}`);
  if (node.subtype) {
    lines.push(`- **Subtype**: ${node.subtype}`);
  }
  if (node.description) {
    lines.push(`- **Description**: ${node.description}`);
  }

  // Connections
  if (inputs.length > 0) {
    lines.push(`- **Input from**: ${inputs.map(n => `${n.name} (${n.id})`).join(", ")}`);
  }
  if (outputs.length > 0) {
    lines.push(`- **Output to**: ${outputs.map(n => `${n.name} (${n.id})`).join(", ")}`);
  }

  // Configuration
  if (Object.keys(node.config).length > 0) {
    lines.push(`- **Configuration**:`);
    lines.push("  ```json");
    lines.push(`  ${JSON.stringify(node.config, null, 2).split("\n").join("\n  ")}`);
    lines.push("  ```");
  }

  // Subtype-specific guidelines
  const guidelines = getSubtypeGuidelines(node, language);
  if (guidelines.length > 0) {
    lines.push("");
    lines.push("**Implementation hints**:");
    for (const hint of guidelines) {
      lines.push(`- ${hint}`);
    }
  }

  lines.push("");
  return lines;
}

function getSubtypeGuidelines(node: DAGNode, language: string): string[] {
  const hints: string[] = [];

  // Source subtypes
  if (node.type === "source") {
    switch (node.subtype?.toLowerCase()) {
      case "csv":
        hints.push("Parse CSV with proper handling of quoted fields and different delimiters");
        hints.push("Handle encoding issues (UTF-8, Latin-1)");
        if (language === "typescript") hints.push("Consider using `csv-parse` or `papaparse`");
        if (language === "python") hints.push("Consider using `pandas.read_csv` or `csv` module");
        break;
      case "json":
        hints.push("Handle JSON streaming for large files (JSON Lines format)");
        hints.push("Validate JSON schema if applicable");
        break;
      case "postgres":
      case "mysql":
      case "database":
        hints.push("Use connection pooling for efficiency");
        hints.push("Use parameterized queries to prevent SQL injection");
        hints.push("Consider cursor-based fetching for large result sets");
        break;
      case "api":
      case "http":
        hints.push("Handle rate limiting and retries");
        hints.push("Parse pagination if applicable");
        hints.push("Handle authentication (API keys, OAuth)");
        break;
      case "kafka":
      case "queue":
        hints.push("Handle consumer groups and offset management");
        hints.push("Implement proper acknowledgment");
        break;
    }
  }

  // Transform subtypes
  if (node.type === "transform") {
    switch (node.subtype?.toLowerCase()) {
      case "filter":
        hints.push("Accept a predicate function for flexible filtering");
        hints.push("Log filtered-out records count for debugging");
        break;
      case "map":
        hints.push("Accept a mapping function for flexible transformation");
        hints.push("Handle null/undefined values gracefully");
        break;
      case "aggregate":
      case "reduce":
        hints.push("Support multiple aggregation functions (sum, avg, count, min, max)");
        hints.push("Handle grouping by multiple keys");
        break;
      case "join":
        hints.push("Support different join types (inner, left, right, outer)");
        hints.push("Handle memory efficiently for large datasets");
        break;
      case "sort":
        hints.push("Support multiple sort keys and directions");
        hints.push("Use external sort for very large datasets");
        break;
      case "dedupe":
      case "distinct":
        hints.push("Support deduplication by specific keys");
        hints.push("Choose first/last record for duplicates");
        break;
      case "enrich":
        hints.push("Handle lookup cache for performance");
        hints.push("Handle missing enrichment data gracefully");
        break;
    }
  }

  // Sink subtypes
  if (node.type === "sink") {
    switch (node.subtype?.toLowerCase()) {
      case "csv":
        hints.push("Support configurable delimiters and quoting");
        hints.push("Include header row option");
        break;
      case "json":
        hints.push("Support pretty-printing option");
        hints.push("Support JSON Lines for streaming output");
        break;
      case "postgres":
      case "mysql":
      case "database":
        hints.push("Use batch inserts for performance");
        hints.push("Handle upserts (insert or update on conflict)");
        hints.push("Use transactions for data integrity");
        break;
      case "api":
      case "http":
        hints.push("Handle batch uploads if supported");
        hints.push("Implement retry logic with exponential backoff");
        break;
      case "s3":
      case "gcs":
      case "blob":
        hints.push("Use multipart uploads for large files");
        hints.push("Set appropriate content types and metadata");
        break;
    }
  }

  return hints;
}

function getLanguageSpecificGuidelines(language: string, framework: string | undefined, state: DAGState): string[] {
  const lines: string[] = [];

  lines.push("## Technology Guidelines");
  lines.push("");

  switch (language.toLowerCase()) {
    case "typescript":
      lines.push("### TypeScript Implementation");
      lines.push("");
      lines.push("- Use strict TypeScript with proper type definitions for all data structures");
      lines.push("- Use async/await for asynchronous operations");
      lines.push("- Consider using `AsyncIterable` for streaming data between nodes");
      lines.push("");

      if (!framework) {
        lines.push("**Suggested packages:**");
        lines.push("- `csv-parse` / `csv-stringify` - CSV handling");
        lines.push("- `pg` - PostgreSQL");
        lines.push("- `mysql2` - MySQL");
        lines.push("- `axios` or `node-fetch` - HTTP requests");
        lines.push("");
      }
      break;

    case "python":
      lines.push("### Python Implementation");
      lines.push("");
      lines.push("- Use type hints for all functions");
      lines.push("- Use generators for memory-efficient streaming");
      lines.push("- Consider using `asyncio` for concurrent I/O");
      lines.push("");

      if (framework === "prefect") {
        lines.push("**Prefect-specific:**");
        lines.push("- Define tasks with `@task` decorator");
        lines.push("- Define flow with `@flow` decorator");
        lines.push("- Use Prefect logging");
        lines.push("");
      } else if (framework === "dagster") {
        lines.push("**Dagster-specific:**");
        lines.push("- Define assets with `@asset` decorator");
        lines.push("- Use `@op` for operations");
        lines.push("- Define pipelines with `@job`");
        lines.push("");
      } else if (framework === "apache-beam") {
        lines.push("**Apache Beam-specific:**");
        lines.push("- Use `PTransform` for each node");
        lines.push("- Build pipeline with `Pipeline()`");
        lines.push("- Use `ParDo` for custom transformations");
        lines.push("");
      } else {
        lines.push("**Suggested packages:**");
        lines.push("- `pandas` - Data manipulation");
        lines.push("- `psycopg2` - PostgreSQL");
        lines.push("- `requests` - HTTP requests");
        lines.push("- `pydantic` - Data validation");
        lines.push("");
      }
      break;

    case "go":
      lines.push("### Go Implementation");
      lines.push("");
      lines.push("- Use channels for passing data between pipeline stages");
      lines.push("- Use goroutines for concurrent processing");
      lines.push("- Implement proper context cancellation");
      lines.push("- Use interfaces for testable node implementations");
      lines.push("");
      break;

    case "rust":
      lines.push("### Rust Implementation");
      lines.push("");
      lines.push("- Use `async-trait` for async node interfaces");
      lines.push("- Use `tokio` or `async-std` for async runtime");
      lines.push("- Use `serde` for serialization");
      lines.push("- Consider using `futures::Stream` for streaming data");
      lines.push("");
      break;
  }

  return lines;
}

function generateAsciiDiagram(state: DAGState): string {
  const lines: string[] = [];

  if (state.nodes.length === 0) {
    return "(empty pipeline)";
  }

  // Find root nodes (no incoming edges)
  const roots = state.nodes.filter(n =>
    !state.edges.some(e => e.to === n.id)
  );

  const rendered = new Set<string>();

  const getNodeSymbol = (type: string): string => {
    switch (type) {
      case "source": return "[S]";
      case "transform": return "[T]";
      case "sink": return "[K]";
      default: return "[?]";
    }
  };

  const renderBranch = (nodeId: string, prefix: string, isLast: boolean): void => {
    if (rendered.has(nodeId)) {
      lines.push(`${prefix}${isLast ? "└" : "├"}── (${nodeId}) <circular>`);
      return;
    }
    rendered.add(nodeId);

    const node = state.nodes.find(n => n.id === nodeId);
    if (!node) return;

    const symbol = getNodeSymbol(node.type);
    const connector = isLast ? "└" : "├";
    lines.push(`${prefix}${connector}── ${symbol} ${node.name}`);

    const children = state.edges.filter(e => e.from === nodeId);
    const childPrefix = prefix + (isLast ? "    " : "│   ");

    for (let i = 0; i < children.length; i++) {
      renderBranch(children[i].to, childPrefix, i === children.length - 1);
    }
  };

  for (let i = 0; i < roots.length; i++) {
    renderBranch(roots[i].id, "", i === roots.length - 1);
  }

  // Show disconnected nodes
  const disconnected = state.nodes.filter(n => !rendered.has(n.id));
  if (disconnected.length > 0) {
    lines.push("");
    lines.push("(disconnected):");
    for (const node of disconnected) {
      lines.push(`    ${getNodeSymbol(node.type)} ${node.name}`);
    }
  }

  return lines.join("\n");
}
