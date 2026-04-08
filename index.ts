/**
 * DAG Pipeline Builder Extension
 *
 * Visual creation and editing of DAGs for data pipelines.
 * Both the user and AI can interact with the DAG through commands and tools.
 *
 * Commands:
 *   /dag - Open the visual DAG editor
 *   /dag-prompt - Generate a prompt with instructions for implementing the pipeline
 *
 * Tools (for AI):
 *   dag_view - View the current DAG structure
 *   dag_add_node - Add a node to the DAG
 *   dag_remove_node - Remove a node from the DAG
 *   dag_connect - Connect two nodes
 *   dag_disconnect - Disconnect two nodes
 *   dag_update_node - Update node properties
 *   dag_clear - Clear the entire DAG
 *   dag_generate_prompt - Generate implementation prompt
 */

import type { ExtensionAPI, ExtensionContext } from "@mariozechner/pi-coding-agent";
import { Type, type Static } from "@sinclair/typebox";
import { StringEnum } from "@mariozechner/pi-ai";
import { DAGComponent } from "./dag-component";
import { type DAGState, type DAGNode, type DAGEdge, type DAGGroup, NodeType, createEmptyState, serializeDAG, deserializeDAG, createGroupFromNodes, instantiateGroupAsNode } from "./dag-types";
import { generatePipelinePrompt } from "./prompt-generator";
import { createWebServer, type DAGWebServer } from "./web-server";

const DAG_SAVE_TYPE = "dag-pipeline-state";

let currentState: DAGState = createEmptyState();
let webServer: DAGWebServer | null = null;

function loadState(ctx: ExtensionContext): void {
  const entries = ctx.sessionManager.getEntries();
  for (let i = entries.length - 1; i >= 0; i--) {
    const entry = entries[i];
    if (entry.type === "custom" && entry.customType === DAG_SAVE_TYPE) {
      try {
        currentState = deserializeDAG(entry.data);
        return;
      } catch (e) {
        // Invalid state, start fresh
      }
    }
  }
  currentState = createEmptyState();
}

function saveState(pi: ExtensionAPI): void {
  pi.appendEntry(DAG_SAVE_TYPE, serializeDAG(currentState));
}

function formatDAGText(state: DAGState): string {
  if (state.nodes.length === 0) {
    return "DAG is empty. No nodes defined.";
  }

  const lines: string[] = [];
  lines.push("=== Current DAG Structure ===\n");

  // Group nodes by type
  const sources = state.nodes.filter(n => n.type === "source");
  const transforms = state.nodes.filter(n => n.type === "transform");
  const sinks = state.nodes.filter(n => n.type === "sink");

  if (sources.length > 0) {
    lines.push("SOURCES:");
    for (const node of sources) {
      lines.push(`  [${node.id}] ${node.name} (${node.subtype || "generic"})`);
      if (node.description) lines.push(`      Description: ${node.description}`);
      if (Object.keys(node.config).length > 0) {
        lines.push(`      Config: ${JSON.stringify(node.config)}`);
      }
    }
    lines.push("");
  }

  if (transforms.length > 0) {
    lines.push("TRANSFORMS:");
    for (const node of transforms) {
      lines.push(`  [${node.id}] ${node.name} (${node.subtype || "generic"})`);
      if (node.description) lines.push(`      Description: ${node.description}`);
      if (Object.keys(node.config).length > 0) {
        lines.push(`      Config: ${JSON.stringify(node.config)}`);
      }
    }
    lines.push("");
  }

  if (sinks.length > 0) {
    lines.push("SINKS:");
    for (const node of sinks) {
      lines.push(`  [${node.id}] ${node.name} (${node.subtype || "generic"})`);
      if (node.description) lines.push(`      Description: ${node.description}`);
      if (Object.keys(node.config).length > 0) {
        lines.push(`      Config: ${JSON.stringify(node.config)}`);
      }
    }
    lines.push("");
  }

  if (state.edges.length > 0) {
    lines.push("CONNECTIONS:");
    for (const edge of state.edges) {
      const fromNode = state.nodes.find(n => n.id === edge.from);
      const toNode = state.nodes.find(n => n.id === edge.to);
      if (fromNode && toNode) {
        lines.push(`  ${fromNode.name} [${edge.from}] --> ${toNode.name} [${edge.to}]`);
      }
    }
    lines.push("");
  }

  // Show data flow
  lines.push("DATA FLOW:");
  const visited = new Set<string>();
  const roots = state.nodes.filter(n =>
    !state.edges.some(e => e.to === n.id)
  );

  function printFlow(nodeId: string, indent: number): void {
    if (visited.has(nodeId)) {
      lines.push(" ".repeat(indent) + `[${nodeId}] (circular ref)`);
      return;
    }
    visited.add(nodeId);
    const node = state.nodes.find(n => n.id === nodeId);
    if (!node) return;

    const prefix = " ".repeat(indent);
    const symbol = node.type === "source" ? "📥" : node.type === "sink" ? "📤" : "⚙️";
    lines.push(`${prefix}${symbol} ${node.name} [${node.id}]`);

    const outgoing = state.edges.filter(e => e.from === nodeId);
    for (const edge of outgoing) {
      lines.push(`${prefix}  ↓`);
      printFlow(edge.to, indent);
    }
  }

  for (const root of roots) {
    printFlow(root.id, 2);
    lines.push("");
  }

  return lines.join("\n");
}

function createDAGSummary(state: DAGState): string {
  if (state.nodes.length === 0) return "Pipeline is empty.";
  
  const lines: string[] = [];
  lines.push(`Pipeline has ${state.nodes.length} nodes and ${state.edges.length} connections.`);
  lines.push("");
  
  // List nodes by type
  const sources = state.nodes.filter(n => n.type === "source");
  const transforms = state.nodes.filter(n => n.type === "transform");
  const sinks = state.nodes.filter(n => n.type === "sink");
  
  if (sources.length > 0) {
    lines.push("Sources: " + sources.map(n => `${n.name} (${n.subtype || n.type})`).join(", "));
  }
  if (transforms.length > 0) {
    lines.push("Transforms: " + transforms.map(n => `${n.name} (${n.subtype || n.type})`).join(", "));
  }
  if (sinks.length > 0) {
    lines.push("Sinks: " + sinks.map(n => `${n.name} (${n.subtype || n.type})`).join(", "));
  }
  
  // Show flow
  lines.push("");
  lines.push("Flow:");
  state.edges.forEach(e => {
    const from = state.nodes.find(n => n.id === e.from);
    const to = state.nodes.find(n => n.id === e.to);
    if (from && to) {
      lines.push(`  ${from.name} → ${to.name}`);
    }
  });
  
  return lines.join("\n");
}

export default function (pi: ExtensionAPI) {
  // Load state on session start
  pi.on("session_start", async (_event, ctx) => {
    loadState(ctx);
  });

  // Inject DAG context before each agent turn
  pi.on("agent_turn_submit", async (_event, _ctx) => {
    if (currentState.nodes.length === 0) {
      return; // No DAG to inject
    }

    // Create a compact summary of the current pipeline
    const summary = createDAGSummary(currentState);
    
    return {
      injectContext: `\n<current_pipeline>\n${summary}\n</current_pipeline>\n`
    };
  });

  // ==================== COMMANDS ====================

  pi.registerCommand("dag", {
    description: "Open the visual DAG pipeline editor",
    handler: async (_args, ctx) => {
      if (!ctx.hasUI) {
        ctx.ui.notify("DAG editor requires interactive mode", "error");
        return;
      }

      await ctx.ui.custom((tui, theme, _kb, done) => {
        return new DAGComponent(
          tui,
          theme,
          currentState,
          (newState) => {
            currentState = newState;
            saveState(pi);
          },
          () => done(undefined)
        );
      });
    },
  });

  pi.registerCommand("dag-prompt", {
    description: "Generate a prompt for implementing the data pipeline",
    handler: async (_args, ctx) => {
      const prompt = generatePipelinePrompt(currentState);
      ctx.ui.setEditorText(prompt);
      ctx.ui.notify("Pipeline prompt generated and added to editor", "success");
    },
  });

  pi.registerCommand("dag-show", {
    description: "Show the current DAG structure in text format",
    handler: async (_args, ctx) => {
      const text = formatDAGText(currentState);
      ctx.ui.notify(text, "info");
    },
  });

  pi.registerCommand("dag-web", {
    description: "Open the DAG pipeline editor in a web browser",
    handler: async (_args, ctx) => {
      try {
        // Start web server if not running
        if (!webServer) {
          webServer = createWebServer(currentState, (newState) => {
            currentState = newState;
            saveState(pi);
          });
        }

        const port = webServer.getPort() || await webServer.start();
        const url = `http://localhost:${port}`;

        // Update server with current state
        webServer.updateState(currentState);

        // Open browser
        const { exec } = await import("child_process");
        const platform = process.platform;
        const openCmd = platform === "darwin" ? "open" : platform === "win32" ? "start" : "xdg-open";
        exec(`${openCmd} ${url}`);

        ctx.ui.notify(`DAG Web UI opened at ${url}`, "success");
      } catch (error) {
        ctx.ui.notify(`Failed to start web server: ${error}`, "error");
      }
    },
  });

  pi.registerCommand("dag-web-stop", {
    description: "Stop the DAG web server",
    handler: async (_args, ctx) => {
      if (webServer) {
        webServer.stop();
        webServer = null;
        ctx.ui.notify("DAG web server stopped", "info");
      } else {
        ctx.ui.notify("Web server is not running", "info");
      }
    },
  });

  // ==================== TOOLS (for AI) ====================

  // View the current DAG
  pi.registerTool({
    name: "dag_view",
    label: "View DAG",
    description: "View the current data pipeline DAG structure",
    promptSnippet: "View the current data pipeline DAG structure with nodes and connections",
    parameters: Type.Object({}),
    async execute() {
      const text = formatDAGText(currentState);
      return {
        content: [{ type: "text", text }],
        details: { state: serializeDAG(currentState) },
      };
    },
  });

  // Add a node
  const AddNodeParams = Type.Object({
    id: Type.String({ description: "Unique identifier for the node" }),
    name: Type.String({ description: "Display name for the node" }),
    type: StringEnum(["source", "transform", "sink"] as const, {
      description: "Node type: source (data input), transform (processing), sink (data output)",
    }),
    subtype: Type.Optional(Type.String({
      description: "Specific subtype (e.g., 'csv', 'postgres', 'filter', 'map', 'aggregate', 'join')",
    })),
    description: Type.Optional(Type.String({ description: "Description of what this node does" })),
    config: Type.Optional(Type.Record(Type.String(), Type.Any(), {
      description: "Configuration parameters for the node",
    })),
  });

  pi.registerTool({
    name: "dag_add_node",
    label: "Add DAG Node",
    description: "Add a new node to the data pipeline DAG",
    promptSnippet: "Add a node to the data pipeline (source/transform/sink)",
    promptGuidelines: [
      "Use dag_add_node to add sources, transforms, and sinks to the pipeline",
      "Common subtypes: source (csv, json, postgres, mysql, api), transform (filter, map, aggregate, join, sort), sink (csv, json, postgres, api)",
    ],
    parameters: AddNodeParams,
    async execute(_toolCallId, params) {
      // Check if node already exists
      if (currentState.nodes.some(n => n.id === params.id)) {
        return {
          content: [{ type: "text", text: `Error: Node with id '${params.id}' already exists` }],
          details: {},
          isError: true,
        };
      }

      const node: DAGNode = {
        id: params.id,
        name: params.name,
        type: params.type as NodeType,
        subtype: params.subtype,
        description: params.description || "",
        config: params.config || {},
        x: 100 + (currentState.nodes.length % 4) * 200,
        y: 50 + Math.floor(currentState.nodes.length / 4) * 120,
      };

      currentState.nodes.push(node);
      saveState(pi);

      return {
        content: [{ type: "text", text: `Added ${params.type} node '${params.name}' [${params.id}]` }],
        details: { node },
      };
    },
  });

  // Remove a node
  pi.registerTool({
    name: "dag_remove_node",
    label: "Remove DAG Node",
    description: "Remove a node and its connections from the DAG",
    promptSnippet: "Remove a node from the data pipeline",
    parameters: Type.Object({
      id: Type.String({ description: "ID of the node to remove" }),
    }),
    async execute(_toolCallId, params) {
      const nodeIndex = currentState.nodes.findIndex(n => n.id === params.id);
      if (nodeIndex === -1) {
        return {
          content: [{ type: "text", text: `Error: Node '${params.id}' not found` }],
          details: {},
          isError: true,
        };
      }

      const node = currentState.nodes[nodeIndex];
      currentState.nodes.splice(nodeIndex, 1);
      currentState.edges = currentState.edges.filter(
        e => e.from !== params.id && e.to !== params.id
      );
      saveState(pi);

      return {
        content: [{ type: "text", text: `Removed node '${node.name}' [${params.id}] and its connections` }],
        details: { removedNode: node },
      };
    },
  });

  // Connect two nodes
  pi.registerTool({
    name: "dag_connect",
    label: "Connect DAG Nodes",
    description: "Create a connection (edge) between two nodes in the DAG",
    promptSnippet: "Connect two nodes in the data pipeline (create data flow)",
    parameters: Type.Object({
      from: Type.String({ description: "ID of the source node" }),
      to: Type.String({ description: "ID of the target node" }),
    }),
    async execute(_toolCallId, params) {
      const fromNode = currentState.nodes.find(n => n.id === params.from);
      const toNode = currentState.nodes.find(n => n.id === params.to);

      if (!fromNode) {
        return {
          content: [{ type: "text", text: `Error: Source node '${params.from}' not found` }],
          details: {},
          isError: true,
        };
      }
      if (!toNode) {
        return {
          content: [{ type: "text", text: `Error: Target node '${params.to}' not found` }],
          details: {},
          isError: true,
        };
      }

      // Check if connection already exists
      if (currentState.edges.some(e => e.from === params.from && e.to === params.to)) {
        return {
          content: [{ type: "text", text: `Connection from '${params.from}' to '${params.to}' already exists` }],
          details: {},
        };
      }

      // Check for cycles (simple check - would need more complex algo for full DAG validation)
      // For now, just prevent direct back-edges
      if (currentState.edges.some(e => e.from === params.to && e.to === params.from)) {
        return {
          content: [{ type: "text", text: `Error: Would create a cycle (back-edge exists)` }],
          details: {},
          isError: true,
        };
      }

      const edge: DAGEdge = {
        id: `${params.from}->${params.to}`,
        from: params.from,
        to: params.to,
      };

      currentState.edges.push(edge);
      saveState(pi);

      return {
        content: [{ type: "text", text: `Connected '${fromNode.name}' -> '${toNode.name}'` }],
        details: { edge },
      };
    },
  });

  // Disconnect two nodes
  pi.registerTool({
    name: "dag_disconnect",
    label: "Disconnect DAG Nodes",
    description: "Remove a connection between two nodes in the DAG",
    promptSnippet: "Disconnect two nodes in the data pipeline",
    parameters: Type.Object({
      from: Type.String({ description: "ID of the source node" }),
      to: Type.String({ description: "ID of the target node" }),
    }),
    async execute(_toolCallId, params) {
      const edgeIndex = currentState.edges.findIndex(
        e => e.from === params.from && e.to === params.to
      );

      if (edgeIndex === -1) {
        return {
          content: [{ type: "text", text: `Error: No connection from '${params.from}' to '${params.to}'` }],
          details: {},
          isError: true,
        };
      }

      currentState.edges.splice(edgeIndex, 1);
      saveState(pi);

      return {
        content: [{ type: "text", text: `Disconnected '${params.from}' from '${params.to}'` }],
        details: {},
      };
    },
  });

  // Update node
  const UpdateNodeParams = Type.Object({
    id: Type.String({ description: "ID of the node to update" }),
    name: Type.Optional(Type.String({ description: "New display name" })),
    subtype: Type.Optional(Type.String({ description: "New subtype" })),
    description: Type.Optional(Type.String({ description: "New description" })),
    config: Type.Optional(Type.Record(Type.String(), Type.Any(), {
      description: "Updated configuration (merged with existing)",
    })),
  });

  pi.registerTool({
    name: "dag_update_node",
    label: "Update DAG Node",
    description: "Update properties of an existing node",
    promptSnippet: "Update a node's name, subtype, description, or config",
    parameters: UpdateNodeParams,
    async execute(_toolCallId, params) {
      const node = currentState.nodes.find(n => n.id === params.id);
      if (!node) {
        return {
          content: [{ type: "text", text: `Error: Node '${params.id}' not found` }],
          details: {},
          isError: true,
        };
      }

      if (params.name !== undefined) node.name = params.name;
      if (params.subtype !== undefined) node.subtype = params.subtype;
      if (params.description !== undefined) node.description = params.description;
      if (params.config !== undefined) {
        node.config = { ...node.config, ...params.config };
      }

      saveState(pi);

      return {
        content: [{ type: "text", text: `Updated node '${node.name}' [${params.id}]` }],
        details: { node },
      };
    },
  });

  // Clear the DAG
  pi.registerTool({
    name: "dag_clear",
    label: "Clear DAG",
    description: "Remove all nodes and connections from the DAG",
    promptSnippet: "Clear the entire data pipeline DAG",
    parameters: Type.Object({}),
    async execute() {
      const oldCount = currentState.nodes.length;
      currentState = createEmptyState();
      saveState(pi);

      return {
        content: [{ type: "text", text: `Cleared DAG (removed ${oldCount} nodes)` }],
        details: {},
      };
    },
  });

  // Generate implementation prompt
  pi.registerTool({
    name: "dag_generate_prompt",
    label: "Generate Pipeline Prompt",
    description: "Generate a detailed prompt with instructions for implementing the data pipeline",
    promptSnippet: "Generate implementation instructions for the current data pipeline",
    parameters: Type.Object({
      language: Type.Optional(StringEnum(["typescript", "python", "go", "rust"] as const, {
        description: "Target programming language (default: typescript)",
      })),
      framework: Type.Optional(Type.String({
        description: "Specific framework to use (e.g., 'apache-beam', 'prefect', 'dagster', 'nodejs-streams')",
      })),
    }),
    async execute(_toolCallId, params) {
      const prompt = generatePipelinePrompt(currentState, params.language, params.framework);
      return {
        content: [{ type: "text", text: prompt }],
        details: { state: serializeDAG(currentState) },
      };
    },
  });

  // ==================== GROUP TOOLS ====================

  // Create a reusable group from selected nodes
  pi.registerTool({
    name: "dag_create_group",
    label: "Create Group",
    description: "Create a reusable group/component from a sequence of nodes. The group can be instantiated multiple times.",
    promptSnippet: "Create a reusable group from selected nodes in the pipeline",
    parameters: Type.Object({
      nodeIds: Type.Array(Type.String(), { description: "IDs of nodes to include in the group" }),
      name: Type.String({ description: "Name for the group" }),
      description: Type.Optional(Type.String({ description: "Description of what this group does" })),
    }),
    async execute(_toolCallId, params) {
      const group = createGroupFromNodes(
        currentState,
        params.nodeIds,
        params.name,
        params.description || ""
      );

      if (!group) {
        return {
          content: [{ type: "text", text: "Error: Could not create group. Make sure the node IDs exist." }],
          details: {},
          isError: true,
        };
      }

      // Initialize groups array if needed
      if (!currentState.groups) {
        currentState.groups = [];
      }
      
      currentState.groups.push(group);
      saveState(pi);

      return {
        content: [{
          type: "text",
          text: `Created group '${group.name}' [${group.id}] with ${group.nodes.length} nodes.\n` +
                `Inputs: ${group.inputs.map(i => i.name).join(", ") || "none"}\n` +
                `Outputs: ${group.outputs.map(o => o.name).join(", ") || "none"}`
        }],
        details: { group },
      };
    },
  });

  // List available groups
  pi.registerTool({
    name: "dag_list_groups",
    label: "List Groups",
    description: "List all available reusable groups/components",
    promptSnippet: "List available reusable groups in the pipeline",
    parameters: Type.Object({}),
    async execute() {
      const groups = currentState.groups || [];
      
      if (groups.length === 0) {
        return {
          content: [{ type: "text", text: "No groups defined. Use dag_create_group to create reusable components." }],
          details: { groups: [] },
        };
      }

      const lines = ["Available Groups:", ""];
      groups.forEach(g => {
        lines.push(`📦 ${g.name} [${g.id}]`);
        lines.push(`   ${g.description || "No description"}`);
        lines.push(`   Nodes: ${g.nodes.length} | Inputs: ${g.inputs.length} | Outputs: ${g.outputs.length}`);
        lines.push(`   Contains: ${g.nodes.map(n => n.name).join(" → ")}`);
        lines.push("");
      });

      return {
        content: [{ type: "text", text: lines.join("\n") }],
        details: { groups },
      };
    },
  });

  // Instantiate a group in the pipeline as a collapsed node
  pi.registerTool({
    name: "dag_use_group",
    label: "Use Group",
    description: "Instantiate a reusable group in the pipeline. Creates a single collapsed node representing the group.",
    promptSnippet: "Use/instantiate a reusable group in the pipeline",
    parameters: Type.Object({
      groupId: Type.String({ description: "ID of the group to instantiate" }),
      x: Type.Optional(Type.Number({ description: "X position for the group instance" })),
      y: Type.Optional(Type.Number({ description: "Y position for the group instance" })),
      connectFrom: Type.Optional(Type.String({ description: "Node ID to connect as input to this group" })),
      connectTo: Type.Optional(Type.String({ description: "Node ID to connect as output from this group" })),
    }),
    async execute(_toolCallId, params) {
      const groups = currentState.groups || [];
      const group = groups.find(g => g.id === params.groupId);

      if (!group) {
        return {
          content: [{ type: "text", text: `Error: Group '${params.groupId}' not found` }],
          details: {},
          isError: true,
        };
      }

      const position = {
        x: params.x ?? 100 + currentState.nodes.length * 50,
        y: params.y ?? 100 + currentState.nodes.length * 30,
      };

      // Create a single collapsed node representing the group
      const groupNode = instantiateGroupAsNode(group, position);
      currentState.nodes.push(groupNode);

      // Connect input if specified
      if (params.connectFrom) {
        currentState.edges.push({
          id: `${params.connectFrom}->${groupNode.id}`,
          from: params.connectFrom,
          to: groupNode.id,
        });
      }

      // Connect output if specified
      if (params.connectTo) {
        currentState.edges.push({
          id: `${groupNode.id}->${params.connectTo}`,
          from: groupNode.id,
          to: params.connectTo,
        });
      }

      saveState(pi);

      return {
        content: [{
          type: "text",
          text: `Created collapsed group node '${group.name}' [${groupNode.id}]\n` +
                `Contains: ${group.nodes.length} internal nodes\n` +
                `Inputs: ${group.inputs.map(i => i.name).join(", ") || "none"}\n` +
                `Outputs: ${group.outputs.map(o => o.name).join(", ") || "none"}`
        }],
        details: { node: groupNode, group },
      };
    },
  });

  // Delete a group
  pi.registerTool({
    name: "dag_delete_group",
    label: "Delete Group",
    description: "Delete a reusable group (does not affect instances already in the pipeline)",
    promptSnippet: "Delete a reusable group from the library",
    parameters: Type.Object({
      groupId: Type.String({ description: "ID of the group to delete" }),
    }),
    async execute(_toolCallId, params) {
      const groups = currentState.groups || [];
      const index = groups.findIndex(g => g.id === params.groupId);

      if (index === -1) {
        return {
          content: [{ type: "text", text: `Error: Group '${params.groupId}' not found` }],
          details: {},
          isError: true,
        };
      }

      const removed = groups.splice(index, 1)[0];
      saveState(pi);

      return {
        content: [{ type: "text", text: `Deleted group '${removed.name}' [${params.groupId}]` }],
        details: { removed },
      };
    },
  });
}
