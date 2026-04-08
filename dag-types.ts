/**
 * DAG Types and Utilities
 */

export type NodeType = "source" | "transform" | "sink";

export interface DAGNode {
  id: string;
  name: string;
  type: NodeType;
  subtype?: string;
  description: string;
  config: Record<string, any>;
  x: number;
  y: number;
  // If this node is a collapsed group instance
  groupRef?: string;
  // For collapsed groups: tracks if expanded in UI
  collapsed?: boolean;
}

export interface DAGEdge {
  id: string;
  from: string;
  to: string;
}

// A reusable group/component that encapsulates a sequence of operations
export interface DAGGroup {
  id: string;
  name: string;
  description: string;
  icon: string;
  // The nodes inside this group (template)
  nodes: DAGNode[];
  // The edges inside this group
  edges: DAGEdge[];
  // Input ports - nodes that receive external input (no internal incoming edges)
  inputs: { id: string; nodeId: string; name: string }[];
  // Output ports - nodes that provide output (no internal outgoing edges)
  outputs: { id: string; nodeId: string; name: string }[];
  createdAt: number;
}

export interface DAGState {
  nodes: DAGNode[];
  edges: DAGEdge[];
  groups: DAGGroup[];
  metadata: {
    name: string;
    description: string;
    version: string;
    createdAt: number;
    updatedAt: number;
  };
}

export function createEmptyState(): DAGState {
  return {
    nodes: [],
    edges: [],
    groups: [],
    metadata: {
      name: "Untitled Pipeline",
      description: "",
      version: "1.0.0",
      createdAt: Date.now(),
      updatedAt: Date.now(),
    },
  };
}

export function serializeDAG(state: DAGState): any {
  return {
    ...state,
    metadata: {
      ...state.metadata,
      updatedAt: Date.now(),
    },
  };
}

export function deserializeDAG(data: any): DAGState {
  if (!data || typeof data !== "object") {
    return createEmptyState();
  }

  return {
    nodes: Array.isArray(data.nodes) ? data.nodes : [],
    edges: Array.isArray(data.edges) ? data.edges : [],
    groups: Array.isArray(data.groups) ? data.groups : [],
    metadata: data.metadata || createEmptyState().metadata,
  };
}

// Topological sort for execution order
export function topologicalSort(state: DAGState): DAGNode[] {
  const visited = new Set<string>();
  const result: DAGNode[] = [];
  const nodeMap = new Map(state.nodes.map(n => [n.id, n]));

  function visit(nodeId: string): void {
    if (visited.has(nodeId)) return;
    visited.add(nodeId);

    // Visit all dependencies first (nodes that point TO this node)
    const incomingEdges = state.edges.filter(e => e.to === nodeId);
    for (const edge of incomingEdges) {
      visit(edge.from);
    }

    const node = nodeMap.get(nodeId);
    if (node) {
      result.push(node);
    }
  }

  // Start from sink nodes (nodes with no outgoing edges)
  const sinks = state.nodes.filter(n =>
    !state.edges.some(e => e.from === n.id)
  );

  // If no sinks, start from all nodes
  const startNodes = sinks.length > 0 ? sinks : state.nodes;

  for (const node of startNodes) {
    visit(node.id);
  }

  // Add any unvisited nodes (disconnected)
  for (const node of state.nodes) {
    if (!visited.has(node.id)) {
      result.push(node);
    }
  }

  return result;
}

// Validate the DAG (check for cycles, orphans, etc.)
export function validateDAG(state: DAGState): { valid: boolean; errors: string[] } {
  const errors: string[] = [];

  // Check for duplicate IDs
  const ids = new Set<string>();
  for (const node of state.nodes) {
    if (ids.has(node.id)) {
      errors.push(`Duplicate node ID: ${node.id}`);
    }
    ids.add(node.id);
  }

  // Check that all edges reference valid nodes
  for (const edge of state.edges) {
    if (!ids.has(edge.from)) {
      errors.push(`Edge references non-existent source node: ${edge.from}`);
    }
    if (!ids.has(edge.to)) {
      errors.push(`Edge references non-existent target node: ${edge.to}`);
    }
  }

  // Check for cycles using DFS
  const visited = new Set<string>();
  const recursionStack = new Set<string>();

  function hasCycle(nodeId: string): boolean {
    visited.add(nodeId);
    recursionStack.add(nodeId);

    const outgoing = state.edges.filter(e => e.from === nodeId);
    for (const edge of outgoing) {
      if (!visited.has(edge.to)) {
        if (hasCycle(edge.to)) return true;
      } else if (recursionStack.has(edge.to)) {
        return true;
      }
    }

    recursionStack.delete(nodeId);
    return false;
  }

  for (const node of state.nodes) {
    if (!visited.has(node.id)) {
      if (hasCycle(node.id)) {
        errors.push("DAG contains a cycle");
        break;
      }
    }
  }

  // Check that sources have no incoming edges
  for (const node of state.nodes) {
    if (node.type === "source") {
      const incoming = state.edges.filter(e => e.to === node.id);
      if (incoming.length > 0) {
        errors.push(`Source node '${node.name}' has incoming edges`);
      }
    }
  }

  // Check that sinks have no outgoing edges (warning, not error)
  for (const node of state.nodes) {
    if (node.type === "sink") {
      const outgoing = state.edges.filter(e => e.from === node.id);
      if (outgoing.length > 0) {
        errors.push(`Warning: Sink node '${node.name}' has outgoing edges`);
      }
    }
  }

  return {
    valid: errors.filter(e => !e.startsWith("Warning")).length === 0,
    errors,
  };
}

// Get node dependencies (what feeds into this node)
export function getNodeInputs(state: DAGState, nodeId: string): DAGNode[] {
  const inputEdges = state.edges.filter(e => e.to === nodeId);
  return inputEdges
    .map(e => state.nodes.find(n => n.id === e.from))
    .filter((n): n is DAGNode => n !== undefined);
}

// Get node outputs (what this node feeds into)
export function getNodeOutputs(state: DAGState, nodeId: string): DAGNode[] {
  const outputEdges = state.edges.filter(e => e.from === nodeId);
  return outputEdges
    .map(e => state.nodes.find(n => n.id === e.to))
    .filter((n): n is DAGNode => n !== undefined);
}

// Create a group from selected nodes
export function createGroupFromNodes(
  state: DAGState,
  nodeIds: string[],
  groupName: string,
  groupDescription: string = ""
): DAGGroup | null {
  if (nodeIds.length === 0) return null;

  // Get the selected nodes
  const selectedNodes = state.nodes.filter(n => nodeIds.includes(n.id));
  if (selectedNodes.length === 0) return null;

  // Get edges that are entirely within the selection
  const internalEdges = state.edges.filter(
    e => nodeIds.includes(e.from) && nodeIds.includes(e.to)
  );

  // Find input nodes (nodes with external incoming edges or no incoming edges)
  const inputs: { id: string; nodeId: string; name: string }[] = [];
  const outputs: { id: string; nodeId: string; name: string }[] = [];

  selectedNodes.forEach(node => {
    // Check if node has incoming edges from outside the selection
    const hasExternalInput = state.edges.some(
      e => e.to === node.id && !nodeIds.includes(e.from)
    );
    const hasInternalInput = internalEdges.some(e => e.to === node.id);
    
    if (hasExternalInput || !hasInternalInput) {
      inputs.push({ id: `in_${node.id}`, nodeId: node.id, name: node.name });
    }

    // Check if node has outgoing edges to outside the selection
    const hasExternalOutput = state.edges.some(
      e => e.from === node.id && !nodeIds.includes(e.to)
    );
    const hasInternalOutput = internalEdges.some(e => e.from === node.id);

    if (hasExternalOutput || !hasInternalOutput) {
      outputs.push({ id: `out_${node.id}`, nodeId: node.id, name: node.name });
    }
  });

  // Calculate bounding box and normalize positions
  const minX = Math.min(...selectedNodes.map(n => n.x));
  const minY = Math.min(...selectedNodes.map(n => n.y));

  // Clone nodes with normalized positions
  const clonedNodes = selectedNodes.map(n => ({
    ...n,
    x: n.x - minX,
    y: n.y - minY,
  }));

  return {
    id: `group_${Date.now()}`,
    name: groupName,
    description: groupDescription,
    icon: "📦",
    nodes: clonedNodes,
    edges: internalEdges.map(e => ({ ...e })),
    inputs,
    outputs,
    createdAt: Date.now(),
  };
}

// Instantiate a group as a SINGLE collapsed node
export function instantiateGroupAsNode(
  group: DAGGroup,
  position: { x: number; y: number },
  instanceId?: string
): DAGNode {
  const id = instanceId || `${group.id}_inst_${Date.now()}`;
  
  return {
    id,
    name: group.name,
    type: "transform",
    subtype: "group",
    description: group.description,
    config: {
      nodeCount: group.nodes.length,
      edgeCount: group.edges.length,
      inputs: group.inputs.map(i => i.name),
      outputs: group.outputs.map(o => o.name),
    },
    x: position.x,
    y: position.y,
    groupRef: group.id,
    collapsed: true,
  };
}

// Expand a collapsed group node into individual nodes (for execution)
export function expandGroupNode(
  state: DAGState,
  nodeId: string
): { nodes: DAGNode[]; edges: DAGEdge[] } | null {
  const node = state.nodes.find(n => n.id === nodeId);
  if (!node || !node.groupRef) return null;
  
  const group = state.groups.find(g => g.id === node.groupRef);
  if (!group) return null;
  
  const prefix = nodeId;
  
  // Create expanded nodes
  const nodes: DAGNode[] = group.nodes.map(n => ({
    ...n,
    id: `${prefix}_${n.id}`,
    x: n.x + node.x,
    y: n.y + node.y,
  }));
  
  // Create internal edges
  const edges: DAGEdge[] = group.edges.map(e => ({
    id: `${prefix}_${e.id}`,
    from: `${prefix}_${e.from}`,
    to: `${prefix}_${e.to}`,
  }));
  
  return { nodes, edges };
}
