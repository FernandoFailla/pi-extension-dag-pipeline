/**
 * Web Server for DAG Pipeline Builder
 * 
 * Simplified model: All nodes are the same - they have input and output.
 * - A node with no input connection = Source (start of pipeline)
 * - A node with no output connection = Sink (end of pipeline)
 * - A node with both = Transform (middle of pipeline)
 */

import { createServer, type Server, type IncomingMessage, type ServerResponse } from "http";
import { WebSocketServer, type WebSocket } from "ws";
import { type DAGState, createEmptyState, createGroupFromNodes, instantiateGroupAsNode } from "./dag-types";

export interface DAGWebServer {
  start(): Promise<number>;
  stop(): void;
  getPort(): number;
  broadcast(message: any): void;
  updateState(state: DAGState): void;
}

export function createWebServer(
  initialState: DAGState,
  onSave: (state: DAGState) => void
): DAGWebServer {
  let server: Server | null = null;
  let wss: WebSocketServer | null = null;
  let port = 0;
  let currentState = initialState;
  const clients: Set<WebSocket> = new Set();

  const htmlContent = getHtmlContent();

  function handleMessage(ws: WebSocket, data: string) {
    try {
      const message = JSON.parse(data);

      switch (message.type) {
        case "get_state":
          ws.send(JSON.stringify({ type: "state", state: currentState }));
          break;

        case "add_node":
          if (!currentState.nodes.some(n => n.id === message.node.id)) {
            // Normalize node type based on subtype
            const node = { ...message.node };
            node.type = inferNodeType(node.subtype);
            currentState.nodes.push(node);
            onSave(currentState);
            broadcast({ type: "state", state: currentState });
          }
          break;

        case "update_node":
          const nodeIdx = currentState.nodes.findIndex(n => n.id === message.node.id);
          if (nodeIdx !== -1) {
            const node = { ...currentState.nodes[nodeIdx], ...message.node };
            node.type = inferNodeType(node.subtype);
            currentState.nodes[nodeIdx] = node;
            onSave(currentState);
            broadcast({ type: "state", state: currentState });
          }
          break;

        case "remove_node":
          currentState.nodes = currentState.nodes.filter(n => n.id !== message.nodeId);
          currentState.edges = currentState.edges.filter(
            e => e.from !== message.nodeId && e.to !== message.nodeId
          );
          onSave(currentState);
          broadcast({ type: "state", state: currentState });
          break;

        case "connect":
          const edgeId = `${message.from}->${message.to}`;
          if (!currentState.edges.some(e => e.id === edgeId)) {
            currentState.edges.push({ id: edgeId, from: message.from, to: message.to });
            onSave(currentState);
            broadcast({ type: "state", state: currentState });
          }
          break;

        case "disconnect":
          currentState.edges = currentState.edges.filter(
            e => !(e.from === message.from && e.to === message.to)
          );
          onSave(currentState);
          broadcast({ type: "state", state: currentState });
          break;

        case "clear":
          currentState = createEmptyState();
          onSave(currentState);
          broadcast({ type: "state", state: currentState });
          break;

        case "update_positions":
          for (const pos of message.positions) {
            const node = currentState.nodes.find(n => n.id === pos.id);
            if (node) {
              node.x = pos.x;
              node.y = pos.y;
            }
          }
          onSave(currentState);
          break;

        case "create_group":
          const group = createGroupFromNodes(
            currentState,
            message.nodeIds,
            message.name,
            message.description || ""
          );
          if (group) {
            if (!currentState.groups) currentState.groups = [];
            currentState.groups.push(group);
            onSave(currentState);
            broadcast({ type: "state", state: currentState });
          }
          break;

        case "use_group":
          const grp = (currentState.groups || []).find(g => g.id === message.groupId);
          if (grp) {
            // Create a single collapsed node representing the group
            const groupNode = instantiateGroupAsNode(grp, { x: message.x || 100, y: message.y || 100 });
            currentState.nodes.push(groupNode);
            onSave(currentState);
            broadcast({ type: "state", state: currentState });
          }
          break;

        case "delete_group":
          if (currentState.groups) {
            currentState.groups = currentState.groups.filter(g => g.id !== message.groupId);
            onSave(currentState);
            broadcast({ type: "state", state: currentState });
          }
          break;
      }
    } catch (e) {
      console.error("WebSocket message error:", e);
    }
  }

  function inferNodeType(subtype: string): string {
    const sources = ['csv', 'json', 'postgres', 'mysql', 'api', 'parquet', 'excel'];
    const sinks = ['csv_out', 'json_out', 'postgres_out', 'api_out', 'parquet_out'];
    
    if (sources.includes(subtype)) return 'source';
    if (sinks.includes(subtype)) return 'sink';
    return 'transform';
  }

  function broadcast(message: any) {
    const data = JSON.stringify(message);
    for (const client of clients) {
      if (client.readyState === client.OPEN) {
        client.send(data);
      }
    }
  }

  return {
    async start(): Promise<number> {
      return new Promise((resolve, reject) => {
        server = createServer((req: IncomingMessage, res: ServerResponse) => {
          if (req.url === "/" || req.url === "/index.html") {
            res.writeHead(200, { "Content-Type": "text/html" });
            res.end(htmlContent);
          } else {
            res.writeHead(404);
            res.end("Not found");
          }
        });

        wss = new WebSocketServer({ server });

        wss.on("connection", (ws: WebSocket) => {
          clients.add(ws);
          ws.send(JSON.stringify({ type: "state", state: currentState }));
          ws.on("message", (data: Buffer) => handleMessage(ws, data.toString()));
          ws.on("close", () => clients.delete(ws));
        });

        server.listen(0, "127.0.0.1", () => {
          const addr = server!.address();
          if (addr && typeof addr === "object") {
            port = addr.port;
            resolve(port);
          } else {
            reject(new Error("Failed to get server port"));
          }
        });

        server.on("error", reject);
      });
    },

    stop() {
      for (const client of clients) client.close();
      clients.clear();
      wss?.close();
      server?.close();
      server = null;
      wss = null;
    },

    getPort: () => port,
    broadcast,
    updateState(state: DAGState) {
      currentState = state;
      broadcast({ type: "state", state: currentState });
    },
  };
}

function getHtmlContent(): string {
  return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Pipeline Builder</title>
  <style>
    :root {
      --bg: #0a0a12;
      --bg-panel: #12121f;
      --bg-node: #1a1a2e;
      --bg-input: #0f0f1a;
      --border: #2a2a4a;
      --border-hover: #4a4a7a;
      --accent: #6366f1;
      --accent-glow: rgba(99,102,241,0.4);
      --text: #e2e8f0;
      --text-muted: #94a3b8;
      --text-dim: #64748b;
      --green: #22c55e;
      --blue: #3b82f6;
      --purple: #a855f7;
      --pink: #ec4899;
      --orange: #f97316;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      font-family: 'Inter', -apple-system, sans-serif;
      background: var(--bg);
      color: var(--text);
      height: 100vh;
      overflow: hidden;
    }
    
    .app { display: flex; height: 100vh; }
    
    /* Sidebar */
    .sidebar {
      width: 260px;
      background: var(--bg-panel);
      border-right: 1px solid var(--border);
      display: flex;
      flex-direction: column;
    }
    .sidebar-header {
      padding: 16px;
      border-bottom: 1px solid var(--border);
    }
    .sidebar-header h1 { font-size: 15px; font-weight: 600; }
    .sidebar-header p { font-size: 11px; color: var(--text-dim); margin-top: 4px; }
    .sidebar-content { flex: 1; overflow-y: auto; padding: 12px; }
    
    .section { margin-bottom: 16px; }
    .section-title {
      font-size: 10px; font-weight: 600; text-transform: uppercase;
      letter-spacing: 0.5px; color: var(--text-dim); margin-bottom: 8px;
    }
    
    /* Operation items - drag these */
    .op-list { display: flex; flex-direction: column; gap: 4px; }
    .op-item {
      display: flex; align-items: center; gap: 10px;
      padding: 10px 12px;
      background: var(--bg-node);
      border: 1px solid var(--border);
      border-radius: 8px;
      cursor: grab;
      transition: all 0.15s;
    }
    .op-item:hover {
      border-color: var(--accent);
      background: var(--bg-input);
      transform: translateX(4px);
    }
    .op-item:active { cursor: grabbing; }
    .op-item .icon {
      width: 28px; height: 28px;
      display: flex; align-items: center; justify-content: center;
      border-radius: 6px; font-size: 14px;
    }
    .op-item .info { flex: 1; }
    .op-item .name { font-size: 12px; font-weight: 500; }
    .op-item .desc { font-size: 10px; color: var(--text-dim); }
    
    .op-item.read .icon { background: rgba(34,197,94,0.2); }
    .op-item.transform .icon { background: rgba(59,130,246,0.2); }
    .op-item.write .icon { background: rgba(236,72,153,0.2); }
    .op-item.group .icon { background: rgba(168,85,247,0.2); }
    
    .empty-hint {
      font-size: 10px;
      color: var(--text-dim);
      padding: 8px;
      text-align: center;
      line-height: 1.4;
    }
    
    /* Multi-selection */
    .node.multi-selected {
      border-color: var(--purple);
      box-shadow: 0 0 0 3px rgba(168,85,247,0.4);
    }
    .toolbar button.active {
      background: var(--accent);
      border-color: var(--accent);
    }
    .toolbar button:disabled {
      opacity: 0.5;
      cursor: not-allowed;
    }
    .selection-info {
      font-size: 11px;
      color: var(--purple);
      margin-left: auto;
    }
    
    /* Nodes preview in modal */
    .nodes-preview {
      display: flex;
      flex-wrap: wrap;
      gap: 6px;
      max-height: 100px;
      overflow-y: auto;
      padding: 8px;
      background: var(--bg-input);
      border-radius: 6px;
    }
    .nodes-preview .node-tag {
      display: inline-flex;
      align-items: center;
      gap: 4px;
      padding: 4px 8px;
      background: var(--bg-node);
      border-radius: 4px;
      font-size: 11px;
    }
    
    /* Group node styling */
    .node.is-group {
      border: 2px dashed var(--purple);
      background: linear-gradient(135deg, var(--bg-node) 0%, rgba(168,85,247,0.1) 100%);
      min-width: 180px;
    }
    .node.is-group .node-color { background: var(--purple); }
    .node.is-group .node-badge {
      position: absolute;
      top: -8px;
      right: -8px;
      background: var(--purple);
      color: white;
      font-size: 10px;
      padding: 2px 6px;
      border-radius: 10px;
      font-weight: 600;
    }
    
    /* Group detail modal */
    .modal.modal-lg { max-width: 600px; }
    .text-muted { color: var(--text-dim); font-size: 12px; margin-bottom: 16px; }
    .group-diagram-container {
      background: var(--bg);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 16px;
      margin: 16px 0;
      min-height: 200px;
      overflow: auto;
    }
    .group-diagram { width: 100%; height: 200px; }
    .group-diagram .mini-node {
      fill: var(--bg-node);
      stroke: var(--border);
      stroke-width: 1;
      rx: 6;
    }
    .group-diagram .mini-node.start { stroke: var(--green); stroke-width: 2; }
    .group-diagram .mini-node.end { stroke: var(--pink); stroke-width: 2; }
    .group-diagram .mini-edge {
      stroke: var(--border-hover);
      stroke-width: 2;
      fill: none;
      marker-end: url(#mini-arrow);
    }
    .group-diagram text {
      fill: var(--text);
      font-size: 10px;
      text-anchor: middle;
    }
    .group-info-row {
      display: flex;
      gap: 12px;
      margin: 16px 0;
    }
    .info-box {
      flex: 1;
      background: var(--bg-input);
      padding: 12px;
      border-radius: 8px;
      text-align: center;
    }
    .info-label { display: block; font-size: 10px; color: var(--text-dim); margin-bottom: 4px; }
    .info-value { display: block; font-size: 14px; font-weight: 600; }
    
    /* Status */
    .status-bar {
      padding: 10px 12px;
      background: var(--bg-input);
      border-top: 1px solid var(--border);
      font-size: 10px;
      color: var(--text-dim);
      display: flex;
      justify-content: space-between;
    }
    .status-dot {
      display: inline-block;
      width: 6px; height: 6px;
      border-radius: 50%;
      background: #ef4444;
      margin-right: 6px;
    }
    .status-dot.on { background: var(--green); }
    
    /* Canvas */
    .canvas-area {
      flex: 1;
      position: relative;
      overflow: auto;
      cursor: grab;
      background: 
        radial-gradient(circle at 50% 50%, #15152a 0%, var(--bg) 70%);
    }
    .canvas-area::before {
      content: '';
      position: absolute;
      inset: 0;
      background-image: 
        linear-gradient(rgba(99,102,241,0.03) 1px, transparent 1px),
        linear-gradient(90deg, rgba(99,102,241,0.03) 1px, transparent 1px);
      background-size: 24px 24px;
      pointer-events: none;
    }
    
    #canvas { position: absolute; width: 4000px; height: 4000px; }
    
    /* SVG for edges */
    #edges {
      position: absolute; inset: 0;
      width: 100%; height: 100%;
      pointer-events: none;
      overflow: visible;
    }
    .edge {
      fill: none;
      stroke: var(--border-hover);
      stroke-width: 2;
      pointer-events: stroke;
      cursor: pointer;
      transition: stroke 0.15s;
    }
    .edge:hover { stroke: var(--accent); stroke-width: 3; }
    .edge-temp {
      fill: none;
      stroke: var(--accent);
      stroke-width: 2;
      stroke-dasharray: 6 4;
      pointer-events: none;
    }
    
    /* Nodes - unified design */
    .node {
      position: absolute;
      min-width: 200px;
      background: var(--bg-node);
      border: 1px solid var(--border);
      border-radius: 12px;
      cursor: move;
      transition: border-color 0.15s, box-shadow 0.15s;
    }
    .node:hover { border-color: var(--border-hover); }
    .node.selected {
      border-color: var(--accent);
      box-shadow: 0 0 0 3px var(--accent-glow), 0 8px 32px rgba(0,0,0,0.4);
    }
    
    .node-color {
      position: absolute;
      top: 0; left: 0; right: 0;
      height: 3px;
      border-radius: 12px 12px 0 0;
    }
    .node.is-source .node-color { background: var(--green); }
    .node.is-middle .node-color { background: var(--blue); }
    .node.is-sink .node-color { background: var(--pink); }
    
    .node-header {
      padding: 12px 14px 8px;
      display: flex;
      align-items: center;
      gap: 10px;
    }
    .node-icon {
      width: 32px; height: 32px;
      display: flex; align-items: center; justify-content: center;
      background: var(--bg-input);
      border-radius: 8px;
      font-size: 16px;
    }
    .node-info { flex: 1; min-width: 0; }
    .node-name {
      font-size: 13px;
      font-weight: 600;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .node-type {
      font-size: 10px;
      color: var(--text-dim);
      margin-top: 2px;
    }
    .node-menu {
      opacity: 0;
      padding: 4px 8px;
      cursor: pointer;
      color: var(--text-dim);
      border-radius: 4px;
    }
    .node:hover .node-menu { opacity: 1; }
    .node-menu:hover { background: var(--bg-input); color: var(--text); }
    
    .node-body {
      padding: 0 14px 12px;
      font-size: 11px;
      color: var(--text-muted);
      line-height: 1.4;
    }
    .node-body:empty { display: none; }
    
    /* Ports */
    .port {
      position: absolute;
      width: 12px; height: 12px;
      background: var(--bg-node);
      border: 2px solid var(--border-hover);
      border-radius: 50%;
      cursor: crosshair;
      transition: all 0.15s;
      z-index: 10;
    }
    .port:hover {
      transform: scale(1.4);
      background: var(--accent);
      border-color: var(--accent);
    }
    .port.glow {
      background: var(--green);
      border-color: var(--green);
      box-shadow: 0 0 12px var(--green);
      transform: scale(1.3);
    }
    .port.input { top: -6px; left: 50%; margin-left: -6px; }
    .port.output { bottom: -6px; left: 50%; margin-left: -6px; }
    
    /* Role badges */
    .node-role {
      position: absolute;
      top: -8px;
      right: 12px;
      font-size: 9px;
      font-weight: 600;
      padding: 2px 6px;
      border-radius: 4px;
      text-transform: uppercase;
      letter-spacing: 0.5px;
    }
    .node.is-source .node-role { background: var(--green); color: #000; }
    .node.is-sink .node-role { background: var(--pink); color: #fff; }
    .node.is-middle .node-role { display: none; }
    
    /* Quick Add Popup */
    .quick-add {
      position: fixed;
      width: 320px;
      background: var(--bg-panel);
      border: 1px solid var(--border);
      border-radius: 12px;
      box-shadow: 0 16px 48px rgba(0,0,0,0.5);
      z-index: 1000;
      display: none;
      overflow: hidden;
    }
    .quick-add.open { display: block; }
    .quick-add input {
      width: 100%;
      padding: 14px 16px;
      background: transparent;
      border: none;
      border-bottom: 1px solid var(--border);
      color: var(--text);
      font-size: 14px;
      outline: none;
    }
    .quick-add input::placeholder { color: var(--text-dim); }
    .quick-add-list {
      max-height: 300px;
      overflow-y: auto;
    }
    .quick-item {
      display: flex;
      align-items: center;
      gap: 12px;
      padding: 10px 14px;
      cursor: pointer;
      transition: background 0.1s;
    }
    .quick-item:hover, .quick-item.sel { background: var(--bg-node); }
    .quick-item .icon { font-size: 18px; }
    .quick-item .info { flex: 1; }
    .quick-item .name { font-size: 13px; font-weight: 500; }
    .quick-item .desc { font-size: 11px; color: var(--text-dim); }
    .quick-item .cat {
      font-size: 9px;
      padding: 2px 6px;
      border-radius: 4px;
      background: var(--bg-input);
      color: var(--text-dim);
    }
    
    /* Modal */
    .modal-bg {
      position: fixed; inset: 0;
      background: rgba(0,0,0,0.6);
      backdrop-filter: blur(4px);
      z-index: 999;
      display: none;
      align-items: center;
      justify-content: center;
    }
    .modal-bg.open { display: flex; }
    .modal {
      background: var(--bg-panel);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 20px;
      width: 400px;
    }
    .modal h2 { font-size: 16px; margin-bottom: 16px; }
    .form-group { margin-bottom: 14px; }
    .form-group label {
      display: block;
      font-size: 11px;
      font-weight: 500;
      color: var(--text-muted);
      margin-bottom: 6px;
    }
    .form-group input, .form-group textarea {
      width: 100%;
      padding: 10px 12px;
      background: var(--bg-input);
      border: 1px solid var(--border);
      border-radius: 8px;
      color: var(--text);
      font-size: 13px;
      outline: none;
    }
    .form-group input:focus, .form-group textarea:focus {
      border-color: var(--accent);
    }
    .form-group textarea { min-height: 70px; resize: vertical; font-family: inherit; }
    .modal-actions {
      display: flex;
      justify-content: flex-end;
      gap: 8px;
      margin-top: 16px;
    }
    .btn {
      padding: 10px 18px;
      border-radius: 8px;
      border: none;
      font-size: 13px;
      font-weight: 500;
      cursor: pointer;
    }
    .btn-primary { background: var(--accent); color: #fff; }
    .btn-secondary { background: var(--bg-node); color: var(--text); }
    
    /* Context Menu */
    .ctx-menu {
      position: fixed;
      background: var(--bg-panel);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 4px;
      min-width: 150px;
      box-shadow: 0 8px 24px rgba(0,0,0,0.4);
      z-index: 1000;
      display: none;
    }
    .ctx-menu.open { display: block; }
    .ctx-item {
      display: flex;
      align-items: center;
      gap: 10px;
      padding: 8px 12px;
      border-radius: 6px;
      font-size: 13px;
      cursor: pointer;
    }
    .ctx-item:hover { background: var(--bg-node); }
    .ctx-item.danger { color: #ef4444; }
    .ctx-sep { height: 1px; background: var(--border); margin: 4px 0; }
    
    /* Toolbar */
    .toolbar {
      position: absolute;
      top: 12px;
      left: 50%;
      transform: translateX(-50%);
      background: var(--bg-panel);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 6px 10px;
      display: flex;
      align-items: center;
      gap: 6px;
      z-index: 50;
    }
    .toolbar button {
      background: var(--bg-node);
      border: 1px solid var(--border);
      color: var(--text);
      padding: 6px 12px;
      border-radius: 6px;
      font-size: 12px;
      cursor: pointer;
      transition: all 0.15s;
    }
    .toolbar button:hover {
      background: var(--bg-input);
      border-color: var(--accent);
    }
    .toolbar button.danger:hover {
      border-color: #ef4444;
      color: #ef4444;
    }
    .toolbar .sep {
      width: 1px;
      height: 20px;
      background: var(--border);
      margin: 0 4px;
    }
    
    /* Help text */
    .help-bar {
      position: absolute;
      bottom: 16px;
      left: 50%;
      transform: translateX(-50%);
      background: var(--bg-panel);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 8px 16px;
      font-size: 11px;
      color: var(--text-dim);
    }
    .help-bar kbd {
      background: var(--bg-node);
      padding: 2px 6px;
      border-radius: 4px;
      margin: 0 2px;
    }
  </style>
</head>
<body>
  <div class="app">
    <div class="sidebar">
      <div class="sidebar-header">
        <h1>🔀 Pipeline Builder</h1>
        <p>Drag operations to canvas or double-click</p>
      </div>
      <div class="sidebar-content">
        <div class="section">
          <div class="section-title">📥 Read Data</div>
          <div class="op-list" id="read-ops"></div>
        </div>
        <div class="section">
          <div class="section-title">⚙️ Transform</div>
          <div class="op-list" id="transform-ops"></div>
        </div>
        <div class="section">
          <div class="section-title">📤 Write Data</div>
          <div class="op-list" id="write-ops"></div>
        </div>
        <div class="section">
          <div class="section-title">📦 My Components</div>
          <div class="op-list" id="groups-list">
            <div class="empty-hint" id="no-groups">Select nodes and click "Create Component" to make reusable groups</div>
          </div>
        </div>
      </div>
      <div class="status-bar">
        <span><span id="status-dot" class="status-dot"></span><span id="status-text">Connecting...</span></span>
        <span id="stats">0 steps</span>
      </div>
    </div>
    
    <div class="canvas-area" id="canvas-area">
      <svg id="edges">
        <defs>
          <marker id="arrow" markerWidth="10" markerHeight="10" refX="8" refY="5" orient="auto">
            <path d="M0,0 L10,5 L0,10 L3,5 Z" fill="var(--border-hover)"/>
          </marker>
        </defs>
      </svg>
      <div id="canvas"></div>
      <div class="toolbar" id="toolbar">
        <button onclick="autoLayout()" title="Auto-arrange nodes">📐 Auto Layout</button>
        <button onclick="fitView()" title="Fit all nodes in view">🎯 Fit View</button>
        <span class="sep"></span>
        <button onclick="toggleSelectMode()" id="select-mode-btn" title="Multi-select mode (Shift)">⬜ Select</button>
        <button onclick="createGroupFromSelection()" id="create-group-btn" title="Create component from selected nodes" disabled>📦 Create Component</button>
        <span class="sep"></span>
        <button onclick="clearAll()" class="danger" title="Remove all nodes">🗑️ Clear All</button>
        <span class="selection-info" id="selection-info"></span>
      </div>
      <div class="help-bar">
        <kbd>Double-click</kbd> to add · <kbd>Drag</kbd> from ● to connect · <kbd>Del</kbd> to remove
      </div>
    </div>
  </div>
  
  <div class="quick-add" id="quick-add">
    <input type="text" id="search" placeholder="Search operations..." autofocus>
    <div class="quick-add-list" id="quick-list"></div>
  </div>
  
  <div class="ctx-menu" id="ctx-menu">
    <div class="ctx-item" onclick="editNode()">✏️ Edit</div>
    <div class="ctx-item" onclick="dupeNode()">📋 Duplicate</div>
    <div class="ctx-item" onclick="addToSelection()">➕ Add to Selection</div>
    <div class="ctx-sep"></div>
    <div class="ctx-item danger" onclick="delNode()">🗑️ Delete</div>
  </div>
  
  <!-- Group creation modal -->
  <div class="modal-bg" id="group-modal">
    <div class="modal">
      <h2>📦 Create Component</h2>
      <div class="form-group">
        <label>Component Name</label>
        <input type="text" id="group-name" placeholder="e.g., Data Cleaning, Aggregation Pipeline">
      </div>
      <div class="form-group">
        <label>Description</label>
        <textarea id="group-desc" placeholder="What does this component do?"></textarea>
      </div>
      <div class="form-group">
        <label>Selected Nodes (<span id="group-node-count">0</span>)</label>
        <div id="group-nodes-preview" class="nodes-preview"></div>
      </div>
      <div class="modal-actions">
        <button class="btn btn-secondary" onclick="closeGroupModal()">Cancel</button>
        <button class="btn btn-primary" onclick="saveGroup()">Create Component</button>
      </div>
    </div>
  </div>
  
  <!-- Group detail view modal -->
  <div class="modal-bg" id="group-detail-modal">
    <div class="modal modal-lg">
      <h2>📦 <span id="group-detail-name">Component</span></h2>
      <p id="group-detail-desc" class="text-muted"></p>
      <div class="group-diagram-container">
        <svg id="group-diagram" class="group-diagram"></svg>
      </div>
      <div class="group-info-row">
        <div class="info-box">
          <span class="info-label">Inputs</span>
          <span id="group-detail-inputs" class="info-value">-</span>
        </div>
        <div class="info-box">
          <span class="info-label">Steps</span>
          <span id="group-detail-nodes" class="info-value">-</span>
        </div>
        <div class="info-box">
          <span class="info-label">Outputs</span>
          <span id="group-detail-outputs" class="info-value">-</span>
        </div>
      </div>
      <div class="modal-actions">
        <button class="btn btn-secondary" onclick="closeGroupDetail()">Close</button>
      </div>
    </div>
  </div>
  
  <div class="modal-bg" id="modal">
    <div class="modal">
      <h2 id="modal-title">Edit Step</h2>
      <input type="hidden" id="edit-id">
      <div class="form-group">
        <label>Name</label>
        <input type="text" id="f-name" placeholder="Step name">
      </div>
      <div class="form-group">
        <label>Description</label>
        <textarea id="f-desc" placeholder="What does this step do?"></textarea>
      </div>
      <div class="form-group">
        <label>Configuration (JSON)</label>
        <textarea id="f-config" style="font-family: monospace; font-size: 12px;">{}</textarea>
      </div>
      <div class="modal-actions">
        <button class="btn btn-secondary" onclick="closeModal()">Cancel</button>
        <button class="btn btn-primary" onclick="saveModal()">Save</button>
      </div>
    </div>
  </div>

<script>
// ============ DATA ============
const ops = [
  // Read
  { id: 'csv', name: 'CSV File', icon: '📄', desc: 'Read CSV file', cat: 'read' },
  { id: 'json', name: 'JSON File', icon: '📋', desc: 'Read JSON file', cat: 'read' },
  { id: 'parquet', name: 'Parquet', icon: '🗂️', desc: 'Read Parquet file', cat: 'read' },
  { id: 'postgres', name: 'PostgreSQL', icon: '🐘', desc: 'Query database', cat: 'read' },
  { id: 'mysql', name: 'MySQL', icon: '🐬', desc: 'Query database', cat: 'read' },
  { id: 'api', name: 'REST API', icon: '🌐', desc: 'Fetch from URL', cat: 'read' },
  
  // Transform
  { id: 'filter', name: 'Filter', icon: '🔍', desc: 'Filter rows by condition', cat: 'transform' },
  { id: 'select', name: 'Select', icon: '✂️', desc: 'Pick columns', cat: 'transform' },
  { id: 'rename', name: 'Rename', icon: '🏷️', desc: 'Rename columns', cat: 'transform' },
  { id: 'map', name: 'Map / Derive', icon: '🔄', desc: 'Add computed columns', cat: 'transform' },
  { id: 'aggregate', name: 'Aggregate', icon: '📊', desc: 'Group & summarize', cat: 'transform' },
  { id: 'sort', name: 'Sort', icon: '↕️', desc: 'Order rows', cat: 'transform' },
  { id: 'join', name: 'Join', icon: '🔗', desc: 'Merge datasets', cat: 'transform' },
  { id: 'union', name: 'Union', icon: '➕', desc: 'Stack datasets', cat: 'transform' },
  { id: 'dedupe', name: 'Deduplicate', icon: '🧹', desc: 'Remove duplicates', cat: 'transform' },
  { id: 'sample', name: 'Sample', icon: '🎲', desc: 'Random sample', cat: 'transform' },
  { id: 'limit', name: 'Limit', icon: '✋', desc: 'Take N rows', cat: 'transform' },
  
  // Write
  { id: 'csv_out', name: 'CSV Output', icon: '📄', desc: 'Write to CSV', cat: 'write' },
  { id: 'json_out', name: 'JSON Output', icon: '📋', desc: 'Write to JSON', cat: 'write' },
  { id: 'parquet_out', name: 'Parquet Output', icon: '🗂️', desc: 'Write to Parquet', cat: 'write' },
  { id: 'postgres_out', name: 'PostgreSQL', icon: '🐘', desc: 'Insert to database', cat: 'write' },
  { id: 'api_out', name: 'REST API', icon: '🌐', desc: 'POST to URL', cat: 'write' },
];

let state = { nodes: [], edges: [], groups: [] };
let ws = null;
let selected = null;
let multiSelected = []; // Array of selected node IDs for grouping
let selectMode = false;
let dragging = null;
let connecting = null;
let panning = null;
let quickPos = null;

// ============ INIT ============
function init() {
  // Populate sidebar
  const readOps = document.getElementById('read-ops');
  const transformOps = document.getElementById('transform-ops');
  const writeOps = document.getElementById('write-ops');
  
  ops.forEach(op => {
    const el = document.createElement('div');
    el.className = 'op-item ' + op.cat;
    el.draggable = true;
    el.innerHTML = \`
      <div class="icon">\${op.icon}</div>
      <div class="info">
        <div class="name">\${op.name}</div>
        <div class="desc">\${op.desc}</div>
      </div>
    \`;
    el.ondragstart = (e) => {
      e.dataTransfer.setData('text/plain', JSON.stringify(op));
    };
    
    if (op.cat === 'read') readOps.appendChild(el);
    else if (op.cat === 'transform') transformOps.appendChild(el);
    else writeOps.appendChild(el);
  });
  
  // Canvas events
  const area = document.getElementById('canvas-area');
  area.ondragover = (e) => e.preventDefault();
  area.ondrop = onDrop;
  area.ondblclick = onDblClick;
  area.oncontextmenu = (e) => { e.preventDefault(); openQuickAdd(e.clientX, e.clientY); };
  
  // Global events
  document.onmousemove = onMouseMove;
  document.onmouseup = onMouseUp;
  document.onclick = onClick;
  document.onkeydown = onKeyDown;
  
  // Canvas pan
  document.getElementById('canvas-area').onmousedown = onCanvasMouseDown;
  
  // Connect WebSocket
  connectWS();
}

// ============ WEBSOCKET ============
function connectWS() {
  ws = new WebSocket('ws://' + location.host);
  ws.onopen = () => {
    document.getElementById('status-dot').classList.add('on');
    document.getElementById('status-text').textContent = 'Connected';
    ws.send(JSON.stringify({ type: 'get_state' }));
  };
  ws.onclose = () => {
    document.getElementById('status-dot').classList.remove('on');
    document.getElementById('status-text').textContent = 'Reconnecting...';
    setTimeout(connectWS, 2000);
  };
  ws.onmessage = (e) => {
    const msg = JSON.parse(e.data);
    if (msg.type === 'state') {
      state = msg.state;
      render();
    }
  };
}

function send(msg) {
  if (ws?.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg));
}

// ============ RENDER ============
function render() {
  renderNodes();
  renderEdges();
  renderGroups();
  updateSelectionUI();
  document.getElementById('stats').textContent = state.nodes.length + ' steps';
}

function updateSelectionUI() {
  const btn = document.getElementById('create-group-btn');
  const info = document.getElementById('selection-info');
  const modeBtn = document.getElementById('select-mode-btn');
  
  if (multiSelected.length > 0) {
    btn.disabled = false;
    info.textContent = multiSelected.length + ' selected';
  } else {
    btn.disabled = true;
    info.textContent = '';
  }
  
  modeBtn.classList.toggle('active', selectMode);
  modeBtn.textContent = selectMode ? '✓ Select Mode' : '⬜ Select';
}

function getNodeRole(nodeId) {
  const hasInput = state.edges.some(e => e.to === nodeId);
  const hasOutput = state.edges.some(e => e.from === nodeId);
  if (!hasInput && hasOutput) return 'source';
  if (hasInput && !hasOutput) return 'sink';
  if (!hasInput && !hasOutput) return 'source'; // Unconnected = source (starting point)
  return 'middle';
}

function renderNodes() {
  const canvas = document.getElementById('canvas');
  canvas.innerHTML = '';
  
  state.nodes.forEach(node => {
    const isGroupInstance = node.groupRef;
    const group = isGroupInstance ? (state.groups || []).find(g => g.id === node.groupRef) : null;
    const op = isGroupInstance 
      ? { icon: '📦', name: 'Component' }
      : (ops.find(o => o.id === node.subtype) || { icon: '⚙️', name: node.subtype });
    const role = getNodeRole(node.id);
    const isMultiSelected = multiSelected.includes(node.id);
    
    const el = document.createElement('div');
    el.className = \`node is-\${role}\` 
      + (selected === node.id ? ' selected' : '')
      + (isMultiSelected ? ' multi-selected' : '')
      + (isGroupInstance ? ' is-group' : '');
    el.dataset.id = node.id;
    el.style.left = (node.x || 100) + 'px';
    el.style.top = (node.y || 100) + 'px';
    
    const badgeHtml = isGroupInstance && group 
      ? '<div class="node-badge">' + group.nodes.length + ' steps</div>' 
      : '';
    
    el.innerHTML = \`
      <div class="node-color"></div>
      <div class="node-role">\${role === 'source' ? 'START' : 'END'}</div>
      <div class="port input" data-id="\${node.id}" data-dir="in"></div>
      <div class="node-header">
        <div class="node-icon">\${op.icon}</div>
        <div class="node-info">
          <div class="node-name">\${node.name}</div>
          <div class="node-type">\${isGroupInstance ? 'Component' : (op.name || node.subtype)}</div>
        </div>
        <div class="node-menu" onclick="event.stopPropagation(); showCtx(event, '\${node.id}')">⋮</div>
      </div>
      <div class="node-body">\${node.description ? truncate(node.description, 50) : ''}</div>
      <div class="port output" data-id="\${node.id}" data-dir="out"></div>
      \${badgeHtml}
    \`;
    
    // Node drag and selection
    el.onmousedown = (e) => {
      if (e.target.classList.contains('port') || e.target.classList.contains('node-menu')) return;
      if (e.button !== 0) return;
      
      // Multi-select with Shift or in select mode
      if (e.shiftKey || selectMode) {
        if (multiSelected.includes(node.id)) {
          multiSelected = multiSelected.filter(id => id !== node.id);
        } else {
          multiSelected.push(node.id);
        }
        render();
        e.preventDefault();
        return;
      }
      
      // Clear multi-selection on regular click
      if (multiSelected.length > 0 && !multiSelected.includes(node.id)) {
        multiSelected = [];
      }
      
      selected = node.id;
      dragging = { id: node.id, sx: e.clientX, sy: e.clientY, ox: node.x || 0, oy: node.y || 0 };
      render();
      e.preventDefault();
    };
    
    el.ondblclick = (e) => {
      if (e.target.classList.contains('port') || e.target.classList.contains('node-menu')) return;
      if (isGroupInstance && group) {
        openGroupDetail(node, group);
      } else {
        openModal(node.id);
      }
    };
    
    el.oncontextmenu = (e) => {
      e.preventDefault();
      e.stopPropagation();
      selected = node.id;
      render();
      showCtx(e, node.id);
    };
    
    // Port events
    el.querySelectorAll('.port').forEach(port => {
      port.onmousedown = (e) => {
        e.stopPropagation();
        if (port.dataset.dir === 'out') {
          connecting = { from: node.id };
          highlightTargets(node.id);
        }
      };
      
      port.onmouseenter = () => {
        if (connecting && port.dataset.dir === 'in' && connecting.from !== node.id) {
          port.classList.add('glow');
        }
      };
      
      port.onmouseleave = () => port.classList.remove('glow');
      
      port.onmouseup = () => {
        if (connecting && port.dataset.dir === 'in' && connecting.from !== node.id) {
          send({ type: 'connect', from: connecting.from, to: node.id });
        }
      };
    });
    
    canvas.appendChild(el);
  });
}

function highlightTargets(fromId) {
  document.querySelectorAll('.port.input').forEach(p => {
    if (p.dataset.id !== fromId) p.classList.add('glow');
  });
}

function clearHighlights() {
  document.querySelectorAll('.port.glow').forEach(p => p.classList.remove('glow'));
}

function renderEdges() {
  const svg = document.getElementById('edges');
  svg.querySelectorAll('path').forEach(p => p.remove());
  
  const area = document.getElementById('canvas-area');
  const rect = area.getBoundingClientRect();
  
  state.edges.forEach(edge => {
    const fromEl = document.querySelector(\`.node[data-id="\${edge.from}"] .port.output\`);
    const toEl = document.querySelector(\`.node[data-id="\${edge.to}"] .port.input\`);
    if (!fromEl || !toEl) return;
    
    const fr = fromEl.getBoundingClientRect();
    const tr = toEl.getBoundingClientRect();
    
    const x1 = fr.left + fr.width/2 - rect.left + area.scrollLeft;
    const y1 = fr.top + fr.height/2 - rect.top + area.scrollTop;
    const x2 = tr.left + tr.width/2 - rect.left + area.scrollLeft;
    const y2 = tr.top + tr.height/2 - rect.top + area.scrollTop;
    
    const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
    path.setAttribute('class', 'edge');
    path.setAttribute('d', bezier(x1, y1, x2, y2));
    path.setAttribute('marker-end', 'url(#arrow)');
    path.onclick = () => {
      if (confirm('Remove this connection?')) {
        send({ type: 'disconnect', from: edge.from, to: edge.to });
      }
    };
    svg.appendChild(path);
  });
}

function renderTempEdge(x1, y1, x2, y2) {
  const svg = document.getElementById('edges');
  let temp = svg.querySelector('.edge-temp');
  if (!temp) {
    temp = document.createElementNS('http://www.w3.org/2000/svg', 'path');
    temp.setAttribute('class', 'edge-temp');
    svg.appendChild(temp);
  }
  temp.setAttribute('d', bezier(x1, y1, x2, y2));
}

function clearTempEdge() {
  const temp = document.querySelector('.edge-temp');
  if (temp) temp.remove();
}

function bezier(x1, y1, x2, y2) {
  const dy = Math.abs(y2 - y1);
  const ctrl = Math.min(dy * 0.5, 80) + 20;
  return \`M\${x1},\${y1} C\${x1},\${y1+ctrl} \${x2},\${y2-ctrl} \${x2},\${y2}\`;
}

// ============ EVENTS ============
function onDrop(e) {
  e.preventDefault();
  try {
    const data = JSON.parse(e.dataTransfer.getData('text/plain'));
    const area = document.getElementById('canvas-area');
    const rect = area.getBoundingClientRect();
    const x = e.clientX - rect.left + area.scrollLeft - 100;
    const y = e.clientY - rect.top + area.scrollTop - 40;
    
    // Check if it's a group being dropped
    if (data.type === 'group' && data.groupId) {
      send({ type: 'use_group', groupId: data.groupId, x, y });
    } else {
      addNode(data, x, y);
    }
  } catch {}
}

function onDblClick(e) {
  if (e.target.closest('.node')) return;
  openQuickAdd(e.clientX, e.clientY);
}

function onCanvasMouseDown(e) {
  // Start panning if clicking on empty canvas (not on a node, port, toolbar, etc.)
  if (e.target.id === 'canvas-area' || e.target.id === 'canvas' || e.target.id === 'edges') {
    const area = document.getElementById('canvas-area');
    panning = {
      startX: e.clientX,
      startY: e.clientY,
      scrollX: area.scrollLeft,
      scrollY: area.scrollTop
    };
    area.style.cursor = 'grabbing';
    e.preventDefault();
  }
}

function onMouseMove(e) {
  // Canvas panning
  if (panning) {
    const area = document.getElementById('canvas-area');
    const dx = e.clientX - panning.startX;
    const dy = e.clientY - panning.startY;
    area.scrollLeft = panning.scrollX - dx;
    area.scrollTop = panning.scrollY - dy;
    return;
  }
  
  if (dragging) {
    const node = state.nodes.find(n => n.id === dragging.id);
    if (node) {
      node.x = Math.max(0, dragging.ox + (e.clientX - dragging.sx));
      node.y = Math.max(0, dragging.oy + (e.clientY - dragging.sy));
      render();
    }
  }
  
  if (connecting) {
    const area = document.getElementById('canvas-area');
    const rect = area.getBoundingClientRect();
    const fromEl = document.querySelector(\`.node[data-id="\${connecting.from}"] .port.output\`);
    if (fromEl) {
      const fr = fromEl.getBoundingClientRect();
      const x1 = fr.left + fr.width/2 - rect.left + area.scrollLeft;
      const y1 = fr.top + fr.height/2 - rect.top + area.scrollTop;
      const x2 = e.clientX - rect.left + area.scrollLeft;
      const y2 = e.clientY - rect.top + area.scrollTop;
      renderTempEdge(x1, y1, x2, y2);
    }
  }
}

function onMouseUp() {
  // Stop panning
  if (panning) {
    panning = null;
    document.getElementById('canvas-area').style.cursor = 'default';
  }
  
  if (dragging) {
    const node = state.nodes.find(n => n.id === dragging.id);
    if (node) {
      send({ type: 'update_positions', positions: [{ id: node.id, x: node.x, y: node.y }] });
    }
    dragging = null;
  }
  
  if (connecting) {
    connecting = null;
    clearHighlights();
    clearTempEdge();
  }
}

function onClick(e) {
  if (!e.target.closest('.ctx-menu')) hideCtx();
  if (!e.target.closest('.quick-add') && !e.target.closest('.node')) closeQuickAdd();
  
  // Close modals when clicking outside
  if (e.target.classList.contains('modal-bg')) {
    closeModal();
    closeGroupModal();
    closeGroupDetail();
  }
}

function onKeyDown(e) {
  if (e.key === 'Escape') {
    closeQuickAdd();
    closeModal();
    closeGroupModal();
    closeGroupDetail();
    hideCtx();
  }
  if ((e.key === 'Delete' || e.key === 'Backspace') && selected && !document.querySelector('.modal-bg.open')) {
    send({ type: 'remove_node', nodeId: selected });
    selected = null;
    render();
  }
}

// ============ QUICK ADD ============
function openQuickAdd(x, y) {
  quickPos = { x, y };
  const el = document.getElementById('quick-add');
  el.classList.add('open');
  el.style.left = Math.min(x, window.innerWidth - 340) + 'px';
  el.style.top = Math.min(y, window.innerHeight - 350) + 'px';
  
  const input = document.getElementById('search');
  input.value = '';
  input.focus();
  filterOps('');
}

function closeQuickAdd() {
  document.getElementById('quick-add').classList.remove('open');
}

function filterOps(q) {
  const list = document.getElementById('quick-list');
  const filtered = ops.filter(o => 
    o.name.toLowerCase().includes(q.toLowerCase()) ||
    o.desc.toLowerCase().includes(q.toLowerCase()) ||
    o.id.toLowerCase().includes(q.toLowerCase())
  );
  
  list.innerHTML = filtered.map((o, i) => \`
    <div class="quick-item \${i === 0 ? 'sel' : ''}" data-idx="\${i}">
      <span class="icon">\${o.icon}</span>
      <div class="info">
        <div class="name">\${o.name}</div>
        <div class="desc">\${o.desc}</div>
      </div>
      <span class="cat">\${o.cat}</span>
    </div>
  \`).join('');
  
  list.querySelectorAll('.quick-item').forEach(item => {
    item.onclick = () => {
      const op = filtered[parseInt(item.dataset.idx)];
      if (op && quickPos) {
        const area = document.getElementById('canvas-area');
        const rect = area.getBoundingClientRect();
        addNode(op, quickPos.x - rect.left + area.scrollLeft - 100, quickPos.y - rect.top + area.scrollTop - 40);
        closeQuickAdd();
      }
    };
  });
}

document.getElementById('search').oninput = (e) => filterOps(e.target.value);
document.getElementById('search').onkeydown = (e) => {
  const items = [...document.querySelectorAll('.quick-item')];
  const cur = items.findIndex(i => i.classList.contains('sel'));
  
  if (e.key === 'ArrowDown') {
    e.preventDefault();
    items.forEach(i => i.classList.remove('sel'));
    items[Math.min(cur + 1, items.length - 1)]?.classList.add('sel');
  }
  if (e.key === 'ArrowUp') {
    e.preventDefault();
    items.forEach(i => i.classList.remove('sel'));
    items[Math.max(cur - 1, 0)]?.classList.add('sel');
  }
  if (e.key === 'Enter') {
    const sel = document.querySelector('.quick-item.sel');
    if (sel) sel.click();
  }
};

// ============ NODE OPERATIONS ============
function addNode(op, x, y) {
  const id = op.id + '_' + Date.now();
  const node = {
    id,
    name: op.name,
    type: op.cat === 'read' ? 'source' : op.cat === 'write' ? 'sink' : 'transform',
    subtype: op.id,
    description: '',
    config: {},
    x: Math.max(0, x),
    y: Math.max(0, y)
  };
  send({ type: 'add_node', node });
  
  // Auto-connect to nearest node above
  setTimeout(() => {
    if (op.cat !== 'read') {
      autoConnect(id);
    }
  }, 100);
}

function autoConnect(toId) {
  const node = state.nodes.find(n => n.id === toId);
  if (!node) return;
  
  // Find nearest node that could connect
  let best = null;
  let bestDist = Infinity;
  
  state.nodes.forEach(n => {
    if (n.id === toId) return;
    // Prefer nodes above
    const dx = (n.x || 0) - (node.x || 0);
    const dy = (n.y || 0) - (node.y || 0);
    const dist = Math.sqrt(dx*dx + dy*dy);
    
    if (dy < 0 && dist < 250 && dist < bestDist) {
      best = n;
      bestDist = dist;
    }
  });
  
  if (best && !state.edges.some(e => e.to === toId)) {
    send({ type: 'connect', from: best.id, to: toId });
  }
}

// ============ AUTO LAYOUT (Sugiyama-style hierarchical) ============
function autoLayout() {
  if (state.nodes.length === 0) return;
  
  const nodes = state.nodes;
  const edges = state.edges;
  
  // Build adjacency lists
  const incoming = {}; // nodeId -> [fromIds]
  const outgoing = {}; // nodeId -> [toIds]
  nodes.forEach(n => {
    incoming[n.id] = [];
    outgoing[n.id] = [];
  });
  edges.forEach(e => {
    if (incoming[e.to]) incoming[e.to].push(e.from);
    if (outgoing[e.from]) outgoing[e.from].push(e.to);
  });
  
  // Step 1: Assign layers using longest path from sources
  const layers = {};
  const visited = new Set();
  
  function assignLayer(nodeId, minLayer) {
    if (visited.has(nodeId)) {
      layers[nodeId] = Math.max(layers[nodeId] || 0, minLayer);
      return layers[nodeId];
    }
    visited.add(nodeId);
    
    const incomingNodes = incoming[nodeId] || [];
    let maxParentLayer = -1;
    
    incomingNodes.forEach(parentId => {
      const parentLayer = assignLayer(parentId, 0);
      maxParentLayer = Math.max(maxParentLayer, parentLayer);
    });
    
    layers[nodeId] = Math.max(minLayer, maxParentLayer + 1);
    return layers[nodeId];
  }
  
  // Process all nodes (start from sinks and work backwards, or just iterate)
  nodes.forEach(n => assignLayer(n.id, 0));
  
  // Step 2: Group nodes by layer
  const layerGroups = {};
  let maxLayer = 0;
  nodes.forEach(n => {
    const layer = layers[n.id] || 0;
    maxLayer = Math.max(maxLayer, layer);
    if (!layerGroups[layer]) layerGroups[layer] = [];
    layerGroups[layer].push(n);
  });
  
  // Step 3: Order nodes within each layer to minimize crossings (simple barycenter heuristic)
  for (let L = 1; L <= maxLayer; L++) {
    const layerNodes = layerGroups[L] || [];
    
    // Calculate barycenter for each node based on connected nodes in previous layer
    layerNodes.forEach(node => {
      const parents = incoming[node.id] || [];
      const prevLayerNodes = layerGroups[L - 1] || [];
      
      let sum = 0;
      let count = 0;
      parents.forEach(parentId => {
        const idx = prevLayerNodes.findIndex(n => n.id === parentId);
        if (idx !== -1) {
          sum += idx;
          count++;
        }
      });
      
      node._barycenter = count > 0 ? sum / count : prevLayerNodes.length / 2;
    });
    
    // Sort by barycenter
    layerNodes.sort((a, b) => (a._barycenter || 0) - (b._barycenter || 0));
  }
  
  // Step 4: Assign positions
  const NODE_WIDTH = 220;
  const NODE_HEIGHT = 90;
  const H_GAP = 60;
  const V_GAP = 80;
  const START_X = 80;
  const START_Y = 80;
  
  // Find the widest layer
  let maxNodesInLayer = 0;
  for (let L = 0; L <= maxLayer; L++) {
    const count = (layerGroups[L] || []).length;
    maxNodesInLayer = Math.max(maxNodesInLayer, count);
  }
  
  const totalWidth = maxNodesInLayer * (NODE_WIDTH + H_GAP);
  
  const positions = [];
  
  for (let L = 0; L <= maxLayer; L++) {
    const layerNodes = layerGroups[L] || [];
    const layerWidth = layerNodes.length * (NODE_WIDTH + H_GAP) - H_GAP;
    const offsetX = (totalWidth - layerWidth) / 2; // Center the layer
    
    layerNodes.forEach((node, idx) => {
      const x = START_X + offsetX + idx * (NODE_WIDTH + H_GAP);
      const y = START_Y + L * (NODE_HEIGHT + V_GAP);
      positions.push({ id: node.id, x, y });
    });
  }
  
  // Send positions to server
  send({ type: 'update_positions', positions });
  
  // Update local state immediately for responsiveness
  positions.forEach(p => {
    const node = state.nodes.find(n => n.id === p.id);
    if (node) {
      node.x = p.x;
      node.y = p.y;
    }
  });
  render();
  
  // Fit view after layout
  setTimeout(fitView, 50);
}

function fitView() {
  if (state.nodes.length === 0) return;
  
  const area = document.getElementById('canvas-area');
  let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
  
  state.nodes.forEach(n => {
    minX = Math.min(minX, n.x || 0);
    minY = Math.min(minY, n.y || 0);
    maxX = Math.max(maxX, (n.x || 0) + 200);
    maxY = Math.max(maxY, (n.y || 0) + 80);
  });
  
  // Add padding
  area.scrollLeft = Math.max(0, minX - 50);
  area.scrollTop = Math.max(0, minY - 50);
}

function clearAll() {
  if (state.nodes.length === 0) return;
  if (!confirm('Delete all ' + state.nodes.length + ' nodes?')) return;
  send({ type: 'clear' });
}

// ============ CONTEXT MENU ============
function showCtx(e, nodeId) {
  selected = nodeId;
  const menu = document.getElementById('ctx-menu');
  menu.classList.add('open');
  menu.style.left = e.clientX + 'px';
  menu.style.top = e.clientY + 'px';
}

function hideCtx() {
  document.getElementById('ctx-menu').classList.remove('open');
}

function editNode() {
  hideCtx();
  if (selected) {
    const node = state.nodes.find(n => n.id === selected);
    if (node?.groupRef) {
      const group = (state.groups || []).find(g => g.id === node.groupRef);
      if (group) openGroupDetail(node, group);
    } else {
      openModal(selected);
    }
  }
}

function dupeNode() {
  hideCtx();
  const node = state.nodes.find(n => n.id === selected);
  if (!node) return;
  const newNode = { ...node, id: node.subtype + '_' + Date.now(), name: node.name + ' (copy)', x: node.x + 30, y: node.y + 30 };
  send({ type: 'add_node', node: newNode });
}

function delNode() {
  hideCtx();
  if (selected) {
    send({ type: 'remove_node', nodeId: selected });
    selected = null;
  }
}

// ============ MODAL ============
function openModal(nodeId) {
  const node = state.nodes.find(n => n.id === nodeId);
  if (!node) return;
  
  document.getElementById('modal-title').textContent = 'Edit: ' + node.name;
  document.getElementById('edit-id').value = node.id;
  document.getElementById('f-name').value = node.name;
  document.getElementById('f-desc').value = node.description || '';
  document.getElementById('f-config').value = JSON.stringify(node.config || {}, null, 2);
  document.getElementById('modal').classList.add('open');
}

function closeModal() {
  document.getElementById('modal').classList.remove('open');
}

function saveModal() {
  const id = document.getElementById('edit-id').value;
  const node = state.nodes.find(n => n.id === id);
  if (!node) return;
  
  let config = {};
  try {
    config = JSON.parse(document.getElementById('f-config').value || '{}');
  } catch {
    alert('Invalid JSON');
    return;
  }
  
  send({
    type: 'update_node',
    node: {
      ...node,
      name: document.getElementById('f-name').value || node.name,
      description: document.getElementById('f-desc').value,
      config
    }
  });
  closeModal();
}

function truncate(s, n) {
  return s.length > n ? s.slice(0, n) + '...' : s;
}

// ============ GROUPS ============
function toggleSelectMode() {
  selectMode = !selectMode;
  if (!selectMode) {
    multiSelected = [];
  }
  render();
}

function addToSelection() {
  hideCtx();
  if (selected && !multiSelected.includes(selected)) {
    multiSelected.push(selected);
    render();
  }
}

function createGroupFromSelection() {
  if (multiSelected.length < 2) {
    alert('Select at least 2 nodes to create a component');
    return;
  }
  
  // Show modal
  document.getElementById('group-modal').classList.add('open');
  document.getElementById('group-name').value = '';
  document.getElementById('group-desc').value = '';
  document.getElementById('group-node-count').textContent = multiSelected.length;
  
  // Show preview of selected nodes
  const preview = document.getElementById('group-nodes-preview');
  preview.innerHTML = multiSelected.map(id => {
    const node = state.nodes.find(n => n.id === id);
    const op = ops.find(o => o.id === (node ? node.subtype : '')) || { icon: '⚙️' };
    return '<span class="node-tag">' + op.icon + ' ' + (node ? node.name : id) + '</span>';
  }).join('');
}

function closeGroupModal() {
  document.getElementById('group-modal').classList.remove('open');
}

function openGroupDetail(node, group) {
  if (!group) return;
  try {
    const modal = document.getElementById('group-detail-modal');
    modal.classList.add('open');
    document.getElementById('group-detail-name').textContent = group.name || 'Component';
    document.getElementById('group-detail-desc').textContent = group.description || 'No description';
    
    const inputs = group.inputs || [];
    const outputs = group.outputs || [];
    const nodes = group.nodes || [];
    
    document.getElementById('group-detail-inputs').textContent = inputs.length > 0 ? inputs.map(i => i.name).join(', ') : '-';
    document.getElementById('group-detail-nodes').textContent = nodes.length + ' steps';
    document.getElementById('group-detail-outputs').textContent = outputs.length > 0 ? outputs.map(o => o.name).join(', ') : '-';
    
    // Render mini-diagram
    renderGroupDiagram(group);
  } catch (e) {
    console.error('Error opening group detail:', e);
  }
}

function closeGroupDetail() {
  document.getElementById('group-detail-modal').classList.remove('open');
}

function renderGroupDiagram(group) {
  const svg = document.getElementById('group-diagram');
  const nodes = group.nodes || [];
  const edges = group.edges || [];
  
  // Calculate bounds
  const padding = 40;
  const nodeW = 120, nodeH = 40;
  const maxX = Math.max(...nodes.map(n => n.x), 0) + nodeW + padding * 2;
  const maxY = Math.max(...nodes.map(n => n.y), 0) + nodeH + padding * 2;
  
  svg.setAttribute('viewBox', '0 0 ' + maxX + ' ' + maxY);
  svg.style.height = Math.max(200, maxY) + 'px';
  
  // Build SVG content
  let html = '<defs><marker id="mini-arrow" markerWidth="10" markerHeight="10" refX="8" refY="5" orient="auto">' +
    '<path d="M0,0 L10,5 L0,10 L3,5 Z" fill="var(--border-hover)"/></marker></defs>';
  
  // Draw edges first (behind nodes)
  edges.forEach(edge => {
    const from = nodes.find(n => n.id === edge.from);
    const to = nodes.find(n => n.id === edge.to);
    if (from && to) {
      const x1 = from.x + padding + nodeW;
      const y1 = from.y + padding + nodeH/2;
      const x2 = to.x + padding;
      const y2 = to.y + padding + nodeH/2;
      html += '<path class="mini-edge" d="M' + x1 + ',' + y1 + ' C' + (x1+40) + ',' + y1 + ' ' + (x2-40) + ',' + y2 + ' ' + x2 + ',' + y2 + '"/>';
    }
  });
  
  // Draw nodes
  const inputIds = group.inputs.map(i => i.nodeId);
  const outputIds = group.outputs.map(o => o.nodeId);
  
  nodes.forEach(node => {
    const x = node.x + padding;
    const y = node.y + padding;
    const isInput = inputIds.includes(node.id);
    const isOutput = outputIds.includes(node.id);
    const cls = isInput ? 'start' : (isOutput ? 'end' : '');
    
    html += '<rect class="mini-node ' + cls + '" x="' + x + '" y="' + y + '" width="' + nodeW + '" height="' + nodeH + '"/>';
    html += '<text x="' + (x + nodeW/2) + '" y="' + (y + nodeH/2 + 4) + '">' + truncate(node.name, 15) + '</text>';
  });
  
  svg.innerHTML = html;
}

function saveGroup() {
  const name = document.getElementById('group-name').value.trim();
  if (!name) {
    alert('Please enter a name for the component');
    return;
  }
  
  const description = document.getElementById('group-desc').value.trim();
  
  // Send to server
  send({
    type: 'create_group',
    nodeIds: multiSelected,
    name,
    description
  });
  
  closeGroupModal();
  multiSelected = [];
  selectMode = false;
  render();
}

function renderGroups() {
  const list = document.getElementById('groups-list');
  const groups = state.groups || [];
  const noGroups = document.getElementById('no-groups');
  
  if (groups.length === 0) {
    noGroups.style.display = 'block';
    // Clear any group items but keep the hint
    list.querySelectorAll('.op-item').forEach(el => el.remove());
    return;
  }
  
  noGroups.style.display = 'none';
  
  // Clear old group items
  list.querySelectorAll('.op-item').forEach(el => el.remove());
  
  groups.forEach(group => {
    const el = document.createElement('div');
    el.className = 'op-item group';
    el.draggable = true;
    el.innerHTML = 
      '<div class="icon">📦</div>' +
      '<div class="info">' +
        '<div class="name">' + group.name + '</div>' +
        '<div class="desc">' + (group.nodes ? group.nodes.length : 0) + ' nodes</div>' +
      '</div>';
    
    el.ondragstart = (e) => {
      e.dataTransfer.setData('text/plain', JSON.stringify({
        type: 'group',
        groupId: group.id,
        name: group.name
      }));
    };
    
    el.ondblclick = () => useGroup(group.id);
    
    list.appendChild(el);
  });
}

function useGroup(groupId) {
  const area = document.getElementById('canvas-area');
  const x = area.scrollLeft + 200;
  const y = area.scrollTop + 100;
  
  send({
    type: 'use_group',
    groupId,
    x,
    y
  });
}

// Start
init();
</script>
</body>
</html>`;
}
