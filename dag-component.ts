/**
 * DAG Visual Component
 *
 * A TUI component for viewing and editing the DAG visually
 */

import { matchesKey, visibleWidth, truncateToWidth, Key } from "@mariozechner/pi-tui";
import { type DAGState, type DAGNode, type DAGEdge, type NodeType, validateDAG } from "./dag-types";

type Mode = "view" | "add-node" | "edit-node" | "connect" | "help";
type AddNodeStep = "type" | "id" | "name" | "subtype" | "description";

interface Theme {
  fg: (color: string, text: string) => string;
  bg: (color: string, text: string) => string;
  bold: (text: string) => string;
}

export class DAGComponent {
  private state: DAGState;
  private tui: { requestRender: () => void };
  private theme: Theme;
  private onSave: (state: DAGState) => void;
  private onClose: () => void;

  private mode: Mode = "view";
  private selectedNodeIndex: number = 0;
  private connectFromNode: string | null = null;
  private cachedLines: string[] = [];
  private cachedWidth: number = 0;

  // For add-node mode
  private addNodeStep: AddNodeStep = "type";
  private newNode: Partial<DAGNode> = {};
  private inputBuffer: string = "";

  // Scroll state
  private scrollOffset: number = 0;
  private viewportHeight: number = 20;

  constructor(
    tui: { requestRender: () => void },
    theme: Theme,
    state: DAGState,
    onSave: (state: DAGState) => void,
    onClose: () => void
  ) {
    this.tui = tui;
    this.theme = theme;
    this.state = JSON.parse(JSON.stringify(state)); // Deep copy
    this.onSave = onSave;
    this.onClose = onClose;
  }

  handleInput(data: string): void {
    if (this.mode === "help") {
      // Any key exits help
      this.mode = "view";
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    if (this.mode === "add-node") {
      this.handleAddNodeInput(data);
      return;
    }

    if (this.mode === "connect") {
      this.handleConnectInput(data);
      return;
    }

    if (this.mode === "edit-node") {
      this.handleEditNodeInput(data);
      return;
    }

    // View mode
    if (matchesKey(data, Key.escape) || data === "q" || data === "Q") {
      this.onSave(this.state);
      this.onClose();
      return;
    }

    if (data === "?" || data === "h" || data === "H") {
      this.mode = "help";
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    if (matchesKey(data, Key.up) || data === "k") {
      if (this.state.nodes.length > 0) {
        this.selectedNodeIndex = Math.max(0, this.selectedNodeIndex - 1);
        this.ensureVisible();
        this.invalidate();
        this.tui.requestRender();
      }
      return;
    }

    if (matchesKey(data, Key.down) || data === "j") {
      if (this.state.nodes.length > 0) {
        this.selectedNodeIndex = Math.min(this.state.nodes.length - 1, this.selectedNodeIndex + 1);
        this.ensureVisible();
        this.invalidate();
        this.tui.requestRender();
      }
      return;
    }

    if (data === "a" || data === "A") {
      this.mode = "add-node";
      this.addNodeStep = "type";
      this.newNode = {};
      this.inputBuffer = "";
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    if ((data === "d" || data === "D") && this.state.nodes.length > 0) {
      const node = this.state.nodes[this.selectedNodeIndex];
      this.state.nodes.splice(this.selectedNodeIndex, 1);
      this.state.edges = this.state.edges.filter(
        e => e.from !== node.id && e.to !== node.id
      );
      this.selectedNodeIndex = Math.min(this.selectedNodeIndex, this.state.nodes.length - 1);
      this.selectedNodeIndex = Math.max(0, this.selectedNodeIndex);
      this.onSave(this.state);
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    if ((data === "c" || data === "C") && this.state.nodes.length > 0) {
      this.mode = "connect";
      this.connectFromNode = this.state.nodes[this.selectedNodeIndex]?.id ?? null;
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    if ((data === "e" || data === "E") && this.state.nodes.length > 0) {
      this.mode = "edit-node";
      this.addNodeStep = "name";
      const node = this.state.nodes[this.selectedNodeIndex];
      this.inputBuffer = node.name;
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    if (data === "x" || data === "X") {
      // Clear all
      this.state.nodes = [];
      this.state.edges = [];
      this.selectedNodeIndex = 0;
      this.onSave(this.state);
      this.invalidate();
      this.tui.requestRender();
      return;
    }
  }

  private handleAddNodeInput(data: string): void {
    if (matchesKey(data, Key.escape)) {
      this.mode = "view";
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    if (this.addNodeStep === "type") {
      if (data === "1" || data === "s" || data === "S") {
        this.newNode.type = "source";
        this.addNodeStep = "id";
      } else if (data === "2" || data === "t" || data === "T") {
        this.newNode.type = "transform";
        this.addNodeStep = "id";
      } else if (data === "3" || data === "k" || data === "K") {
        this.newNode.type = "sink";
        this.addNodeStep = "id";
      }
      this.inputBuffer = "";
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    // Text input for other steps
    if (matchesKey(data, Key.enter)) {
      if (this.addNodeStep === "id") {
        if (this.inputBuffer.trim() && !this.state.nodes.some(n => n.id === this.inputBuffer.trim())) {
          this.newNode.id = this.inputBuffer.trim();
          this.addNodeStep = "name";
          this.inputBuffer = "";
        }
      } else if (this.addNodeStep === "name") {
        if (this.inputBuffer.trim()) {
          this.newNode.name = this.inputBuffer.trim();
          this.addNodeStep = "subtype";
          this.inputBuffer = "";
        }
      } else if (this.addNodeStep === "subtype") {
        this.newNode.subtype = this.inputBuffer.trim() || undefined;
        this.addNodeStep = "description";
        this.inputBuffer = "";
      } else if (this.addNodeStep === "description") {
        this.newNode.description = this.inputBuffer.trim();
        // Create the node
        const node: DAGNode = {
          id: this.newNode.id!,
          name: this.newNode.name!,
          type: this.newNode.type as NodeType,
          subtype: this.newNode.subtype,
          description: this.newNode.description || "",
          config: {},
          x: 100 + (this.state.nodes.length % 4) * 200,
          y: 50 + Math.floor(this.state.nodes.length / 4) * 120,
        };
        this.state.nodes.push(node);
        this.selectedNodeIndex = this.state.nodes.length - 1;
        this.onSave(this.state);
        this.mode = "view";
      }
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    if (matchesKey(data, Key.backspace)) {
      this.inputBuffer = this.inputBuffer.slice(0, -1);
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    // Regular character input
    if (data.length === 1 && data.charCodeAt(0) >= 32) {
      this.inputBuffer += data;
      this.invalidate();
      this.tui.requestRender();
    }
  }

  private handleConnectInput(data: string): void {
    if (matchesKey(data, Key.escape)) {
      this.mode = "view";
      this.connectFromNode = null;
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    if (matchesKey(data, Key.up) || data === "k") {
      this.selectedNodeIndex = Math.max(0, this.selectedNodeIndex - 1);
      this.ensureVisible();
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    if (matchesKey(data, Key.down) || data === "j") {
      this.selectedNodeIndex = Math.min(this.state.nodes.length - 1, this.selectedNodeIndex + 1);
      this.ensureVisible();
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    if (matchesKey(data, Key.enter)) {
      const toNode = this.state.nodes[this.selectedNodeIndex];
      if (toNode && this.connectFromNode && toNode.id !== this.connectFromNode) {
        // Check if edge already exists
        const exists = this.state.edges.some(
          e => e.from === this.connectFromNode && e.to === toNode.id
        );
        if (!exists) {
          this.state.edges.push({
            id: `${this.connectFromNode}->${toNode.id}`,
            from: this.connectFromNode,
            to: toNode.id,
          });
          this.onSave(this.state);
        }
      }
      this.mode = "view";
      this.connectFromNode = null;
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    // 'r' to remove connection
    if (data === "r" || data === "R") {
      const toNode = this.state.nodes[this.selectedNodeIndex];
      if (toNode && this.connectFromNode) {
        this.state.edges = this.state.edges.filter(
          e => !(e.from === this.connectFromNode && e.to === toNode.id)
        );
        this.onSave(this.state);
      }
      this.invalidate();
      this.tui.requestRender();
      return;
    }
  }

  private handleEditNodeInput(data: string): void {
    if (matchesKey(data, Key.escape)) {
      this.mode = "view";
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    const node = this.state.nodes[this.selectedNodeIndex];
    if (!node) {
      this.mode = "view";
      return;
    }

    if (matchesKey(data, Key.enter)) {
      if (this.addNodeStep === "name") {
        if (this.inputBuffer.trim()) {
          node.name = this.inputBuffer.trim();
          this.addNodeStep = "subtype";
          this.inputBuffer = node.subtype || "";
        }
      } else if (this.addNodeStep === "subtype") {
        node.subtype = this.inputBuffer.trim() || undefined;
        this.addNodeStep = "description";
        this.inputBuffer = node.description || "";
      } else if (this.addNodeStep === "description") {
        node.description = this.inputBuffer.trim();
        this.onSave(this.state);
        this.mode = "view";
      }
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    if (matchesKey(data, Key.backspace)) {
      this.inputBuffer = this.inputBuffer.slice(0, -1);
      this.invalidate();
      this.tui.requestRender();
      return;
    }

    if (data.length === 1 && data.charCodeAt(0) >= 32) {
      this.inputBuffer += data;
      this.invalidate();
      this.tui.requestRender();
    }
  }

  private ensureVisible(): void {
    if (this.selectedNodeIndex < this.scrollOffset) {
      this.scrollOffset = this.selectedNodeIndex;
    } else if (this.selectedNodeIndex >= this.scrollOffset + this.viewportHeight - 10) {
      this.scrollOffset = this.selectedNodeIndex - this.viewportHeight + 11;
    }
  }

  invalidate(): void {
    this.cachedWidth = 0;
    this.cachedLines = [];
  }

  render(width: number): string[] {
    if (width === this.cachedWidth && this.cachedLines.length > 0) {
      return this.cachedLines;
    }

    const lines: string[] = [];
    const t = this.theme;

    const boxWidth = Math.min(width - 4, 100);
    const dim = (s: string) => t.fg("dim", s);
    const bold = (s: string) => t.bold(s);

    const boxLine = (content: string): string => {
      const contentLen = visibleWidth(content);
      const padding = Math.max(0, boxWidth - contentLen - 2);
      return dim(" │ ") + content + " ".repeat(padding) + dim("│");
    };

    const emptyLine = (): string => dim(" │") + " ".repeat(boxWidth) + dim("│");

    // Top border
    lines.push(dim(` ╭${"─".repeat(boxWidth)}╮`));

    // Title
    const title = bold(t.fg("accent", "  DATA PIPELINE DAG BUILDER  "));
    lines.push(boxLine(title));
    lines.push(dim(` ├${"─".repeat(boxWidth)}┤`));

    // Mode indicator
    const modeText = this.getModeText();
    lines.push(boxLine(t.fg("muted", `Mode: ${modeText}`)));
    lines.push(emptyLine());

    if (this.mode === "help") {
      lines.push(...this.renderHelp(boxWidth, boxLine, t));
    } else if (this.mode === "add-node") {
      lines.push(...this.renderAddNode(boxWidth, boxLine, t));
    } else if (this.mode === "edit-node") {
      lines.push(...this.renderEditNode(boxWidth, boxLine, t));
    } else {
      lines.push(...this.renderDAG(boxWidth, boxLine, emptyLine, t));
    }

    // Validation
    const validation = validateDAG(this.state);
    if (!validation.valid || validation.errors.length > 0) {
      lines.push(dim(` ├${"─".repeat(boxWidth)}┤`));
      for (const error of validation.errors.slice(0, 3)) {
        const color = error.startsWith("Warning") ? "warning" : "error";
        lines.push(boxLine(t.fg(color, `⚠ ${truncateToWidth(error, boxWidth - 6)}`)));
      }
    }

    // Footer with shortcuts
    lines.push(dim(` ├${"─".repeat(boxWidth)}┤`));
    const shortcuts = this.getShortcuts();
    lines.push(boxLine(t.fg("dim", shortcuts)));

    // Bottom border
    lines.push(dim(` ╰${"─".repeat(boxWidth)}╯`));

    this.cachedLines = lines;
    this.cachedWidth = width;
    return lines;
  }

  private getModeText(): string {
    switch (this.mode) {
      case "view": return "View/Edit";
      case "add-node": return "Add Node";
      case "edit-node": return "Edit Node";
      case "connect": return `Connect (from ${this.connectFromNode})`;
      case "help": return "Help";
      default: return "Unknown";
    }
  }

  private getShortcuts(): string {
    switch (this.mode) {
      case "view":
        return "↑↓:select a:add d:delete c:connect e:edit x:clear ?:help q:quit";
      case "add-node":
        return "1/s:source 2/t:transform 3/k:sink ESC:cancel";
      case "connect":
        return "↑↓:select ENTER:connect r:remove ESC:cancel";
      case "edit-node":
        return "ENTER:next ESC:cancel";
      case "help":
        return "Press any key to return";
      default:
        return "ESC:back q:quit";
    }
  }

  private renderHelp(boxWidth: number, boxLine: (s: string) => string, t: Theme): string[] {
    const lines: string[] = [];
    const bold = (s: string) => t.bold(s);

    lines.push(boxLine(bold("KEYBOARD SHORTCUTS")));
    lines.push(boxLine(""));
    lines.push(boxLine(`${t.fg("accent", "Navigation:")}`));
    lines.push(boxLine("  ↑/k, ↓/j    Move selection up/down"));
    lines.push(boxLine("  q/ESC       Quit (saves automatically)"));
    lines.push(boxLine(""));
    lines.push(boxLine(`${t.fg("accent", "Node Operations:")}`));
    lines.push(boxLine("  a           Add a new node"));
    lines.push(boxLine("  d           Delete selected node"));
    lines.push(boxLine("  e           Edit selected node"));
    lines.push(boxLine("  x           Clear all nodes"));
    lines.push(boxLine(""));
    lines.push(boxLine(`${t.fg("accent", "Connections:")}`));
    lines.push(boxLine("  c           Start connecting from selected node"));
    lines.push(boxLine("              Then select target and press ENTER"));
    lines.push(boxLine("  r           Remove connection (in connect mode)"));
    lines.push(boxLine(""));
    lines.push(boxLine(`${t.fg("accent", "Node Types:")}`));
    lines.push(boxLine(`  ${t.fg("success", "📥 Source")}    Data input (files, databases, APIs)`));
    lines.push(boxLine(`  ${t.fg("warning", "⚙️  Transform")} Data processing (filter, map, join)`));
    lines.push(boxLine(`  ${t.fg("error", "📤 Sink")}      Data output (files, databases, APIs)`));

    return lines;
  }

  private renderAddNode(boxWidth: number, boxLine: (s: string) => string, t: Theme): string[] {
    const lines: string[] = [];
    const bold = (s: string) => t.bold(s);

    lines.push(boxLine(bold("ADD NEW NODE")));
    lines.push(boxLine(""));

    if (this.addNodeStep === "type") {
      lines.push(boxLine("Select node type:"));
      lines.push(boxLine(""));
      lines.push(boxLine(`  ${t.fg("success", "[1/S]")} 📥 Source    - Data input`));
      lines.push(boxLine(`  ${t.fg("warning", "[2/T]")} ⚙️  Transform - Data processing`));
      lines.push(boxLine(`  ${t.fg("error", "[3/K]")} 📤 Sink      - Data output`));
    } else {
      const typeSymbol = this.newNode.type === "source" ? "📥" :
                        this.newNode.type === "transform" ? "⚙️" : "📤";
      lines.push(boxLine(`Type: ${typeSymbol} ${this.newNode.type}`));

      if (this.addNodeStep === "id" || this.newNode.id) {
        const label = this.addNodeStep === "id" ? t.fg("accent", "→") : " ";
        const value = this.addNodeStep === "id" ? this.inputBuffer + "▌" : this.newNode.id;
        lines.push(boxLine(`${label} ID: ${value}`));
      }

      if (this.addNodeStep === "name" || this.newNode.name) {
        const label = this.addNodeStep === "name" ? t.fg("accent", "→") : " ";
        const value = this.addNodeStep === "name" ? this.inputBuffer + "▌" : this.newNode.name;
        lines.push(boxLine(`${label} Name: ${value}`));
      }

      if (this.addNodeStep === "subtype" || this.newNode.subtype !== undefined) {
        const label = this.addNodeStep === "subtype" ? t.fg("accent", "→") : " ";
        const value = this.addNodeStep === "subtype" ? this.inputBuffer + "▌" : (this.newNode.subtype || "(none)");
        lines.push(boxLine(`${label} Subtype: ${value}`));
      }

      if (this.addNodeStep === "description") {
        lines.push(boxLine(`${t.fg("accent", "→")} Description: ${this.inputBuffer}▌`));
      }
    }

    return lines;
  }

  private renderEditNode(boxWidth: number, boxLine: (s: string) => string, t: Theme): string[] {
    const lines: string[] = [];
    const bold = (s: string) => t.bold(s);
    const node = this.state.nodes[this.selectedNodeIndex];

    if (!node) {
      lines.push(boxLine("No node selected"));
      return lines;
    }

    lines.push(boxLine(bold(`EDIT NODE: ${node.id}`)));
    lines.push(boxLine(""));

    const typeSymbol = node.type === "source" ? "📥" :
                      node.type === "transform" ? "⚙️" : "📤";
    lines.push(boxLine(`Type: ${typeSymbol} ${node.type} (not editable)`));

    const nameLabel = this.addNodeStep === "name" ? t.fg("accent", "→") : " ";
    const nameValue = this.addNodeStep === "name" ? this.inputBuffer + "▌" : node.name;
    lines.push(boxLine(`${nameLabel} Name: ${nameValue}`));

    const subtypeLabel = this.addNodeStep === "subtype" ? t.fg("accent", "→") : " ";
    const subtypeValue = this.addNodeStep === "subtype" ? this.inputBuffer + "▌" : (node.subtype || "(none)");
    lines.push(boxLine(`${subtypeLabel} Subtype: ${subtypeValue}`));

    const descLabel = this.addNodeStep === "description" ? t.fg("accent", "→") : " ";
    const descValue = this.addNodeStep === "description" ? this.inputBuffer + "▌" : (node.description || "(none)");
    lines.push(boxLine(`${descLabel} Description: ${descValue}`));

    return lines;
  }

  private renderDAG(boxWidth: number, boxLine: (s: string) => string, emptyLine: () => string, t: Theme): string[] {
    const lines: string[] = [];
    const bold = (s: string) => t.bold(s);

    if (this.state.nodes.length === 0) {
      lines.push(boxLine(t.fg("muted", "No nodes defined. Press 'a' to add a node.")));
      lines.push(emptyLine());
      return lines;
    }

    // Group nodes by type
    const sources = this.state.nodes.filter(n => n.type === "source");
    const transforms = this.state.nodes.filter(n => n.type === "transform");
    const sinks = this.state.nodes.filter(n => n.type === "sink");

    const renderNode = (node: DAGNode, idx: number): string => {
      const isSelected = idx === this.selectedNodeIndex;
      const isConnectSource = this.connectFromNode === node.id;
      const symbol = node.type === "source" ? "📥" : node.type === "transform" ? "⚙️" : "📤";
      const color = node.type === "source" ? "success" : node.type === "transform" ? "warning" : "error";

      let line = `  ${symbol} [${node.id}] ${node.name}`;
      if (node.subtype) line += ` (${node.subtype})`;

      // Connections
      const outgoing = this.state.edges.filter(e => e.from === node.id);
      if (outgoing.length > 0) {
        const targets = outgoing.map(e => {
          const targetNode = this.state.nodes.find(n => n.id === e.to);
          return targetNode ? targetNode.id : e.to;
        }).join(", ");
        line += ` → [${targets}]`;
      }

      line = truncateToWidth(line, boxWidth - 6);

      if (isSelected) {
        line = t.bg("selectedBg", t.fg(color, bold(line)));
        line = `${t.fg("accent", "▶")}${line}`;
      } else if (isConnectSource) {
        line = t.fg("accent", line);
        line = ` ${line}`;
      } else {
        line = t.fg(color, line);
        line = ` ${line}`;
      }

      return line;
    };

    let nodeIndex = 0;

    if (sources.length > 0) {
      lines.push(boxLine(bold(t.fg("success", "SOURCES:"))));
      for (const node of sources) {
        const globalIdx = this.state.nodes.indexOf(node);
        lines.push(boxLine(renderNode(node, globalIdx)));
      }
      lines.push(emptyLine());
    }

    if (transforms.length > 0) {
      lines.push(boxLine(bold(t.fg("warning", "TRANSFORMS:"))));
      for (const node of transforms) {
        const globalIdx = this.state.nodes.indexOf(node);
        lines.push(boxLine(renderNode(node, globalIdx)));
      }
      lines.push(emptyLine());
    }

    if (sinks.length > 0) {
      lines.push(boxLine(bold(t.fg("error", "SINKS:"))));
      for (const node of sinks) {
        const globalIdx = this.state.nodes.indexOf(node);
        lines.push(boxLine(renderNode(node, globalIdx)));
      }
      lines.push(emptyLine());
    }

    // Show ASCII flow diagram
    if (this.state.edges.length > 0) {
      lines.push(boxLine(bold("DATA FLOW:")));
      lines.push(...this.renderFlowDiagram(boxWidth, boxLine, t));
    }

    return lines;
  }

  private renderFlowDiagram(boxWidth: number, boxLine: (s: string) => string, t: Theme): string[] {
    const lines: string[] = [];

    // Find root nodes (no incoming edges)
    const roots = this.state.nodes.filter(n =>
      !this.state.edges.some(e => e.to === n.id)
    );

    const visited = new Set<string>();
    const rendered = new Set<string>();

    const renderBranch = (nodeId: string, prefix: string, isLast: boolean): void => {
      if (rendered.has(nodeId)) {
        lines.push(boxLine(`${prefix}${isLast ? "└" : "├"}─ (${nodeId}) ...`));
        return;
      }
      rendered.add(nodeId);

      const node = this.state.nodes.find(n => n.id === nodeId);
      if (!node) return;

      const symbol = node.type === "source" ? "📥" : node.type === "transform" ? "⚙️" : "📤";
      const color = node.type === "source" ? "success" : node.type === "transform" ? "warning" : "error";
      const connector = isLast ? "└" : "├";
      const nodeText = `${symbol} ${node.name}`;

      lines.push(boxLine(t.fg(color, `${prefix}${connector}─ ${truncateToWidth(nodeText, boxWidth - prefix.length - 10)}`)));

      const children = this.state.edges.filter(e => e.from === nodeId);
      const childPrefix = prefix + (isLast ? "   " : "│  ");

      for (let i = 0; i < children.length; i++) {
        const edge = children[i];
        renderBranch(edge.to, childPrefix, i === children.length - 1);
      }
    };

    for (let i = 0; i < roots.length; i++) {
      renderBranch(roots[i].id, "  ", i === roots.length - 1);
    }

    // Render orphaned nodes (no connections)
    const orphans = this.state.nodes.filter(n =>
      !this.state.edges.some(e => e.from === n.id || e.to === n.id)
    );
    if (orphans.length > 0 && rendered.size < this.state.nodes.length) {
      lines.push(boxLine(t.fg("muted", "  (disconnected nodes):")));
      for (const node of orphans) {
        if (!rendered.has(node.id)) {
          const symbol = node.type === "source" ? "📥" : node.type === "transform" ? "⚙️" : "📤";
          lines.push(boxLine(t.fg("muted", `  ○ ${symbol} ${node.name}`)));
        }
      }
    }

    return lines;
  }
}
