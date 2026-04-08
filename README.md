# pi-extension-dag-pipeline

A visual Data Pipeline (DAG) builder extension for `pi-coding-agent`.

## Features
- **Web UI (`/dag-web`)**: Drag-and-drop nodes, connect them to build pipelines
- **TUI Component (`/dag`)**: View your pipelines directly in the terminal
- **Agent Awareness**: The AI agent automatically knows your pipeline structure
- **Sugiyama Layout**: Automatic hierarchical arrangement of nodes
- **Reusable Components**: Select multiple nodes to create reusable sub-pipelines
- **Prompt Generation (`/dag-prompt`)**: Automatically generate implementation code for your DAG

## Installation

```bash
mkdir -p ~/.pi/extensions
cd ~/.pi/extensions
git clone https://github.com/FernandoFailla/pi-extension-dag-pipeline.git dag-pipeline
cd dag-pipeline
npm install
```

## Usage

Start pi, then type:
- `/dag-web` to open the visual builder in your browser
- `/dag` to see the current pipeline status in the terminal
- `/dag-prompt` to generate code based on the pipeline

## Author
Fernando Failla
