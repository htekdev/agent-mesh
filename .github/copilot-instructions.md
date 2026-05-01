# Agent Mesh — Copilot CLI Extension

This repository contains a single Copilot CLI extension that enables cross-session agent communication via SQLite IPC.

## Key Files
- `extension.mjs` — The complete extension (single file, zero dependencies)
- `README.md` — Full documentation, architecture, and usage examples

## How It Works
The extension uses `node:sqlite` (DatabaseSync) for lock-free, WAL-mode cross-process communication. Each Copilot CLI session auto-registers as a mesh agent on startup and polls for incoming messages every 10 seconds.

## Tools Provided
- `send_message` — Send a message to another session by workspace name or session ID
- `reply_to_message` — Reply to a received message (threaded)
- `get_message` — Retrieve a message and its replies
- `get_agents` — List all registered sessions (active/stopped)
