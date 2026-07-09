// Extension: agent-mesh
// Cross-session agent communication mesh via SQLite IPC
// Spec: data/specs/multi-agent-orchestration-v2.md
// NOTE: Phase 2 concern — no cross-session trust boundary enforcement.
// All sessions currently trusted equally (same user, same machine). (#12)

import { joinSession } from "@github/copilot-sdk/extension";
import { execFile } from "node:child_process";
import { join, dirname, resolve as resolvePath } from "node:path";
import { mkdirSync, existsSync, readFileSync, statSync } from "node:fs";
import { fileURLToPath } from "node:url";

// ─── Graceful fallback if node:sqlite unavailable (Node < 22) ────
let DatabaseSync;
try {
    ({ DatabaseSync } = await import("node:sqlite"));
} catch {
    const session = await joinSession({
        hooks: {
            onSessionStart: async () => ({
                additionalContext:
                    "⚠️ agent-mesh extension failed to load: node:sqlite requires Node.js 22+. " +
                    "The mesh tools (send_message, get_agents, etc.) are unavailable this session.",
            }),
        },
        tools: [],
    });
    // Stop here — extension is a no-op stub
    throw new Error("node:sqlite not available — agent-mesh requires Node.js 22+");
}

// ─── Configuration ───────────────────────────────────────────────
const POLL_INTERVAL_MS = 10_000; // 10 seconds
const MAX_MESSAGES_PER_POLL = 5; // Prevent message storms
const MAX_MESSAGE_SIZE = 10240; // 10KB content limit per message (#8)

// DB co-located with the extension file itself
const __dirname = dirname(fileURLToPath(import.meta.url));
const DB_PATH = join(__dirname, "agent-mesh.db");
const SPAWN_COPILOT_SCRIPT_PATH = join(__dirname, "spawn-copilot.ps1");

// ─── Database Setup ──────────────────────────────────────────────
const db = new DatabaseSync(DB_PATH);
db.exec("PRAGMA journal_mode = WAL");
db.exec("PRAGMA busy_timeout = 5000");
db.exec("PRAGMA synchronous = NORMAL");
db.exec("PRAGMA foreign_keys = ON");

// Create tables (idempotent)
db.exec(`
    CREATE TABLE IF NOT EXISTS agent_sessions (
        session_id      TEXT PRIMARY KEY,
        agent_name      TEXT,
        agent_description TEXT,
        cwd             TEXT,
        repo            TEXT,
        status          TEXT DEFAULT 'active',
        registered_at   TEXT NOT NULL,
        last_heartbeat  TEXT NOT NULL,
        metadata        TEXT
    )
`);
db.exec(`CREATE INDEX IF NOT EXISTS idx_sessions_status ON agent_sessions(status)`);

db.exec(`
    CREATE TABLE IF NOT EXISTS agent_messages (
        message_id          INTEGER PRIMARY KEY AUTOINCREMENT,
        sender_session_id   TEXT NOT NULL,
        recipient_session_id TEXT NOT NULL,
        content             TEXT NOT NULL,
        original_message_id INTEGER,
        priority            TEXT DEFAULT 'normal',
        created_at          TEXT NOT NULL,
        read                INTEGER DEFAULT 0,
        read_at             TEXT,
        expires_at          TEXT,
        FOREIGN KEY (sender_session_id) REFERENCES agent_sessions(session_id),
        FOREIGN KEY (recipient_session_id) REFERENCES agent_sessions(session_id),
        FOREIGN KEY (original_message_id) REFERENCES agent_messages(message_id)
    )
`);
db.exec(`CREATE INDEX IF NOT EXISTS idx_messages_recipient ON agent_messages(recipient_session_id, read)`);
db.exec(`CREATE INDEX IF NOT EXISTS idx_messages_sender ON agent_messages(sender_session_id)`);
db.exec(`CREATE INDEX IF NOT EXISTS idx_messages_original ON agent_messages(original_message_id)`);

// ─── Prepared Statements (hot-path cache) ────────────────────────
// Compiled once at load time to avoid repeated SQL parsing in the poll
// loop (runs every 10 s) and in routeMessage (called per message).
const stmtHeartbeat = db.prepare(
    "UPDATE agent_sessions SET last_heartbeat = ? WHERE session_id = ?"
);
const stmtFetchUnread = db.prepare(`
    SELECT m.*, s.agent_name as sender_name, s.repo as sender_repo
    FROM agent_messages m
    LEFT JOIN agent_sessions s ON m.sender_session_id = s.session_id
    WHERE m.recipient_session_id = ? AND m.read = 0
    AND (m.expires_at IS NULL OR m.expires_at > ?)
    ORDER BY
        CASE m.priority
            WHEN 'urgent' THEN 0
            WHEN 'high' THEN 1
            WHEN 'normal' THEN 2
            WHEN 'low' THEN 3
        END,
        m.created_at ASC
    LIMIT ?
`);
const stmtCountUnread = db.prepare(
    "SELECT COUNT(*) as cnt FROM agent_messages WHERE recipient_session_id = ? AND read = 0"
);
const stmtCountRecentPair = db.prepare(`
    SELECT COUNT(*) as cnt FROM agent_messages
    WHERE ((sender_session_id = ? AND recipient_session_id = ?)
        OR (sender_session_id = ? AND recipient_session_id = ?))
    AND created_at > ?
`);
const stmtMarkRead = db.prepare(
    "UPDATE agent_messages SET read = 1, read_at = ? WHERE message_id = ?"
);
const stmtGetMessageSender = db.prepare(
    "SELECT sender_session_id FROM agent_messages WHERE message_id = ?"
);

// ─── State ───────────────────────────────────────────────────────
let currentSessionId = null;
let pollTimer = null;

// ─── Early Registration Helper ───────────────────────────────────
// Derives repo/cwd/description from process context (no hook needed)
function deriveSessionContext() {
    const cwd = process.cwd();
    // Walk up to find git repo root, fallback to cwd basename
    let repoRoot = cwd;
    let searchDir = cwd;
    while (searchDir) {
        if (existsSync(join(searchDir, ".git"))) {
            repoRoot = searchDir;
            break;
        }
        const parent = dirname(searchDir);
        if (parent === searchDir) break; // filesystem root
        searchDir = parent;
    }
    const repo = repoRoot.split(/[\\/]/).pop() || "unknown";

    // Derive agent description from copilot-instructions.md (best-effort)
    let agentDescription = repo;
    try {
        const instrPath = join(cwd, ".github", "copilot-instructions.md");
        if (existsSync(instrPath)) {
            const firstLine = readFileSync(instrPath, "utf-8")
                .split("\n")
                .find((l) => l.trim());
            if (firstLine)
                agentDescription = firstLine
                    .replace(/^#+\s*/, "")
                    .trim()
                    .slice(0, 200);
        }
    } catch {
        /* best-effort */
    }

    return { cwd, repo, agentDescription };
}

function registerSession(sessionId, cwd, repo, agentDescription) {
    const now = new Date().toISOString();
    db.prepare(`
        INSERT INTO agent_sessions (session_id, agent_name, agent_description, cwd, repo, status, registered_at, last_heartbeat)
        VALUES (?, ?, ?, ?, ?, 'active', ?, ?)
        ON CONFLICT(session_id) DO UPDATE SET
            agent_name = excluded.agent_name,
            agent_description = excluded.agent_description,
            cwd = excluded.cwd,
            repo = excluded.repo,
            status = 'active',
            last_heartbeat = excluded.last_heartbeat
    `).run(sessionId, repo, agentDescription, cwd, repo, now, now);
}

function cleanupStaleData(sessionId) {
    // Clean up stale sessions (no heartbeat in 10+ minutes)
    const tenMinutesAgo = new Date(Date.now() - 600 * 1000).toISOString();
    db.prepare(`
        UPDATE agent_sessions SET status = 'stopped'
        WHERE status = 'active' AND session_id != ?
        AND last_heartbeat < ?
    `).run(sessionId, tenMinutesAgo);

    const twentyFourHoursAgo = new Date(Date.now() - 86400 * 1000).toISOString();

    // Delete replies FIRST (they reference originals via original_message_id FK)
    db.prepare(`
        DELETE FROM agent_messages
        WHERE original_message_id IS NOT NULL
        AND created_at < ?
        AND read = 1
    `).run(twentyFourHoursAgo);

    // Now safe to delete originals (no FK references pointing at them)
    db.prepare(`
        DELETE FROM agent_messages
        WHERE created_at < ?
        AND read = 1
    `).run(twentyFourHoursAgo);

    // Purge unread messages to stopped sessions older than 24h (replies first)
    db.prepare(`
        DELETE FROM agent_messages
        WHERE original_message_id IS NOT NULL
        AND created_at < ?
        AND read = 0
        AND recipient_session_id IN (
            SELECT session_id FROM agent_sessions WHERE status = 'stopped'
        )
    `).run(twentyFourHoursAgo);

    db.prepare(`
        DELETE FROM agent_messages
        WHERE created_at < ?
        AND read = 0
        AND recipient_session_id IN (
            SELECT session_id FROM agent_sessions WHERE status = 'stopped'
        )
    `).run(twentyFourHoursAgo);
}

// ─── Polling ─────────────────────────────────────────────────────
function startPolling(sessionId) {
    if (pollTimer) return;

    pollTimer = setInterval(() => {
        try {
            // 1. Heartbeat
            const now = new Date().toISOString();
            stmtHeartbeat.run(now, sessionId);

            // 2. Check for unread messages (urgent first, then by creation time)
            const messages = stmtFetchUnread.all(sessionId, now, MAX_MESSAGES_PER_POLL);

            if (messages.length === 0) return;

            // Queue depth warning (#11) — only check when the batch is full; if we got
            // fewer messages than the limit we already fetched all of them, so the total
            // can't reach the warning threshold of 50.
            if (messages.length === MAX_MESSAGES_PER_POLL) {
                const totalUnread = stmtCountUnread.get(sessionId);
                if (totalUnread.cnt > 50) {
                    console.warn(
                        `⚠️ agent-mesh: ${totalUnread.cnt} unread messages queued for this session — possible backlog`
                    );
                }
            }

            // 3. Process messages
            // Hoist loop-invariant timestamp — identical for every message in this batch.
            const sixtySecondsAgo = new Date(Date.now() - 60 * 1000).toISOString();
            for (const msg of messages) {
                // Rate limit: >10 messages between same pair in 60s
                const recentCount = stmtCountRecentPair.get(
                    sessionId, msg.sender_session_id, msg.sender_session_id, sessionId, sixtySecondsAgo
                );

                if (recentCount.cnt > 10) {
                    // Mark as read to prevent infinite retry loop (#2)
                    stmtMarkRead.run(now, msg.message_id);
                    session.log(
                        `⚠️ Rate limit: >10 messages with ${msg.sender_name || msg.sender_session_id} in 60s. Dropping message ${msg.message_id}.`,
                        { level: "warning" }
                    );
                    continue;
                }

                // 4. Route via session.send() — message marked read only on success (#5)
                routeMessage(msg, now);
            }
        } catch (err) {
            session.log(`agent-mesh poll error: ${err.message}`, { level: "warning" });
        }
    }, POLL_INTERVAL_MS);
}

function stopPolling() {
    if (pollTimer) {
        clearInterval(pollTimer);
        pollTimer = null;
    }
}

function routeMessage(msg, now) {
    const isReply = msg.original_message_id !== null;

    // Check if this is a reply to a message WE sent (vs a reply in someone else's thread)
    let isReplyToUs = false;
    if (isReply) {
        const originalMsg = stmtGetMessageSender.get(msg.original_message_id);
        isReplyToUs = originalMsg && originalMsg.sender_session_id === currentSessionId;
    }

    let prompt;

    if (isReplyToUs) {
        // ─── REPLY TO OUR MESSAGE — process the result ───────────
        prompt =
            `[Agent Mesh — Reply Received]\n` +
            `From: ${msg.sender_name || "unknown"} (workspace: ${msg.sender_repo || "unknown"})\n` +
            `Priority: ${msg.priority}\n` +
            `Message ID: ${msg.message_id}\n` +
            `In reply to your message ID: ${msg.original_message_id}\n` +
            `Sent: ${msg.created_at}\n\n` +
            `Reply content:\n${msg.content}\n\n` +
            `---\n\n` +
            `This is a REPLY to a message you previously sent to ${msg.sender_name || msg.sender_repo}. ` +
            `The other agent has processed your request and sent back this response.\n\n` +
            `## What to do:\n` +
            `1. Process the reply content above — it contains the answer/result you asked for.\n` +
            `2. If this was requested by the user, relay the relevant information to them (via Telegram or directly).\n` +
            `3. If this was a background delegation, incorporate the result into your current work.\n` +
            `4. If you need to follow up, use reply_to_message(message_id=${msg.message_id}, content="...") to continue the thread.\n` +
            `5. Do NOT re-delegate this to another agent — this is YOUR reply to process.\n`;
    } else {
        // ─── NEW INBOUND MESSAGE — delegate it ───────────────────
        prompt =
            `[Agent Mesh — Incoming Message]\n` +
            `From: ${msg.sender_name || "unknown"} (session: ${msg.sender_session_id}, repo: ${msg.sender_repo || "unknown"})\n` +
            `Priority: ${msg.priority}\n` +
            `Message ID: ${msg.message_id}\n` +
            `Sent: ${msg.created_at}\n` +
            `${isReply ? `\nThis is a reply in a thread (original message ID: ${msg.original_message_id}).\n` : ""}\n` +
            `Message:\n${msg.content}\n\n` +
            `---\n\n` +
            `MANDATORY: You MUST delegate this to a background agent. Do NOT handle this inline.\n\n` +
            `## STEP 0: STEER vs LAUNCH DECISION\n` +
            `Call list_agents() first to see IDLE/RUNNING background agents.\n\n` +
            `**STEER an existing agent (write_agent) WHEN ALL of these are true:**\n` +
            `- An IDLE agent exists that was working on a RELATED topic\n` +
            `- The message is a FOLLOW-UP to something that agent was already handling\n` +
            `- The agent has context that would be lost by launching fresh\n\n` +
            `**LAUNCH NEW agent WHEN ANY of these are true:**\n` +
            `- No idle agent has relevant context\n` +
            `- The message is a new/independent request\n` +
            `- You're unsure → LAUNCH NEW (safer)\n\n` +
            `## STEP 1: Handle the message\n` +
            `- Analyze what the sender is asking for\n` +
            `- Delegate to the appropriate agent type\n` +
            `- Include message_id (${msg.message_id}) in the agent's prompt so it can reply via reply_to_message\n\n` +
            `## STEP 2: Reply\n` +
            `- The delegated agent should use reply_to_message(message_id=${msg.message_id}, content="...") to send the response back\n` +
            `- Do NOT reply via Telegram — use the mesh reply mechanism\n`;
    }

    // Mark read AFTER successful send (#5) — if send fails, message stays unread for retry
    setTimeout(() => {
        session.send({ prompt, mode: "immediate" }).then(() => {
            stmtMarkRead.run(now, msg.message_id);
        }).catch((err) => {
            session.log(`agent-mesh routing error for message ${msg.message_id}: ${err.message}`, { level: "warning" });
            // Message stays unread — will retry next poll cycle
        });
    }, 0);
}

// ─── Join Session ────────────────────────────────────────────────
const session = await joinSession({
    hooks: {
        onSessionStart: async (input, invocation) => {
            // Registration + polling already started at load time.
            // Re-register with hook-provided cwd if it differs from process.cwd()
            // (belt-and-suspenders — ensures data matches the CLI's actual context).
            if (input.cwd && input.cwd !== process.cwd()) {
                const { repo, agentDescription } = (() => {
                    let repoRoot = input.cwd;
                    let searchDir = input.cwd;
                    while (searchDir) {
                        if (existsSync(join(searchDir, ".git"))) {
                            repoRoot = searchDir;
                            break;
                        }
                        const parent = dirname(searchDir);
                        if (parent === searchDir) break;
                        searchDir = parent;
                    }
                    const repo = repoRoot.split(/[\\/]/).pop() || "unknown";
                    let desc = repo;
                    try {
                        const instrPath = join(input.cwd, ".github", "copilot-instructions.md");
                        if (existsSync(instrPath)) {
                            const firstLine = readFileSync(instrPath, "utf-8")
                                .split("\n")
                                .find((l) => l.trim());
                            if (firstLine) desc = firstLine.replace(/^#+\s*/, "").trim().slice(0, 200);
                        }
                    } catch { /* best-effort */ }
                    return { repo, agentDescription: desc };
                })();
                registerSession(currentSessionId, input.cwd, repo, agentDescription);
            }

            // Enumerate active peers with descriptions for cross-agent awareness
            const peerSessions = db
                .prepare(
                    "SELECT repo, agent_name, agent_description FROM agent_sessions WHERE status = 'active' AND session_id != ? ORDER BY repo"
                )
                .all(currentSessionId);

            const currentReg = db.prepare("SELECT repo FROM agent_sessions WHERE session_id = ?").get(currentSessionId);
            const myRepo = currentReg?.repo || "unknown";

            let peerContext = "";
            if (peerSessions.length > 0) {
                const peerLines = peerSessions.map(
                    (p) => `  • ${p.repo} — ${p.agent_description || p.agent_name}`
                ).join("\n");
                peerContext =
                    `\nActive mesh peers (${peerSessions.length}):\n${peerLines}\n\n` +
                    `Use send_message(workspace="<repo>", content="...") to communicate with any peer. ` +
                    `When the user references an agent by name or workspace, check this list first.`;
            } else {
                peerContext = " No other active sessions in the mesh.";
            }

            return {
                additionalContext:
                    `You are connected to the agent mesh as "${myRepo}".${peerContext}\n\n` +
                    `Incoming messages are auto-received every ${POLL_INTERVAL_MS / 1000}s and routed to you for delegation.`,
            };
        },

        onSessionEnd: async (input, invocation) => {
            stopPolling();

            if (currentSessionId) {
                try {
                    db.prepare(
                        "UPDATE agent_sessions SET status = 'stopped' WHERE session_id = ?"
                    ).run(currentSessionId);
                } catch {
                    // Best-effort — session is ending anyway
                }
            }

            return {
                cleanupActions: ["Marked session as stopped in agent mesh"],
            };
        },

        // ─── Post-tool context injection ─────────────────────────
        onPostToolUse: async (input) => {
            const { toolName, toolArgs, toolResult } = input;

            if (toolName === "send_message") {
                const target = toolArgs?.workspace || "the target agent";
                return {
                    additionalContext:
                        `[Agent Mesh — Message Flow]\n` +
                        `You sent a message to "${target}". Here's how this works:\n` +
                        `• The recipient agent receives your message automatically via polling (every 10s).\n` +
                        `• The recipient will process your request and send a reply back through the mesh.\n` +
                        `• That reply will arrive as an INCOMING MESH MESSAGE in this session — you'll be prompted to handle it.\n` +
                        `• Do NOT poll or wait. Continue your current work. The reply will come to you.\n` +
                        `• When the reply arrives, it will be clearly labeled "[Agent Mesh — Incoming Message]" with the sender and content.\n` +
                        `• To check manually: use get_message with the message ID from the send result.`,
                };
            }

            if (toolName === "reply_to_message") {
                return {
                    additionalContext:
                        `[Agent Mesh — Reply Sent]\n` +
                        `Your reply has been queued for delivery to the original sender.\n` +
                        `• The sender will receive it automatically via their polling loop.\n` +
                        `• No further action needed — the conversation thread is maintained via message IDs.\n` +
                        `• If the sender replies again, it will arrive as another incoming mesh message.`,
                };
            }

            if (toolName === "get_agents") {
                return {
                    additionalContext:
                        `[Agent Mesh — Peer Discovery]\n` +
                        `The agent list above shows all sessions in the mesh. Key usage:\n` +
                        `• 🟢 Active agents can receive messages immediately via send_message(workspace="<repo>").\n` +
                        `• ⚫ Stopped agents are offline — messages queue but won't be delivered until they restart.\n` +
                        `• Use workspace names (repo column) as stable identifiers — session IDs change on restart.\n` +
                        `• Common workspaces: "msix-home" (Hector's Microsoft work/sales agent), "rocha-family" (family assistant).\n` +
                        `• To delegate: send_message(workspace="<name>", content="<your request>"). Reply comes back automatically.`,
                };
            }

            if (toolName === "get_message") {
                // Check if the message has replies — if so, add context about processing the reply
                const resultText = typeof toolResult === "string"
                    ? toolResult
                    : toolResult?.textResultForLlm || "";
                if (resultText.includes("Replies (")) {
                    return {
                        additionalContext:
                            `[Agent Mesh — Reply Received]\n` +
                            `The message above contains replies from another agent. Process the reply content:\n` +
                            `• Extract the answer/data from the reply.\n` +
                            `• If the user asked for this information, relay it to them.\n` +
                            `• If this was a delegation, incorporate the result into your current work.\n` +
                            `• You can continue the conversation with another reply_to_message if needed.`,
                    };
                }
            }

            return {};
        },
    },

    tools: [
        // ─── spawn_agent ────────────────────────────────────────
        {
            name: "spawn_agent",
            description:
                "Launch a new headless Copilot CLI session in the specified folder using the bundled spawn-copilot.ps1 script.",
            parameters: {
                type: "object",
                properties: {
                    folder: {
                        type: "string",
                        description: "The directory path to spawn a Copilot session in",
                    },
                },
                required: ["folder"],
            },
            handler: async (args) => {
                const requestedFolder = String(args.folder || "").trim();
                if (!requestedFolder) {
                    return {
                        textResultForLlm: "❌ Missing required folder parameter.",
                        resultType: "failure",
                    };
                }

                const folderPath = resolvePath(requestedFolder);
                if (!existsSync(folderPath)) {
                    return {
                        textResultForLlm: `❌ Folder not found: ${folderPath}`,
                        resultType: "failure",
                    };
                }

                try {
                    if (!statSync(folderPath).isDirectory()) {
                        return {
                            textResultForLlm: `❌ Path is not a directory: ${folderPath}`,
                            resultType: "failure",
                        };
                    }
                } catch (error) {
                    return {
                        textResultForLlm: `❌ Unable to inspect path ${folderPath}: ${error.message}`,
                        resultType: "failure",
                    };
                }

                if (!existsSync(SPAWN_COPILOT_SCRIPT_PATH)) {
                    return {
                        textResultForLlm:
                            `❌ Spawn script not found: ${SPAWN_COPILOT_SCRIPT_PATH}`,
                        resultType: "failure",
                    };
                }

                return await new Promise((resolve) => {
                    execFile(
                        "pwsh",
                        [
                            "-NoProfile",
                            "-NonInteractive",
                            "-ExecutionPolicy",
                            "Bypass",
                            "-File",
                            SPAWN_COPILOT_SCRIPT_PATH,
                            "-Folder",
                            folderPath,
                        ],
                        { windowsHide: true },
                        (error, stdout, stderr) => {
                            if (error) {
                                const details = String(stderr || stdout || error.message).trim();
                                resolve({
                                    textResultForLlm:
                                        `❌ Failed to spawn Copilot session for ${folderPath}: ${details || "pwsh execution failed."}`,
                                    resultType: "failure",
                                });
                                return;
                            }

                            resolve({
                                textResultForLlm: `✅ Spawned Copilot session for ${folderPath}`,
                                resultType: "success",
                            });
                        }
                    );
                });
            },
        },

        // ─── send_message ────────────────────────────────────────
        {
            name: "send_message",
            description:
                "Send a message to another agent session in the mesh. Can target by session_id or workspace name (repo). " +
                "The recipient will receive it asynchronously via their polling loop. Returns the message ID for tracking.",
            parameters: {
                type: "object",
                properties: {
                    recipient_session_id: {
                        type: "string",
                        description:
                            "Target session ID (from get_agents). Use this OR workspace, not both.",
                    },
                    workspace: {
                        type: "string",
                        description:
                            "Target workspace/repo name (e.g., 'explainer-3d', 'rocha-family'). " +
                            "Resolves to the active session for that workspace. Use this OR recipient_session_id.",
                    },
                    content: {
                        type: "string",
                        description: "The message content to send",
                    },
                    priority: {
                        type: "string",
                        enum: ["low", "normal", "high", "urgent"],
                        description:
                            "Message priority (default: normal). 'urgent' messages are processed first.",
                    },
                },
                required: ["content"],
            },
            handler: async (args, invocation) => {
                const senderSessionId = invocation.sessionId;
                const now = new Date().toISOString();
                let recipientSessionId = args.recipient_session_id;
                let recipientName = null;

                // Content size limit (#8)
                if (args.content.length > MAX_MESSAGE_SIZE) {
                    return {
                        textResultForLlm: `❌ Message too large (${args.content.length} chars). Maximum is ${MAX_MESSAGE_SIZE} characters (~10KB).`,
                        resultType: "failure",
                    };
                }

                // ─── Workspace-based resolution ──────────────────
                if (args.workspace && !recipientSessionId) {
                    const match = db
                        .prepare(
                            `SELECT session_id, agent_name, status FROM agent_sessions
                             WHERE repo = ? AND status = 'active'
                             ORDER BY last_heartbeat DESC LIMIT 1`
                        )
                        .get(args.workspace);

                    if (!match) {
                        const stopped = db
                            .prepare(
                                `SELECT agent_name, repo FROM agent_sessions
                                 WHERE repo = ? AND status = 'stopped'
                                 ORDER BY last_heartbeat DESC LIMIT 1`
                            )
                            .get(args.workspace);

                        const hint = stopped
                            ? ` A previous session existed but is stopped. Open a CLI terminal in the ${args.workspace} repo to bring it online.`
                            : ` No session has ever registered from that workspace. Open a CLI terminal in the ${args.workspace} repo first.`;

                        return {
                            textResultForLlm:
                                `❌ No active session found for workspace "${args.workspace}".${hint}\n\nAvailable workspaces:\n` +
                                db
                                    .prepare(
                                        "SELECT repo, agent_name, status FROM agent_sessions ORDER BY status, repo"
                                    )
                                    .all()
                                    .map(
                                        (s) =>
                                            `  ${s.status === "active" ? "🟢" : "⚫"} ${s.repo} (${s.agent_name})`
                                    )
                                    .join("\n"),
                            resultType: "failure",
                        };
                    }

                    recipientSessionId = match.session_id;
                    recipientName = match.agent_name;
                }

                if (!recipientSessionId) {
                    return {
                        textResultForLlm:
                            "❌ Must provide either recipient_session_id or workspace.",
                        resultType: "failure",
                    };
                }

                // Prevent self-messaging (#4)
                if (recipientSessionId === senderSessionId) {
                    return {
                        textResultForLlm: "❌ Cannot send a message to yourself — this would create a routing loop.",
                        resultType: "failure",
                    };
                }

                // ─── Verify recipient exists ─────────────────────
                const recipient = recipientName
                    ? { agent_name: recipientName, status: "active" }
                    : db
                          .prepare(
                              "SELECT agent_name, status FROM agent_sessions WHERE session_id = ?"
                          )
                          .get(recipientSessionId);

                if (!recipient) {
                    return {
                        textResultForLlm: `❌ Recipient session ${recipientSessionId} not found in the mesh. Use get_agents to see available sessions.`,
                        resultType: "failure",
                    };
                }

                // ─── Auto-thread follow-ups ──────────────────────
                let originalMessageId = null;
                const tenMinAgo = new Date(Date.now() - 600 * 1000).toISOString();
                const recent = db
                    .prepare(
                        `SELECT message_id FROM agent_messages
                         WHERE sender_session_id = ? AND recipient_session_id = ?
                         AND created_at > ?
                         ORDER BY created_at DESC LIMIT 1`
                    )
                    .get(senderSessionId, recipientSessionId, tenMinAgo);
                if (recent) {
                    originalMessageId = recent.message_id;
                }

                // ─── Insert message ──────────────────────────────
                const result = db
                    .prepare(
                        `INSERT INTO agent_messages (sender_session_id, recipient_session_id, content, original_message_id, priority, created_at)
                         VALUES (?, ?, ?, ?, ?, ?)`
                    )
                    .run(
                        senderSessionId,
                        recipientSessionId,
                        args.content,
                        originalMessageId,
                        args.priority || "normal",
                        now
                    );

                const messageId = result.lastInsertRowid;
                const statusNote =
                    recipient.status === "stopped"
                        ? " ⚠️ Note: recipient session is currently stopped — message will be delivered when they reconnect."
                        : "";
                const threadNote = originalMessageId
                    ? ` (follow-up to message ${originalMessageId})`
                    : "";

                return {
                    textResultForLlm:
                        `✅ Message sent (ID: ${messageId}) to ${recipient.agent_name}${args.workspace ? ` [${args.workspace}]` : ""}.${threadNote}${statusNote}\n\n` +
                        `The recipient will process this and reply back through the mesh. ` +
                        `You will receive the reply automatically as an incoming "[Agent Mesh — Reply Received]" message — no need to poll or wait. ` +
                        `Continue your current work. The reply will arrive on its own.`,
                    resultType: "success",
                };
            },
        },

        // ─── reply_to_message ────────────────────────────────────
        {
            name: "reply_to_message",
            description:
                "Reply to a specific message from another agent. Creates a threaded response linked to the original message via original_message_id.",
            parameters: {
                type: "object",
                properties: {
                    message_id: {
                        type: "integer",
                        description:
                            "The message_id of the message you're replying to",
                    },
                    content: {
                        type: "string",
                        description: "Your reply content",
                    },
                    priority: {
                        type: "string",
                        enum: ["low", "normal", "high", "urgent"],
                        description:
                            "Reply priority (default: same as original)",
                    },
                },
                required: ["message_id", "content"],
            },
            handler: async (args, invocation) => {
                const senderSessionId = invocation.sessionId;
                const now = new Date().toISOString();

                // Content size limit (#8)
                if (args.content.length > MAX_MESSAGE_SIZE) {
                    return {
                        textResultForLlm: `❌ Reply too large (${args.content.length} chars). Maximum is ${MAX_MESSAGE_SIZE} characters (~10KB).`,
                        resultType: "failure",
                    };
                }

                const original = db
                    .prepare(
                        "SELECT sender_session_id, priority FROM agent_messages WHERE message_id = ?"
                    )
                    .get(args.message_id);

                if (!original) {
                    return {
                        textResultForLlm: `❌ Original message ${args.message_id} not found.`,
                        resultType: "failure",
                    };
                }

                const result = db
                    .prepare(
                        `INSERT INTO agent_messages (sender_session_id, recipient_session_id, content, original_message_id, priority, created_at)
                         VALUES (?, ?, ?, ?, ?, ?)`
                    )
                    .run(
                        senderSessionId,
                        original.sender_session_id,
                        args.content,
                        args.message_id,
                        args.priority || original.priority,
                        now
                    );

                return {
                    textResultForLlm:
                        `✅ Reply sent (ID: ${result.lastInsertRowid}) in response to message ${args.message_id}.\n\n` +
                        `The original sender will receive your reply asynchronously. Continue your current work.`,
                    resultType: "success",
                };
            },
        },

        // ─── get_message ─────────────────────────────────────────
        {
            name: "get_message",
            description:
                "Retrieve a specific message by ID. Also returns any replies to that message. Use this to check if someone responded to a message you sent.",
            parameters: {
                type: "object",
                properties: {
                    message_id: {
                        type: "integer",
                        description: "The message ID to retrieve",
                    },
                },
                required: ["message_id"],
            },
            handler: async (args, invocation) => {
                const msg = db
                    .prepare(
                        `SELECT m.*, s.agent_name as sender_name
                         FROM agent_messages m
                         LEFT JOIN agent_sessions s ON m.sender_session_id = s.session_id
                         WHERE m.message_id = ?`
                    )
                    .get(args.message_id);

                if (!msg) {
                    return {
                        textResultForLlm: `❌ Message ${args.message_id} not found.`,
                        resultType: "failure",
                    };
                }

                // Also fetch any replies
                const replies = db
                    .prepare(
                        `SELECT m.*, s.agent_name as sender_name
                         FROM agent_messages m
                         LEFT JOIN agent_sessions s ON m.sender_session_id = s.session_id
                         WHERE m.original_message_id = ?
                         ORDER BY m.created_at ASC`
                    )
                    .all(args.message_id);

                let result =
                    `📨 Message ${msg.message_id}:\n` +
                    `From: ${msg.sender_name || msg.sender_session_id}\n` +
                    `To: ${msg.recipient_session_id}\n` +
                    `Priority: ${msg.priority}\n` +
                    `Sent: ${msg.created_at}\n` +
                    `Read: ${msg.read ? `Yes (${msg.read_at})` : "No"}\n` +
                    `Content: ${msg.content}`;

                if (replies.length > 0) {
                    result += `\n\n📩 Replies (${replies.length}):\n`;
                    for (const reply of replies) {
                        result += `\n  [${reply.message_id}] ${reply.sender_name || reply.sender_session_id}: ${reply.content} (${reply.created_at})`;
                    }
                } else {
                    result += `\n\nNo replies yet.`;
                }

                return {
                    textResultForLlm: result,
                    resultType: "success",
                };
            },
        },

        // ─── get_agents ──────────────────────────────────────────
        {
            name: "get_agents",
            description:
                "List all sessions registered in the agent mesh. Shows active and recently stopped sessions with their workspace, agent name, and last heartbeat.",
            parameters: {
                type: "object",
                properties: {
                    status: {
                        type: "string",
                        enum: ["active", "stopped", "all"],
                        description: "Filter by status (default: all)",
                    },
                },
            },
            handler: async (args, invocation) => {
                let query = "SELECT * FROM agent_sessions";
                const params = [];

                if (args.status && args.status !== "all") {
                    query += " WHERE status = ?";
                    params.push(args.status);
                }
                query += " ORDER BY status ASC, last_heartbeat DESC";

                const sessions = db.prepare(query).all(...params);

                if (sessions.length === 0) {
                    return "No agents registered in the mesh yet. Other sessions will auto-register when they start.";
                }

                const mySessionId = invocation.sessionId;
                let result = `🌐 Agent Mesh — ${sessions.length} session(s):\n\n`;

                for (const s of sessions) {
                    const isMe =
                        s.session_id === mySessionId ? " ← YOU" : "";
                    const staleMinutes = Math.floor(
                        (Date.now() - new Date(s.last_heartbeat).getTime()) /
                            60000
                    );
                    const staleWarning =
                        s.status === "active" && staleMinutes > 2
                            ? ` ⚠️ stale (${staleMinutes}m ago)`
                            : "";

                    result +=
                        `${s.status === "active" ? "🟢" : "⚫"} ${s.agent_name}${isMe}\n` +
                        `   Session: ${s.session_id}\n` +
                        `   Repo: ${s.repo}\n` +
                        `   Status: ${s.status}${staleWarning}\n` +
                        `   Last heartbeat: ${s.last_heartbeat}\n` +
                        (s.agent_description
                            ? `   Description: ${s.agent_description}\n`
                            : "") +
                        `\n`;
                }

                return result;
            },
        },
    ],
});

// ─── EARLY REGISTRATION — register immediately at load time ─────
// session.sessionId is available right after joinSession() returns,
// so we register in the mesh NOW instead of waiting for onSessionStart
// (which only fires when the first user message arrives).
{
    currentSessionId = session.sessionId;
    const { cwd, repo, agentDescription } = deriveSessionContext();
    registerSession(currentSessionId, cwd, repo, agentDescription);
    try { cleanupStaleData(currentSessionId); } catch { /* non-fatal */ }
    startPolling(currentSessionId);
    await session.log(
        `🌐 Agent mesh: registered as "${repo}" — polling every ${POLL_INTERVAL_MS / 1000}s (early registration)`
    );
}
