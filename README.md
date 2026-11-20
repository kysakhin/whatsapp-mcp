# whatsapp-mcp

A read-only WhatsApp MCP server for Claude, written in Go on top of [whatsmeow](https://github.com/tulir/whatsmeow).

## How history works

WhatsApp is end-to-end encrypted, so its servers don't store your chats. Only your phone has them. This server signs in as a **linked device**, the same way WhatsApp Web or WhatsApp Desktop does. It gets history in two ways:

1. **When you link it:** your phone sends a full history sync. The server asks for the most history the phone allows, and all of it is saved to a local SQLite cache, including each original message (needed for attachments, replies, mentions and polls).
2. **On demand:** `load_older_messages` asks the phone for older messages in a chat, 50 at a time, going back from the oldest cached message. The phone has to be online.

New messages are added to the cache whenever the server is connected. When it reconnects, WhatsApp sends whatever it missed.

## Setup

```bash
go build -o bin/whatsapp-mcp .
./bin/whatsapp-mcp login
```

Scan the QR code from **WhatsApp → Settings → Linked devices → Link a device**, then leave `login` running while history comes in. It stops on its own after 3 minutes with nothing new.

You can run `login` while Claude is open. The running MCP server steps aside for it and reconnects once `login` finishes.

- `login` (already linked): connects and catches up on anything new.
- `login --relink`: unlinks this device and links again, so the phone sends full history once more. Cached messages are kept, and missing details are filled in. Use it once after upgrading from v0.1, whose cache didn't save attachments, replies or mentions.

### Claude Desktop

Add this to `~/Library/Application Support/Claude/claude_desktop_config.json`, then quit Claude Desktop with ⌘Q and reopen it:

```json
{
  "mcpServers": {
    "whatsapp": {
      "command": "/Users/akhin/cooking/whatsapp-mcp/bin/whatsapp-mcp",
      "args": ["serve"]
    }
  }
}
```

### Claude Code

```bash
claude mcp add --scope user whatsapp -- /Users/akhin/cooking/whatsapp-mcp/bin/whatsapp-mcp serve
```

You can run several servers at once (for example, two Claude windows). The first one holds the WhatsApp connection. The others serve from the shared cache and take over if the first one quits. `load_older_messages` and asking the phone to re-upload an expired attachment only work in the process that holds the connection. The others can still download attachments that haven't expired.

After rebuilding the binary, restart Claude so it runs the new version.

## Tools

| Tool | What it does |
|---|---|
| `get_recent_messages` | Catch up across many chats (or all) since a time, grouped by chat. `mentions_me` keeps only @-mentions of you and replies to your messages |
| `get_messages` | Messages in one chat (by JID, phone number or name), with `before` and `after` for paging |
| `search_messages` | Text search, including attachment file names and captions |
| `get_attachment` | Download and read an attachment by message ID (see below) |
| `list_chats` | Chats, most recently active first |
| `search_contacts` | Find contacts and groups by name or number |
| `load_older_messages` | Ask the phone for older history in a chat |
| `get_status` | Whether it's linked and connected, how much is cached, and how much has full details |

Messages are shown like this:

```
[2026-11-17 15:30 · 3EB0C767D26A1B4B2F] Ravi: Team 2 ready? @me  ‹mentions you›
    ↪ replying to Prof. Rao [3EB0AA12]: "Presentation order for Monday…"
[2026-11-17 15:42 · 3EB0D1...] Ravi: [poll] Lab on Saturday? [Yes / No]
    votes (14 people): Yes — 9 (…); No — 5 (…)
```

### Attachments

`get_attachment` downloads the file, keeps a copy in `~/.whatsapp-mcp/media/`, and returns:

| File | What Claude gets |
|---|---|
| Photos, stickers (JPEG/PNG/WebP/GIF; HEIC is converted) | The image itself, so text in posted notices can be read |
| PDF | The text, page by page. A scanned PDF with no text layer comes back as an image of page 1 |
| Excel (.xlsx) | Each sheet as tab-separated rows |
| Word (.docx), PowerPoint (.pptx) | The text |
| Text, CSV, JSON | As-is |
| Audio, video, other | File info and the saved path only |

WhatsApp's servers only keep files for a while (in practice, a few weeks). If one has expired, the server asks your phone to upload it again. That only works if the file is still on the phone, and for some older files the phone encrypts the new upload with a key a linked device never receives, so those can't be read here.

Nothing in this server can send messages.

## Data

Everything is stored in `~/.whatsapp-mcp/` (change it with `--data-dir` or `WHATSAPP_MCP_DATA`):

- `session.db`: whatsmeow's login keys. Treat it like a password.
- `messages.db`: the message cache.
- `media/`: downloaded attachments.

`./bin/whatsapp-mcp status` shows what's cached. To unlink, remove the device on your phone and delete the folder.

## Limitations

- Voice notes and videos aren't transcribed.
- For scanned PDFs, only page 1 is shown as an image. Old `.xls` and `.doc` formats aren't read.
- How far back history goes depends on your phone. If something was deleted there or never synced to it, it can't be recovered.
- whatsmeow is unofficial. Using it read-only is low risk, but it isn't endorsed by WhatsApp.
