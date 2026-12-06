# AI step: Claude + the MongoDB MCP server (checked against the database)

Claude Desktop talks to the `nyc_rideshare` database through MongoDB's official MCP server
(`mongodb-mcp-server`, run with `--readOnly`). Claude writes and runs its own MongoDB queries from a
plain-English question; `mcp/ai_check.py` computes the correct answers straight from MongoDB, and
`mcp/ai_check.md` records whether Claude got each one right.

## Setup (on your laptop, about 10 minutes)

1. **Node.js 20 or newer**: install the LTS version from nodejs.org (check with `node -v`).
2. **A read-only Atlas user** (so the AI can never change data):
   Atlas > Database Access > Add New Database User > password auth, user `claude_reader`,
   Built-in Role **Only read any database** > Add User.
3. **Allow your laptop's IP**: Atlas > Network Access > Add IP Address > Add Current IP Address.
4. **Connection string** for that user: Atlas > Cluster0 > Connect > Drivers > copy the `mongodb+srv://` string
   and put the `claude_reader` password in place of `<db_password>`.
5. **Claude Desktop config**: Claude Desktop > Settings > Developer > Edit Config. Paste the contents of
   `claude_desktop_config.example.json` and replace the placeholder with the string from step 4.
   This file lives only on your laptop; it is not part of the repo (`.gitignore` blocks it).
6. Quit and reopen Claude Desktop. The MongoDB tools should appear under the tools (hammer/plug) icon.

## Check the AI

1. In Cloud Shell, `bash setup/30_mongo.sh` already wrote the answer key `mcp/ai_check_key.md`
   (or run `python3 mcp/ai_check.py`).
2. In Claude Desktop, start a new chat and ask the five questions from `ai_check_key.md`, one at a time.
   Let Claude call the MongoDB tools (approve them when asked).
3. Record Claude’s answers and whether each is right in `mcp/ai_check.md` (the filled-in record). Where Claude is wrong, write one line on why
   (for example: it compared 2025 with 2024 without removing the normal yearly drift, or averaged
   monthly averages instead of dividing sums).
4. For the video, record one question live (question 1 is the best: it is the third, independent
   answer to "ask it twice").

When the course is over, delete the `claude_reader` user in Atlas.
