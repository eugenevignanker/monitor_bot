# matrix_bot

A Rust library and CLI tool for operating a Matrix bot user.

The tool authenticates with a personal access token, uses a persistent encrypted-capable crypto store, can send and receive room messages, auto-joins invites, and supports local verification of user devices for encrypted rooms.

## Features

- Token-based auth (`access_token` + `user_id` + `device_id`)
- Persistent Matrix state/crypto store (SQLite)
- E2EE support via `matrix-rust-sdk`
- Send text messages to rooms
- Listen for incoming room text messages
- Auto-join invited rooms while listening
- Verify all known devices for a user (local trust)

## Build

```bash
cargo build
```

## CLI Usage

```bash
cargo run -- \
  --homeserver-url <HOMESERVER_URL> \
  --user-id <USER_ID> \
  --device-id <DEVICE_ID> \
  --access-token <ACCESS_TOKEN> \
  [--store-path <STORE_PATH>] \
  [--store-passphrase <STORE_PASSPHRASE>] \
  <COMMAND>
```

### Global Options

- `--homeserver-url <HOMESERVER_URL>`
  - Matrix homeserver URL (example: `https://matrix.example.com`)
  - Env: `MATRIX_HOMESERVER`
- `--user-id <USER_ID>`
  - Bot user ID (example: `@bot:example.com`)
  - Env: `MATRIX_USER_ID`
- `--device-id <DEVICE_ID>`
  - Device ID used by this bot session
  - Env: `MATRIX_DEVICE_ID`
- `--access-token <ACCESS_TOKEN>`
  - Personal access token for the bot user
  - Env: `MATRIX_ACCESS_TOKEN`
- `--store-path <STORE_PATH>`
  - Path to persistent store directory
  - Default: `./matrix_store`
  - Env: `MATRIX_STORE_PATH`
- `--store-passphrase <STORE_PASSPHRASE>`
  - Optional passphrase for store encryption
  - Env: `MATRIX_STORE_PASSPHRASE`

### Commands

- `send --room-id <ROOM_ID> --message <MESSAGE>`
  - Send a plain text message to a room.

- `listen`
  - Start sync loop and print incoming text messages.
  - Auto-joins invited rooms addressed to the bot user.

- `verify-sessions [--user-id <USER_ID>]`
  - Mark all known devices for a user as locally trusted.
  - If `--user-id` is omitted, uses the logged-in bot user.

## Examples

Set environment once:

```bash
export MATRIX_HOMESERVER="https://matrix.example.com"
export MATRIX_USER_ID="@bot:example.com"
export MATRIX_DEVICE_ID="BOTDEVICE01"
export MATRIX_ACCESS_TOKEN="YOUR_ACCESS_TOKEN"
export MATRIX_STORE_PATH="./matrix_store"
export MATRIX_STORE_PASSPHRASE="optional-passphrase"
```

Listen for messages:

```bash
cargo run -- listen
```

Send message:

```bash
cargo run -- send --room-id '!abcdef:example.com' --message 'hello from rust bot'
```

Verify bot devices:

```bash
cargo run -- verify-sessions
```

Verify another user devices:

```bash
cargo run -- verify-sessions --user-id '@alice:example.com'
```

## Library API

The reusable API is in `src/lib.rs` (`MatrixBot`, `BotConfig`).

Core methods:

- `MatrixBot::login_with_access_token(...)`
- `MatrixBot::send_text_message(...)`
- `MatrixBot::run_sync_loop(...)`
- `MatrixBot::verify_all_devices_for_user(...)`

## Notes

- For encrypted rooms, trust decisions affect whether messages can be considered verified.
- `verify-sessions` in this tool sets local trust; full cross-signing UX can be added later.

