# matrix_bot

A Rust Matrix bot that monitors a child process, reports crashes to a Matrix room, and accepts control commands from chat.

## What It Does

- Starts and monitors a configured child process.
- Keeps tail buffers of child `stdout` / `stderr`.
- On crash:
  - posts a message to a predefined Matrix room,
  - includes exit status and recent logs,
  - automatically restarts the process.
- Includes tails from additional configured log files.
- Handles verification flows in listen mode (auto-accept + auto-confirm SAS for headless operation).

## Commands

Commands are handled in the configured room (`matrix.room_id`):

- `!status` - report process status and pid
- `!logs` - show last lines from child stdout/stderr + extra logs
- `!stop` - kill child process and stop auto-restart
- `!restart` - restart child process and resume monitoring
- any other `!...` command - reply with supported command list

## Configuration

The bot is configured via TOML file (`--config`, default `./monitor.toml`).

See example: `monitor.example.toml`.

### `matrix` section

- `homeserver_url` (string)
- `user_id` (string, Matrix user id)
- `device_id` (string)
- `access_token` (string)
- `room_id` (string, room to post alerts and accept commands)
- `store_path` (string, optional, default `./matrix_store`)
- `store_passphrase` (string, optional)

### `monitor` section

- `program` (string)
- `args` (array of string, optional)
- `working_dir` (string, optional)
- `env` (table of string->string, optional)
- `extra_logs` (array of file paths, optional)
- `tail_lines` (int, optional, default `10`)
- `restart_delay_secs` (int, optional, default `2`)
- `command_prefix` (string, optional, default `!`)
- `allowed_senders` (array of Matrix user IDs, optional)

## Run

```bash
cp monitor.example.toml monitor.toml
# edit monitor.toml

cargo run -- --config ./monitor.toml
```

Or with env var:

```bash
MATRIX_MONITOR_CONFIG=./monitor.toml cargo run
```

## Notes

- For encrypted rooms, keep `store_path` persistent and keep the same `device_id`.
- Crash reports contain tail snapshots; very large extra log files are read in full before tail extraction in this implementation.
