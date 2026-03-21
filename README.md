# Kafka-look

A powerful TUI for browsing and producing Kafka messages.

[![PyPI version](https://badge.fury.io/py/kafka-look.svg)](https://badge.fury.io/py/kafka-look)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

## Features

- **Browse Topics** - Explore Kafka topics and partitions with a tree view
- **Read Messages** - Consume historical messages or stream live in real-time
- **Filter** - Filter messages by key or value content
- **Produce** - Publish JSON messages to any topic with the built-in editor
- **Inspect** - View detailed message metadata including headers, timestamps, and offsets

<img width="1274" height="958" alt="image" src="https://github.com/user-attachments/assets/9d4bd87e-80d1-4bc0-8538-4f7594cc6032" />


## Quickstart

### Installation

```bash
pip install kafka-look
```

### Run

```bash
kafka-look
```

### Connect to Kafka

1. Ensure Kafka is running at `localhost:9092`
2. Click **Connect**
3. Expand topics to view partitions
4. Select a partition and click **Fetch Messages**

## Configuration

Create `~/.config/kafka-look/config.toml`:

```toml
[kafka]
bootstrap_servers = "localhost:9092"
security_protocol = "PLAINTEXT"  # PLAINTEXT, SASL_PLAINTEXT, SASL_SSL, SSL
sasl_mechanism = "PLAIN"
sasl_username = "user"
sasl_password = "pass"
ssl_ca_location = "/path/to/ca.pem"
group_id = "kafka-look"
auto_offset_reset = "earliest"  # earliest or latest
```

## Usage

### Browse Messages

```
1. Connect to Kafka broker
2. Select a topic → partition from the tree
3. Click "Fetch Messages" to load historical messages
4. Use "Start Live" to stream new messages in real-time
```

### Produce Messages

```
1. Enter topic name (or use existing selection)
2. Optionally set partition and key
3. Enter JSON payload in the editor
4. Click "Produce" to send
```

### Filter Messages

Enter text in the **Filter by key** or **Filter by value** fields to narrow down messages.

## Keyboard Shortcuts

| Key | Action |
|-----|--------|
| `↑` `↓` | Navigate message list |
| `Enter` | View message details |
| `Ctrl+C` | Quit |

## Development

```bash
# Clone repository
git clone https://github.com/yourusername/kafka-look.git
cd kafka-look

# Install dependencies
pip install -e ".[dev]"

# Run
python -m kafka-look

# Lint
ruff check src/

# Test
pytest
```

## Requirements

- Python 3.9+
- Kafka broker (0.10.0+)
- Terminal with ANSI color support

## License

MIT
