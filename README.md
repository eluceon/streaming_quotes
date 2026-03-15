# Streaming Quotes

A stock-quote streaming system consisting of two binaries:

- **`server`** — generates synthetic stock quotes and streams them over UDP to connected clients.
- **`client`** — subscribes to a filtered set of tickers and prints arriving quotes to stdout.

## Architecture

```
Client ──── TCP STREAM command ────► Server
Client ◄─── UDP JSON quotes ─────── Server
Client ──── UDP PING (every 2s) ──► Server
```

Communication uses two transports:

| Channel | Purpose |
|---------|---------|
| TCP | One-time `STREAM` command from client → server |
| UDP | Quote packets from server → client; `PING` from client → server |

The server stops streaming to a client if no `PING` is received within **5 seconds** (keep-alive timeout).

## Building

```sh
cargo build --release
```

## Running

### 1. Start the server

```sh
RUST_LOG=info cargo run --bin server -- \
    --tcp-port 7777 \
    --udp-port 7778 \
    --tickers-file tickers.txt
```

### 2. Start the client (in another terminal)

```sh
RUST_LOG=info cargo run --bin client -- \
    --server-addr 127.0.0.1:7777 \
    --udp-port 34254 \
    --tickers-file tickers.txt
```

The `tickers-file` passed to the client controls which symbols are streamed.
Example `tickers.txt`:

```
AAPL
GOOGL
TSLA
```

Stop either process with **Ctrl+C**.

## CLI reference

### server

| Flag | Default | Description |
|------|---------|-------------|
| `--tcp-port` | `7777` | TCP port for client connections |
| `--udp-port` | `7778` | UDP port for outgoing quotes and incoming pings |
| `--tickers-file` | `tickers.txt` | File with symbols to generate quotes for |

### client

| Flag | Default | Description |
|------|---------|-------------|
| `--server-addr` | `127.0.0.1:7777` | TCP address of the server |
| `--udp-port` | `34254` | Local UDP port to receive quotes on |
| `--tickers-file` | `tickers.txt` | File with symbols to subscribe to |

## Protocol

### STREAM command (TCP, client → server)

```
STREAM udp://<client-ip>:<client-udp-port> <TICKER1,TICKER2,...>\n
```

**Server response on success:**

```
OK <server-udp-port>\n
```

**Server response on error:**

```
ERR <human-readable message>\n
```

### Quote packet (UDP, server → client)

JSON-encoded [`StockQuote`]:

```json
{"ticker":"AAPL","price":151.23,"volume":3142,"timestamp":1710500000000}
```

### Keep-alive ping (UDP, client → server)

```
PING
```

Sent every **2 seconds**. The server closes the stream after **5 seconds** without a ping.
