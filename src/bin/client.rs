use std::{
    io::{BufRead, BufReader, Write},
    net::{SocketAddr, TcpStream, UdpSocket},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};

use anyhow::{Context, Result};
use clap::Parser;
use log::{debug, error, info, warn};
use streaming_quotes::{
    DEFAULT_TCP_PORT, PING_MSG, RECV_TIMEOUT_MS, StockQuote, bind_udp, load_tickers,
};

const DEFAULT_CLIENT_UDP_PORT: u16 = 34254;
const PING_INTERVAL_SECS: u64 = 2;
const UDP_BUF_SIZE: usize = 4096;
const CLIENT_UDP_TIMEOUT_MS: u64 = 500;

#[derive(Parser)]
#[command(name = "client", about = "Stock quote streaming client")]
struct Args {
    #[arg(long, default_value_t = SocketAddr::from(([127, 0, 0, 1], DEFAULT_TCP_PORT)))]
    server_addr: SocketAddr,

    #[arg(long, default_value_t = DEFAULT_CLIENT_UDP_PORT)]
    udp_port: u16,

    #[arg(long, default_value = "tickers.txt")]
    tickers_file: String,
}

fn main() -> Result<()> {
    env_logger::init();

    let args = Args::parse();

    let tickers = load_tickers(&args.tickers_file)?;
    info!("Subscribing to {} tickers: {:?}", tickers.len(), tickers);

    let tcp_stream = TcpStream::connect(args.server_addr)
        .with_context(|| format!("Cannot connect to server at '{}'", args.server_addr))?;
    info!("Connected to server at {}", args.server_addr);

    let local_ip = tcp_stream.local_addr()?.ip();
    let local_udp_addr = format!("{}:{}", local_ip, args.udp_port);

    let udp_socket = {
        let sock = bind_udp(args.udp_port)
            .with_context(|| format!("Cannot bind UDP port {}", args.udp_port))?;
        // Short read timeout so the main loop can check the shutdown flag.
        sock.set_read_timeout(Some(Duration::from_millis(CLIENT_UDP_TIMEOUT_MS)))?;
        sock
    };
    info!("UDP socket bound to 0.0.0.0:{}", args.udp_port);

    let command = format!("STREAM udp://{} {}\n", local_udp_addr, tickers.join(","));
    {
        let mut writer = tcp_stream.try_clone()?;
        writer.write_all(command.as_bytes())?;
    }
    info!("Sent: {}", command.trim());

    let mut response = String::new();
    BufReader::new(tcp_stream.try_clone()?).read_line(&mut response)?;
    let response = response.trim();
    info!("Server response: {}", response);

    let server_udp_port: u16 = if let Some(rest) = response.strip_prefix("OK") {
        rest.trim()
            .parse()
            .with_context(|| format!("Unexpected server response: '{}'", response))?
    } else {
        anyhow::bail!("Server rejected the STREAM command: {}", response);
    };

    let server_udp_addr = SocketAddr::new(args.server_addr.ip(), server_udp_port);
    info!("Will send pings to {}", server_udp_addr);

    let shutdown = Arc::new(AtomicBool::new(false));

    {
        let flag = Arc::clone(&shutdown);
        ctrlc::set_handler(move || {
            info!("Shutdown signal received");
            flag.store(true, Ordering::Release);
        })?;
    }

    {
        let ping_socket = udp_socket.try_clone()?;
        let flag = Arc::clone(&shutdown);
        thread::Builder::new()
            .name("ping".to_string())
            .spawn(move || run_ping_sender(ping_socket, server_udp_addr, flag))?;
    }

    let mut buf = [0u8; UDP_BUF_SIZE];
    info!("Receiving quotes — press Ctrl+C to stop\n");

    while !shutdown.load(Ordering::Acquire) {
        match udp_socket.recv_from(&mut buf) {
            Ok((len, _src)) => match serde_json::from_slice::<StockQuote>(&buf[..len]) {
                Ok(quote) => print_quote(&quote),
                Err(e) => warn!("Failed to parse quote: {}", e),
            },
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(e) => {
                error!("UDP recv error: {}", e);
                break;
            }
        }
    }

    info!("Client shut down");
    Ok(())
}

fn run_ping_sender(socket: UdpSocket, server_addr: SocketAddr, shutdown: Arc<AtomicBool>) {
    let check_interval = Duration::from_millis(RECV_TIMEOUT_MS);
    let steps_per_ping = (PING_INTERVAL_SECS * 1_000 / RECV_TIMEOUT_MS) as u32;
    let mut step = 0u32;

    info!("Ping sender started → {}", server_addr);

    while !shutdown.load(Ordering::Acquire) {
        if step == 0 {
            if let Err(e) = socket.send_to(PING_MSG, server_addr) {
                error!("Failed to send PING to {}: {}", server_addr, e);
            } else {
                debug!("PING → {}", server_addr);
            }
        }
        thread::sleep(check_interval);
        step = (step + 1) % steps_per_ping;
    }

    info!("Ping sender stopped");
}

fn format_quote(quote: &StockQuote) -> String {
    let secs = quote.timestamp / 1_000;
    let millis = quote.timestamp % 1_000;
    format!(
        "[{secs}.{millis:03}] {:<6} | price: {:>10.2} | vol: {:>6}",
        quote.ticker, quote.price, quote.volume,
    )
}

fn print_quote(quote: &StockQuote) {
    // println! is intentional here: this is user-facing data output, not a diagnostic message.
    println!("{}", format_quote(quote));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_quote(ticker: &str, price: f64, volume: u32, timestamp: u64) -> StockQuote {
        StockQuote {
            ticker: ticker.to_string(),
            price,
            volume,
            timestamp,
        }
    }

    #[test]
    fn format_quote_timestamp_split() {
        let q = make_quote("AAPL", 150.0, 1000, 1_710_500_123_456);
        let s = format_quote(&q);
        assert!(s.starts_with("[1710500123.456]"), "got: {s}");
    }

    #[test]
    fn format_quote_contains_ticker_price_volume() {
        let q = make_quote("TSLA", 250.5, 42, 1_000_000_000_000);
        let s = format_quote(&q);
        assert!(s.contains("TSLA"), "missing ticker: {s}");
        assert!(s.contains("250.50"), "missing price: {s}");
        assert!(s.contains("42"), "missing volume: {s}");
    }

    #[test]
    fn format_quote_millis_zero_padded() {
        let q = make_quote("X", 1.0, 1, 5_000_000_007);
        let s = format_quote(&q);
        assert!(
            s.contains("5000000.007"),
            "expected zero-padded millis: {s}"
        );
    }
}
