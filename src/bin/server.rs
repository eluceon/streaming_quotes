use std::{
    collections::HashMap,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream, UdpSocket},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::Duration,
};

use anyhow::{Context, Result};
use clap::Parser;
use crossbeam_channel::{Sender, TrySendError, bounded};
use log::{debug, error, info, trace, warn};
use rand::Rng;
use socket2::{Domain, Socket, Type};
use streaming_quotes::{
    DEFAULT_TCP_PORT, PING_MSG, RECV_TIMEOUT_MS, StockQuote, StreamCommand, bind_udp, load_tickers,
};

const DEFAULT_SERVER_UDP_PORT: u16 = 7778;
const QUOTE_INTERVAL_MS: u64 = 500;
const PING_TIMEOUT_SECS: u64 = 5;
// Capacity of 1: slow clients miss one tick instead of accumulating a backlog.
const CHANNEL_CAPACITY: usize = 1;
const TCP_ACCEPT_POLL_MS: u64 = 10;
const PING_BUF_SIZE: usize = 64;
const MAX_CMD_BYTES: u64 = 1024;

type PingMap = Arc<Mutex<HashMap<std::net::SocketAddr, Arc<AtomicU64>>>>;

type ClientSenders = Arc<Mutex<Vec<Sender<Vec<StockQuote>>>>>;

#[derive(Parser)]
#[command(name = "server", about = "Stock quote streaming server")]
struct Args {
    #[arg(long, default_value_t = DEFAULT_TCP_PORT)]
    tcp_port: u16,

    #[arg(long, default_value_t = DEFAULT_SERVER_UDP_PORT)]
    udp_port: u16,

    #[arg(long, default_value = "tickers.txt")]
    tickers_file: String,
}

fn main() -> Result<()> {
    env_logger::init();

    let args = Args::parse();

    let tickers = load_tickers(&args.tickers_file)?;
    info!(
        "Loaded {} tickers from '{}'",
        tickers.len(),
        args.tickers_file
    );

    let shutdown: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
    let client_senders: ClientSenders = Arc::new(Mutex::new(Vec::new()));
    let ping_map: PingMap = Arc::new(Mutex::new(HashMap::new()));

    {
        let flag = Arc::clone(&shutdown);
        ctrlc::set_handler(move || {
            info!("Shutdown signal received");
            flag.store(true, Ordering::Release);
        })?;
    }

    let udp_socket = Arc::new({
        let sock = bind_udp(args.udp_port)
            .with_context(|| format!("Failed to bind UDP port {}", args.udp_port))?;
        // Short read timeout so the ping-receiver thread can check the shutdown flag.
        sock.set_read_timeout(Some(Duration::from_secs(1)))?;
        sock
    });
    info!("UDP socket bound to 0.0.0.0:{}", args.udp_port);

    let tcp_listener = {
        let listener = bind_tcp_listener(args.tcp_port)
            .with_context(|| format!("Failed to bind TCP port {}", args.tcp_port))?;
        // Non-blocking so the accept loop can check the shutdown flag.
        listener.set_nonblocking(true)?;
        listener
    };
    info!("TCP server listening on 0.0.0.0:{}", args.tcp_port);

    let generator_handle = {
        let senders = Arc::clone(&client_senders);
        let flag = Arc::clone(&shutdown);
        thread::Builder::new()
            .name("generator".to_string())
            .spawn(move || run_generator(tickers, senders, flag))?
    };

    let ping_handle = {
        let socket = Arc::clone(&udp_socket);
        let map = Arc::clone(&ping_map);
        let flag = Arc::clone(&shutdown);
        thread::Builder::new()
            .name("ping-receiver".to_string())
            .spawn(move || run_ping_receiver(socket, map, flag))?
    };

    while !shutdown.load(Ordering::Acquire) {
        match tcp_listener.accept() {
            Ok((stream, peer)) => {
                info!("New TCP connection from {}", peer);
                stream.set_nonblocking(false)?;

                let senders = Arc::clone(&client_senders);
                let socket = Arc::clone(&udp_socket);
                let map = Arc::clone(&ping_map);
                let flag = Arc::clone(&shutdown);
                let udp_port = args.udp_port;

                thread::Builder::new()
                    .name(format!("tcp-{peer}"))
                    .spawn(move || {
                        if let Err(e) =
                            handle_tcp_client(stream, socket, senders, map, udp_port, flag)
                        {
                            error!("TCP handler for {} failed: {}", peer, e);
                        }
                    })?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(TCP_ACCEPT_POLL_MS));
            }
            Err(e) => {
                error!("TCP accept error: {}", e);
            }
        }
    }

    info!("Server shutting down — waiting for background threads");
    if let Err(e) = generator_handle.join() {
        error!("Generator thread panicked: {:?}", e);
    }
    if let Err(e) = ping_handle.join() {
        error!("Ping receiver thread panicked: {:?}", e);
    }
    info!("Server shut down");
    Ok(())
}

fn handle_tcp_client(
    stream: TcpStream,
    udp_socket: Arc<UdpSocket>,
    client_senders: ClientSenders,
    ping_map: PingMap,
    server_udp_port: u16,
    shutdown: Arc<AtomicBool>,
) -> Result<()> {
    let peer = stream.peer_addr()?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut writer = stream;

    let mut line = String::new();
    reader.by_ref().take(MAX_CMD_BYTES).read_line(&mut line)?;

    match StreamCommand::parse(&line) {
        Ok(cmd) => {
            info!(
                "STREAM from {}: udp={} tickers={:?}",
                peer, cmd.client_udp_addr, cmd.tickers
            );

            let (sender, receiver) = bounded::<Vec<StockQuote>>(CHANNEL_CAPACITY);
            let last_ping = Arc::new(AtomicU64::new(StockQuote::current_millis()));

            let last_ping_for_stream = Arc::clone(&last_ping);
            let ping_map_for_stream = Arc::clone(&ping_map);

            let client_addr = cmd.client_udp_addr;
            let tickers = cmd.tickers;

            lock_recover(&ping_map).insert(client_addr, Arc::clone(&last_ping));
            lock_recover(&client_senders).push(sender);

            let spawn_result = thread::Builder::new()
                .name(format!("stream-{client_addr}"))
                .spawn(move || {
                    run_client_stream(
                        receiver,
                        udp_socket,
                        client_addr,
                        tickers,
                        last_ping_for_stream,
                        ping_map_for_stream,
                        shutdown,
                    );
                });

            if let Err(e) = spawn_result {
                lock_recover(&ping_map).remove(&client_addr);
                return Err(e.into());
            }

            writeln!(writer, "OK {}", server_udp_port)?;
        }
        Err(e) => {
            warn!("Bad command from {}: {}", peer, e);
            writeln!(writer, "ERR {}", e)?;
        }
    }

    Ok(())
}

fn run_generator(tickers: Vec<String>, client_senders: ClientSenders, shutdown: Arc<AtomicBool>) {
    let mut rng = rand::thread_rng();

    let mut prices: HashMap<String, f64> = tickers
        .iter()
        .map(|t| (t.clone(), 100.0 + rng.gen_range(0.0_f64..1.0) * 900.0))
        .collect();

    info!(
        "Generator started — {} tickers, interval {}ms",
        tickers.len(),
        QUOTE_INTERVAL_MS
    );

    while !shutdown.load(Ordering::Acquire) {
        thread::sleep(Duration::from_millis(QUOTE_INTERVAL_MS));

        let now = StockQuote::current_millis();

        let quotes: Vec<StockQuote> = tickers
            .iter()
            .filter_map(|ticker| {
                let price = prices.get_mut(ticker)?;
                let change_pct = rng.gen_range(-0.005_f64..=0.005_f64);
                // Clamp price to avoid going below $1.
                *price = (*price * (1.0 + change_pct)).max(1.0);

                let volume = volume_for_ticker(ticker, &mut rng);

                Some(StockQuote {
                    ticker: ticker.clone(),
                    price: *price,
                    volume,
                    timestamp: now,
                })
            })
            .collect();

        trace!("Generated {} quotes", quotes.len());

        let mut senders = lock_recover(&client_senders);
        senders.retain(|sender| {
            match sender.try_send(quotes.clone()) {
                Ok(()) => true,
                // Channel full — client thread is busy; skip this tick (backpressure).
                Err(TrySendError::Full(_)) => true,
                Err(TrySendError::Disconnected(_)) => {
                    debug!("Removing disconnected client sender");
                    false
                }
            }
        });
    }

    info!("Generator stopped");
}

fn volume_for_ticker(ticker: &str, rng: &mut impl Rng) -> u32 {
    match ticker {
        "AAPL" | "MSFT" | "TSLA" | "GOOGL" | "NVDA" | "META" | "AMZN" => {
            1000 + rng.gen_range(0_u32..5000)
        }
        _ => 100 + rng.gen_range(0_u32..1000),
    }
}

fn run_client_stream(
    receiver: crossbeam_channel::Receiver<Vec<StockQuote>>,
    udp_socket: Arc<UdpSocket>,
    client_udp_addr: std::net::SocketAddr,
    tickers: Vec<String>,
    last_ping: Arc<AtomicU64>,
    ping_map: PingMap,
    shutdown: Arc<AtomicBool>,
) {
    use crossbeam_channel::RecvTimeoutError;
    use std::collections::HashSet;

    let ticker_set: HashSet<&str> = tickers.iter().map(String::as_str).collect();
    let recv_timeout = Duration::from_millis(RECV_TIMEOUT_MS);
    let ping_timeout_ms = PING_TIMEOUT_SECS * 1_000;

    info!("Stream started → {} {:?}", client_udp_addr, tickers);

    loop {
        if shutdown.load(Ordering::Acquire) {
            break;
        }

        let elapsed_ms =
            StockQuote::current_millis().saturating_sub(last_ping.load(Ordering::Relaxed));
        if elapsed_ms > ping_timeout_ms {
            warn!(
                "Ping timeout for {} after {}ms — stopping stream",
                client_udp_addr, elapsed_ms
            );
            break;
        }

        match receiver.recv_timeout(recv_timeout) {
            Ok(quotes) => {
                for quote in quotes {
                    if !ticker_set.contains(quote.ticker.as_str()) {
                        continue;
                    }
                    match serde_json::to_vec(&quote) {
                        Ok(data) => {
                            if let Err(e) = udp_socket.send_to(&data, client_udp_addr) {
                                error!("UDP send to {} failed: {}", client_udp_addr, e);
                            } else {
                                debug!(
                                    "→ {} {} ${:.2}",
                                    client_udp_addr, quote.ticker, quote.price
                                );
                            }
                        }
                        Err(e) => error!("JSON serialisation error for {}: {}", quote.ticker, e),
                    }
                }
            }
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => {
                info!(
                    "Generator channel closed — stopping stream for {}",
                    client_udp_addr
                );
                break;
            }
        }
    }

    lock_recover(&ping_map).remove(&client_udp_addr);
    info!("Stream stopped for {}", client_udp_addr);
}

fn run_ping_receiver(udp_socket: Arc<UdpSocket>, ping_map: PingMap, shutdown: Arc<AtomicBool>) {
    let mut buf = [0u8; PING_BUF_SIZE];
    info!("Ping receiver started");

    while !shutdown.load(Ordering::Acquire) {
        match udp_socket.recv_from(&mut buf) {
            Ok((len, src)) => {
                if &buf[..len] == PING_MSG {
                    let map = lock_recover(&ping_map);
                    if let Some(last_ping) = map.get(&src) {
                        last_ping.store(StockQuote::current_millis(), Ordering::Relaxed);
                        debug!("PING from {}", src);
                    } else {
                        debug!("PING from unknown source {}", src);
                    }
                }
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(e) => {
                error!("Ping receiver UDP error: {}", e);
            }
        }
    }

    info!("Ping receiver stopped");
}

fn lock_recover<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

fn bind_tcp_listener(port: u16) -> Result<TcpListener> {
    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], port));
    let socket =
        Socket::new(Domain::IPV4, Type::STREAM, None).context("Failed to create TCP socket")?;
    socket
        .set_reuse_address(true)
        .context("Failed to set SO_REUSEADDR on TCP socket")?;
    socket
        .bind(&addr.into())
        .with_context(|| format!("Failed to bind TCP port {port}"))?;
    socket
        .listen(128)
        .context("Failed to listen on TCP socket")?;
    Ok(socket.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn volume_for_ticker_known_tickers_high_range() {
        let mut rng = rand::thread_rng();
        for ticker in &["AAPL", "MSFT", "TSLA", "GOOGL", "NVDA", "META", "AMZN"] {
            let vol = volume_for_ticker(ticker, &mut rng);
            assert!(vol >= 1000, "expected vol >= 1000 for {ticker}, got {vol}");
            assert!(vol < 6000, "expected vol < 6000 for {ticker}, got {vol}");
        }
    }

    #[test]
    fn volume_for_ticker_unknown_ticker_low_range() {
        let mut rng = rand::thread_rng();
        let vol = volume_for_ticker("UNKNOWN", &mut rng);
        assert!(vol >= 100, "expected vol >= 100, got {vol}");
        assert!(vol < 1100, "expected vol < 1100, got {vol}");
    }

    #[test]
    fn lock_recover_returns_inner_value() {
        let mutex = Mutex::new(42u32);
        let guard = lock_recover(&mutex);
        assert_eq!(*guard, 42);
    }

    #[test]
    fn lock_recover_handles_poisoned_mutex() {
        let mutex = Arc::new(Mutex::new(0u32));
        let m = Arc::clone(&mutex);
        let _ = thread::spawn(move || {
            let _guard = m.lock().unwrap();
            panic!("poison the mutex");
        })
        .join();
        assert!(mutex.is_poisoned());
        let val = *lock_recover(&mutex);
        assert_eq!(val, 0);
    }

    #[test]
    fn bind_tcp_listener_binds_available_port() {
        let listener = bind_tcp_listener(0).expect("bind should succeed");
        let addr = listener.local_addr().expect("should have local addr");
        assert!(addr.port() > 0);
    }
}
