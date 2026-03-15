use std::{
    net::{SocketAddr, UdpSocket},
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use socket2::{Domain, Socket, Type};
use thiserror::Error;

pub const DEFAULT_TCP_PORT: u16 = 7777;
pub const PING_MSG: &[u8] = b"PING";
pub const RECV_TIMEOUT_MS: u64 = 100;

/// A single stock market quote snapshot.
#[must_use]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StockQuote {
    /// Ticker symbol (e.g. `"AAPL"`).
    pub ticker: String,
    /// Current price in USD.
    pub price: f64,
    /// Number of shares traded in this snapshot.
    pub volume: u32,
    /// Unix timestamp in milliseconds when the quote was generated.
    pub timestamp: u64,
}

impl StockQuote {
    /// Returns the current wall-clock time as milliseconds since the Unix epoch.
    #[must_use]
    pub fn current_millis() -> u64 {
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        u64::try_from(millis).unwrap_or(u64::MAX)
    }
}

/// Errors that can occur while parsing a [`StreamCommand`].
#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("invalid format: expected 'STREAM udp://<ip>:<port> <TICKER,...>'")]
    InvalidFormat,
    #[error("invalid UDP address '{0}'")]
    InvalidUdpAddr(String),
    #[error("no tickers specified")]
    NoTickers,
}

/// A parsed `STREAM` command received from a client over TCP.
///
/// # Wire format
/// ```text
/// STREAM udp://127.0.0.1:34254 AAPL,TSLA\n
/// ```
#[derive(Debug)]
pub struct StreamCommand {
    /// UDP address (host:port) to which the server sends quote packets.
    pub client_udp_addr: SocketAddr,
    /// Ticker symbols the client wants to receive.
    pub tickers: Vec<String>,
}

impl StreamCommand {
    /// Parses a raw command string into a [`StreamCommand`].
    ///
    /// # Errors
    /// Returns a [`ProtocolError`] if the format, address, or ticker list is invalid.
    #[must_use = "parsing result must be checked"]
    pub fn parse(input: &str) -> Result<Self, ProtocolError> {
        let mut parts = input.trim().splitn(3, ' ');
        let keyword = parts.next().unwrap_or("");
        let addr_part = parts.next().unwrap_or("");
        let tickers_part = parts.next().unwrap_or("");

        if keyword != "STREAM" || addr_part.is_empty() || tickers_part.is_empty() {
            return Err(ProtocolError::InvalidFormat);
        }

        let addr_str = addr_part
            .strip_prefix("udp://")
            .ok_or_else(|| ProtocolError::InvalidUdpAddr(addr_part.to_string()))?;

        let client_udp_addr = addr_str
            .parse::<SocketAddr>()
            .map_err(|_| ProtocolError::InvalidUdpAddr(addr_str.to_string()))?;

        let tickers: Vec<String> = tickers_part
            .split(',')
            .map(|t| t.trim().to_uppercase())
            .filter(|t| !t.is_empty())
            .collect();

        if tickers.is_empty() {
            return Err(ProtocolError::NoTickers);
        }

        Ok(StreamCommand {
            client_udp_addr,
            tickers,
        })
    }
}

/// Reads ticker symbols from a newline-separated file.
///
/// Blank lines and surrounding whitespace are ignored. Symbols are normalised
/// to upper-case.
///
/// # Errors
/// Returns an error if the file cannot be read or contains no valid symbols.
pub fn load_tickers(path: &str) -> Result<Vec<String>> {
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("Cannot read tickers file '{}'", path))?;

    let tickers: Vec<String> = content
        .lines()
        .map(|l| l.trim().to_uppercase())
        .filter(|l| !l.is_empty())
        .collect();

    ensure!(!tickers.is_empty(), "No tickers found in '{}'", path);

    Ok(tickers)
}

/// Binds a UDP socket to `0.0.0.0:<port>` with `SO_REUSEADDR` enabled.
///
/// `SO_REUSEADDR` allows the port to be reused immediately after the process
/// exits, avoiding `Address already in use` errors on restart.
///
/// # Errors
/// Returns an error if socket creation or binding fails.
pub fn bind_udp(port: u16) -> Result<UdpSocket> {
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let socket =
        Socket::new(Domain::IPV4, Type::DGRAM, None).context("Failed to create UDP socket")?;
    socket
        .set_reuse_address(true)
        .context("Failed to set SO_REUSEADDR on UDP socket")?;
    socket
        .bind(&addr.into())
        .with_context(|| format!("Failed to bind UDP port {port}"))?;
    Ok(socket.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;

    #[test]
    fn parse_valid_stream_command() {
        let cmd = StreamCommand::parse("STREAM udp://127.0.0.1:34254 AAPL,TSLA").unwrap();
        assert_eq!(cmd.client_udp_addr.port(), 34254);
        assert_eq!(cmd.tickers, vec!["AAPL", "TSLA"]);
    }

    #[test]
    fn parse_trims_surrounding_whitespace() {
        let cmd = StreamCommand::parse("  STREAM udp://127.0.0.1:8000 AAPL , GOOGL  ").unwrap();
        assert_eq!(cmd.tickers, vec!["AAPL", "GOOGL"]);
    }

    #[test]
    fn parse_normalises_tickers_to_uppercase() {
        let cmd = StreamCommand::parse("STREAM udp://127.0.0.1:8000 aapl,tsla").unwrap();
        assert_eq!(cmd.tickers, vec!["AAPL", "TSLA"]);
    }

    #[test]
    fn parse_wrong_keyword_returns_invalid_format() {
        assert!(matches!(
            StreamCommand::parse("SUBSCRIBE udp://127.0.0.1:34254 AAPL"),
            Err(ProtocolError::InvalidFormat)
        ));
    }

    #[test]
    fn parse_missing_udp_prefix_returns_invalid_addr() {
        assert!(matches!(
            StreamCommand::parse("STREAM 127.0.0.1:34254 AAPL"),
            Err(ProtocolError::InvalidUdpAddr(_))
        ));
    }

    #[test]
    fn parse_bad_address_returns_invalid_addr() {
        assert!(matches!(
            StreamCommand::parse("STREAM udp://not-an-address AAPL"),
            Err(ProtocolError::InvalidUdpAddr(_))
        ));
    }

    #[test]
    fn parse_only_commas_returns_no_tickers() {
        assert!(matches!(
            StreamCommand::parse("STREAM udp://127.0.0.1:34254 ,,,"),
            Err(ProtocolError::NoTickers)
        ));
    }

    #[test]
    fn parse_missing_tickers_field_returns_invalid_format() {
        assert!(matches!(
            StreamCommand::parse("STREAM udp://127.0.0.1:34254"),
            Err(ProtocolError::InvalidFormat)
        ));
    }

    #[test]
    fn stock_quote_json_roundtrip() -> Result<(), Box<dyn std::error::Error>> {
        let original = StockQuote {
            ticker: "AAPL".to_string(),
            price: 123.45,
            volume: 1_000,
            timestamp: 1_700_000_000_000,
        };
        let json = serde_json::to_string(&original)?;
        let parsed: StockQuote = serde_json::from_str(&json)?;
        assert_eq!(parsed.ticker, "AAPL");
        assert!((parsed.price - 123.45).abs() < f64::EPSILON);
        assert_eq!(parsed.volume, 1_000);
        assert_eq!(parsed.timestamp, 1_700_000_000_000);
        Ok(())
    }

    fn write_temp(content: &str) -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(content.as_bytes()).unwrap();
        f
    }

    #[test]
    fn load_tickers_parses_normal_file() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = write_temp("AAPL\n  GOOGL  \n\ntsla\n");
        let tickers = load_tickers(tmp.path().to_str().unwrap())?;
        assert_eq!(tickers, vec!["AAPL", "GOOGL", "TSLA"]);
        Ok(())
    }

    #[test]
    fn load_tickers_skips_blank_lines() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = write_temp("\n\nAAPL\n\n");
        let tickers = load_tickers(tmp.path().to_str().unwrap())?;
        assert_eq!(tickers, vec!["AAPL"]);
        Ok(())
    }

    #[test]
    fn load_tickers_missing_file_returns_error() {
        assert!(load_tickers("/nonexistent/path/tickers.txt").is_err());
    }

    #[test]
    fn load_tickers_empty_file_returns_error() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = write_temp("");
        assert!(load_tickers(tmp.path().to_str().unwrap()).is_err());
        Ok(())
    }
}
