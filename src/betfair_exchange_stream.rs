use native_tls::{TlsConnector, TlsStream};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};

use crate::BetfairStreamDecoder;
use crate::Heartbeat;

#[derive(Clone)]
struct CurrencyRate;

#[derive(Serialize, Deserialize, Clone)]
struct AuthenticationMessage {
    op: String,
    appKey: String,
    session: String,
    id: String,
}

#[derive(Serialize, Deserialize, Clone)]
struct ConnectionMessage {
    connectionId: String,
}

#[derive(Serialize, Deserialize, Clone)]
struct StatusMessage {
    statusCode: String,
    id: String,
}

#[derive(Serialize, Deserialize, Clone)]
struct MarketSubscriptionMessage {
    id: String,
    op: String,
    marketFilter: MarketFilter,
    segmentationEnabled: bool,
    conflateMs: i64,
    heartbeatMs: i64,
}

#[derive(Serialize, Deserialize, Clone)]
struct MarketFilter {
    marketIds: Vec<String>,
}

pub struct BetfairExchangeStream {
    tls_stream: Option<TlsStream<TcpStream>>,
    betting_urls: HashMap<&'static str, &'static str>,
    authentication_status: bool,
    auth_token: String,
    app_key: String,
    connection_id: Option<String>,
    pending_packets: HashMap<String, String>,
    stream_decoder: BetfairStreamDecoder,
    segmentation_enabled: bool,
    conflate_ms: i64,
    heartbeat_ms: i64,
    initial_clk: Option<String>,
    clk: Option<String>,
    aud_currency_rate: CurrencyRate,
    last_market_subscription: Option<MarketSubscriptionMessage>,
    heartbeat: Heartbeat,
    last_markets: Vec<String>,
    restart_market_update: Option<fn()>,
}

impl BetfairExchangeStream {
    pub fn new(
        auth_token: String,
        app_key: String,
        segmentation_enabled: bool,
        conflate_ms: i64,
        heartbeat_ms: i64,
        aud_currency_rate: CurrencyRate,
        odds_update_callback: fn(&MarketSubscriptionMessage, &Vec<String>),
        restart_market_update: Option<fn()>,
    ) -> Self {
        BetfairExchangeStream {
            tls_stream: None,
            betting_urls: [("stream", "stream-api.betfair.com")]
                .iter()
                .cloned()
                .collect(),
            authentication_status: false,
            auth_token,
            app_key,
            connection_id: None,
            pending_packets: HashMap::new(),
            stream_decoder: BetfairStreamDecoder::new(
                aud_currency_rate.clone(),
                odds_update_callback,
                BetfairExchangeStream::op_status,
                BetfairExchangeStream::op_connection,
                BetfairExchangeStream::op_heartbeat,
            ),
            segmentation_enabled,
            conflate_ms,
            heartbeat_ms,
            initial_clk: None,
            clk: None,
            aud_currency_rate,
            last_market_subscription: None,
            heartbeat: Heartbeat::new(BetfairExchangeStream::heart_attack),
            last_markets: Vec::new(),
            restart_market_update,
        }
    }

    pub fn get_cache(&self) -> &HashMap<String, MarketCache> {
        self.stream_decoder.get_cache()
    }

    pub fn set_auth_credentials(&mut self, app_key: String, auth_token: String) {
        self.app_key = app_key;
        self.auth_token = auth_token;
    }

    pub fn open_stream(&mut self) {
        let stream = TcpStream::connect(self.betting_urls["stream"]).unwrap();
        let connector = TlsConnector::new().unwrap();
        let tls_stream = connector
            .connect(self.betting_urls["stream"], stream)
            .unwrap();

        self.tls_stream = Some(tls_stream);

        let stream = self.tls_stream.as_ref().unwrap();
        let reader = BufReader::new(stream);

        for line in reader.lines() {
            self.on_stream_data(line.unwrap().as_str());
        }
    }

    pub fn close_stream(&mut self) {
        if let Some(stream) = &mut self.tls_stream {
            stream.shutdown().unwrap();
            println!("Destroying TLS");
        }
    }

    fn heart_attack() {
        eprintln!("Heartattack, restarting stream!");
        // Restart stream logic
    }

    fn op_connection(message: ConnectionMessage) {
        // Handle connection message
    }

    fn op_status(status_message: StatusMessage) {
        if status_message.statusCode != "SUCCESS" {
            eprintln!("Operation failed!");
            // Call restartMarketUpdate
        }
        // Handle pending packet received
    }

    fn op_heartbeat() {
        // Handle heartbeat
    }

    fn authenticate_stream(&mut self) {
        let packet_id = generate_packet_id();
        let auth_message = AuthenticationMessage {
            op: "authentication".to_string(),
            appKey: self.app_key.clone(),
            session: self.auth_token.clone(),
            id: packet_id.clone(),
        };

        let payload = serde_json::to_string(&auth_message).unwrap();
        self.pending_packet_sent(packet_id);

        if let Some(stream) = &mut self.tls_stream {
            write!(stream, "{}\r\n", payload).unwrap();
        }
        self.authentication_status = true;
    }

    fn on_stream_connected(&self) {
        println!("Stream Connected!");
    }

    fn on_stream_data(&mut self, data: &str) {
        self.heartbeat.start_beating(self.heartbeat_ms);
        self.heartbeat.heartbeat();
        self.stream_decoder.data_received(data);
    }

    fn on_stream_error(&mut self, error: std::io::Error) {
        eprintln!("The Stream Threw An error! {:?}", error);
        self.authentication_status = false;
    }

    fn restart_stream(&mut self) {
        self.close_stream();
        self.open_stream();
        self.authenticate_stream();
        if let Some(last_market_subscription) = &self.last_market_subscription {
            self.write_market_subscription(last_market_subscription.clone());
        }
    }

    fn on_stream_close(&mut self) {
        eprintln!("The stream has closed!");
        self.authentication_status = false;
    }

    fn write_market_subscription(&mut self, market_subscription: MarketSubscriptionMessage) {
        if self.connection_id.is_none() && !self.authentication_status {
            self.open_stream();
            self.authenticate_stream();
        }
        self.last_market_subscription = Some(market_subscription.clone());

        let payload = serde_json::to_string(&market_subscription).unwrap();
        self.pending_packet_sent(market_subscription.id.clone());

        if let Some(stream) = &mut self.tls_stream {
            write!(stream, "{}\r\n", payload).unwrap();
        }
    }

    pub fn subscribe_to_markets(&mut self, market_ids: Vec<String>) {
        self.clear_cache();
        self.last_markets = market_ids.clone();
        if market_ids.is_empty() {
            self.heartbeat.stop_beating();
        }
        let message = MarketSubscriptionMessage {
            id: generate_packet_id(),
            op: "marketSubscription".to_string(),
            marketFilter: MarketFilter {
                marketIds: market_ids,
            },
            segmentationEnabled: self.segmentation_enabled,
            conflateMs: self.conflate_ms,
            heartbeatMs: self.heartbeat_ms,
        };
        println!(
            "subscribing to markets, last payload was {:?}, new payload is {:?}",
            self.last_market_subscription, message
        );

        self.write_market_subscription(message);
    }

    fn clear_cache(&mut self) {
        self.stream_decoder.reset();
    }

    fn pending_packet_sent(&mut self, id: String) {
        self.pending_packets.insert(id, "AWAITING".to_string());
    }

    fn pending_packet_received(&mut self, id: String) {
        self.pending_packets.remove(&id);
    }
}

fn generate_packet_id() -> String {
    // Implement packet ID generation logic
    "12345".to_string()
}
