use bf_common_utils::get_bf_auth::{connect_betfair_tls_stream, get_bf_auth};
use bf_common_utils::shard_key::{get_shard_hash_for, get_shard_stream};
use bf_model::full_update::preprocess_json;
use chrono::{DateTime, Duration, Utc};
use futures_util::lock::Mutex;
use futures_util::Stream;
use bf_model::full_update::Message;
use redis::{AsyncCommands, Commands, Connection, RedisError};
use serde::Serialize;
use std::env;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::{sleep, Duration as TokioDuration, timeout};
use tokio_rustls::TlsStream;
use tokio_stream::StreamExt;

// Constants for better maintainability
const INITIAL_DELAY_SECS: u64 = 2;
const STREAM_READ_TIMEOUT_SECS: u64 = 60;
const REDIS_CONNECT_RETRY_ATTEMPTS: u32 = 3;
const BUFFER_CAPACITY: usize = 8192; // 8KB pre-allocation

#[derive(Clone)]
struct AppState {
    redis_client: redis::Client,
}

#[derive(Serialize, Debug)]
pub struct MarketFilter {
    pub market_start_time: TimeRange,
    pub event_type_ids: Vec<i32>,
    pub market_betting_types: Vec<String>,
    pub market_type_codes: Vec<String>,
}

#[derive(Serialize, Debug)]
pub struct TimeRange {
    pub to: String,
}

#[derive(Serialize)]
struct MarketSubscriptionMessage<'a> {
    pub op: &'a str,
    pub id: u64,
    pub market_filter: MarketFilter,
    pub from_currency: String,
    pub number_of_market_id: u32,
    pub target_currency: String,
    pub streaming_heartbeat_rate: u32,
    pub segmentation_enabled: bool,
    pub market_projection: Vec<String>,
    pub conflate_ms: i32,
}

#[derive(Debug, Clone)]
struct AppConfig {
    betting_types: Vec<String>,
    max_markets: u32,
    max_days: u32,
    event_type_ids: Vec<i32>,
    market_type_codes: Vec<String>,
    market_projections: Vec<String>,
    n_shards: usize,
}

impl AppConfig {
    fn from_env() -> Self {
        AppConfig {
            betting_types: parse_env_list("BETTING_TYPES", "ODDS,ASIAN_HANDICAP_SINGLE_LINE,LINE"),
            max_markets: parse_env_u32("WS_MAX_MARKETS", 10),
            max_days: parse_env_u32("MARKET_BUFFER_DAYS", 3),
            event_type_ids: parse_env_list("WS_EVENT_TYPE_IDS", "7"),
            market_type_codes: parse_env_list("MARKET_TYPE_CODES", "WIN"),
            market_projections: parse_env_list("MARKET_PROJECTIONS", "COMPETITION,EVENT,EVENT_TYPE,RUNNER_DESCRIPTION"),
            n_shards: parse_env_usize("N_SHARDS", 1),
        }
    }
}

fn parse_env_list<T: std::str::FromStr>(key: &str, default: &str) -> Vec<T> 
where 
    T::Err: std::fmt::Debug,
{
    env::var(key)
        .unwrap_or_else(|_| default.to_string())
        .split(',')
        .filter_map(|s| s.trim().parse().ok())
        .collect()
}

fn parse_env_u32(key: &str, default: u32) -> u32 {
    env::var(key)
        .unwrap_or_else(|_| default.to_string())
        .parse()
        .unwrap_or(default)
}

fn parse_env_usize(key: &str, default: usize) -> usize {
    env::var(key)
        .unwrap_or_else(|_| default.to_string())
        .parse()
        .unwrap_or(default)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Load configuration
    let config = AppConfig::from_env();
    let config_clone = config.clone();
    let bf_stream_server = env::var("BF_STREAM_SERVER")?;
    let bf_rest_server_url = env::var("BF_REST_SERVER_URL")?;
    let redis_be_url = env::var("REDIS_STREAMS_URL")?;
    let bf_account = "";

    // Retrieve credentials with proper error handling
    let credentials = get_bf_auth(bf_account.to_string(), bf_rest_server_url)
        .await
        .ok_or("Credentials not found")?;

    // Establish TLS connection
    let tls_stream = Arc::new(Mutex::new(
        connect_betfair_tls_stream(credentials.clone(), bf_stream_server).await?,
    ));

    // Initialize Redis client
    let redis_client = redis::Client::open(redis_be_url)?;
    let state = Arc::new(AppState { redis_client });

    // Spawn Redis subscription task
    let state_clone = Arc::clone(&state);
    tokio::spawn(async move {let _ = subscribe_to_redis_topics(state_clone);});

    // Initial delay
    sleep(TokioDuration::from_secs(INITIAL_DELAY_SECS)).await;

    let currency_code = credentials
        .src_currency
        .clone()
        .unwrap_or_else(|| "GBP".to_string());

    // Spawn market subscription handler
    let tls_clone = tls_stream.clone();
    let currency_clone = currency_code.clone();
    tokio::spawn(async move {
        if let Err(e) = handle_market_subscriptions(tls_clone, currency_clone, &config).await {
            eprintln!("Market subscription error: {}", e);
        }
    });

    // Get Redis connection and start main loop
    let con = state.redis_client.get_connection()?;
    subscribe(tls_stream, con, state, config_clone.n_shards).await?;

    Ok(())
}

async fn handle_market_subscriptions(
    tls_stream: Arc<Mutex<TlsStream<TcpStream>>>,
    currency_code: String,
    config: &AppConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    println!("Setting up market subscription");

    let market_subscription_msg = MarketSubscriptionMessage {
        op: "marketSubscription",
        id: 1,
        market_filter: MarketFilter {
            market_start_time: TimeRange {
                to: get_date_time(Utc::now() + Duration::days(config.max_days as i64), false),
            },
            event_type_ids: config.event_type_ids.clone(),
            market_betting_types: config.betting_types.clone(),
            market_type_codes: config.market_type_codes.clone(),
        },
        number_of_market_id: config.max_markets,
        from_currency: currency_code.clone(),
        target_currency: currency_code,
        conflate_ms: 500,
        streaming_heartbeat_rate: 5000,
        market_projection: config.market_projections.clone(),
        segmentation_enabled: false,
    };

    let market_subscription_payload = serde_json::to_string(&market_subscription_msg)?;

    let mut stream = tls_stream.lock().await;
    stream.write_all(market_subscription_payload.as_bytes()).await?;
    stream.write_all(b"\r\n").await?;

    Ok(())
}

fn get_date_time(utc_date_time: DateTime<Utc>, b_midnight: bool) -> String {
    if !b_midnight {
        return utc_date_time.to_rfc3339();
    }
    let date = utc_date_time.date_naive();
    let naive_midnight = chrono::NaiveDateTime::new(date, chrono::NaiveTime::from_hms_opt(0, 0, 0).unwrap());
    DateTime::<Utc>::from_utc(naive_midnight, Utc).to_rfc3339()
}

pub async fn subscribe(
    tls_stream: Arc<Mutex<TlsStream<TcpStream>>>,
    mut con: Connection,
    state: Arc<AppState>,
    n_shards: usize,
) -> Result<(), RedisError> {
    println!("Number of shards: {}", n_shards);

    // Pre-allocate buffer
    let mut buf = String::with_capacity(BUFFER_CAPACITY);
    
    // Clear shard streams
    clear_shard_streams(&state, n_shards).await?;

    let mut stream_guard = tls_stream.lock().await;
    let mut stream_reader = BufReader::new(&mut *stream_guard);

    loop {
        match timeout(
            TokioDuration::from_secs(STREAM_READ_TIMEOUT_SECS), 
            stream_reader.read_line(&mut buf)
        ).await {
            // Ok(Ok(0)) => break, // EOF
            Ok(Ok(_)) => {
                if buf.contains("FAILURE") {
                    eprintln!("Something went wrong {}", buf) ;
                    std::process::exit(1);
                }
                if buf.contains("HEARTBEAT") {
                    buf.clear();
                    continue;
                }
                if buf.contains("mcm") {
                    process_buffer(&mut buf, &mut con, n_shards).await;
                } else if !buf.is_empty() {
                    println!("{}", buf);
                }
                buf.clear();
            }
            Ok(Err(e)) => {
                eprintln!("Error reading from stream: {}", e);
                break;
            }
            Err(_) => {
                eprintln!("No data for {} seconds, exiting", STREAM_READ_TIMEOUT_SECS);
                break;
            }
        }
    }

    Ok(())
}

async fn process_buffer(buf: &mut String, con: &mut Connection, n_shards: usize) {
    let bytes = buf.as_bytes();
    let mut start = 0;
    let mut depth = 0;
    let mut in_string = false;
    let mut escape_next = false;

    for (i, &c) in bytes.iter().enumerate() {
        if escape_next {
            escape_next = false;
            continue;
        }

        match c {
            b'{' if !in_string => {
                if depth == 0 {
                    start = i;
                }
                depth += 1;
            }
            b'}' if !in_string => {
                depth -= 1;
                if depth == 0 {
                    if let Ok(json_str) = std::str::from_utf8(&bytes[start..=i]) {
                        // Fix: preprocess_json returns a String, not Result
                        let msg = preprocess_json(json_str);
                        match serde_json::from_str::<Message>(&msg) {
                            Ok(message) => {
                                process_message(message, con, n_shards).await;
                            }
                            Err(e) => {
                                eprintln!("Failed to parse JSON message: {}", e);
                            }
                        }
                    }
                }
            }
            b'"' => {
                in_string = !in_string;
            }
            b'\\' if in_string => {
                escape_next = true;
            }
            _ => {}
        }
    }
}

async fn process_message(message: Message, con: &mut Connection, n_shards: usize) {
    let mut pipe = redis::pipe();
    let mut has_commands = false;

    for market_change in message.mc {
        if let Ok(serialized) = serde_json::to_string(&market_change) {
            let market_id = format!("bf_{}", market_change.market_id);
            let shard_stream = get_shard_stream(&market_id, n_shards);
            pipe.xadd(&shard_stream, "*", &[("data", &serialized)]);
            has_commands = true;
        }
    }

    if has_commands {
        let _ = pipe.query::<()>(con);
    }
}

async fn clear_shard_streams(state: &AppState, n_shards: usize) -> Result<(), RedisError> {
    let mut async_con = state.redis_client.get_multiplexed_async_connection().await?;
    
    for i in 0..n_shards {
        let stream_name = get_shard_hash_for(i);
        let _: i64 = redis::cmd("DEL")
            .arg(stream_name)
            .query_async(&mut async_con)
            .await?;
    }
    
    Ok(())
}

async fn subscribe_to_redis_topics(state: Arc<AppState>) {
    let mut attempt = 0;
    
    while attempt < REDIS_CONNECT_RETRY_ATTEMPTS {
        match state.redis_client.get_connection() {
            Ok(con) => {
                if let Err(e) = handle_redis_subscription(con).await {
                    eprintln!("Redis subscription error: {}", e);
                }
                attempt = 0; // Reset on successful connection
            }
            Err(e) => {
                attempt += 1;
                eprintln!("Failed to connect to Redis (attempt {}): {}", attempt, e);
                if attempt >= REDIS_CONNECT_RETRY_ATTEMPTS {
                    eprintln!("Max connection attempts reached, exiting subscription task");
                    break;
                }
                sleep(TokioDuration::from_secs(2u64.pow(attempt))).await;
            }
        }
    }
}

async fn handle_redis_subscription(mut con: Connection) -> Result<(), Box<dyn std::error::Error>> {
    let mut pubsub = con.as_pubsub();
    let topics = ["BF_CHANGES", "RESTARTING"];

    for &topic in &topics {
        let _ = pubsub.subscribe(topic);
        println!("Subscribed to {}", topic);
    }

    // let mut stream = pubsub.get_message();
    // Loop to continuously get messages
    loop {
        // get_message() returns Result<Msg, RedisError>
        match pubsub.get_message() {
            Ok(msg) => {
                println!("{:?}",msg);
                if let Err(e) = handle_redis_message(msg).await {
                    eprintln!("Error handling Redis message: {}", e);
                    break ;
                }
            }
            Err(e) => {
                eprintln!("Error receiving Redis message: {}", e);
                // Optional: break or continue based on error type
                tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
            }
        }
    }

    println!("Exiting handle_redis_subscription.");
    Ok(())
}

async fn handle_redis_message(msg: redis::Msg) -> Result<(), String> {
    let payload: String = msg.get_payload().map_err(|e| format!("Failed to get payload: {}", e))?;
    let channel = msg.get_channel_name();

    if channel == "BF_CHANGES" {
        eprintln!("BF_CHANGES received: {}", payload);
        return Err("Exiting due to BF_CHANGES".to_string());
    }
    
    Ok(())
}