use bf_common_utils::get_bf_auth::{connect_betfair_tls_stream, get_bf_auth};
use bf_common_utils::shard_key::{get_shard_hash_for, get_shard_stream};
use bf_model::full_update::preprocess_json;
use chrono::prelude::*;
use chrono::Duration;
use futures_util::lock::Mutex;

use bf_model::full_update::Message;
use redis::{Commands, Connection, RedisError, RedisResult};
use regex::Regex;
use serde::Serialize;
use std::env;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::sleep;
use tokio_rustls::TlsStream;

#[derive(Clone)]
struct AppState {
    redis_client: redis::Client,
}

#[derive(Serialize, Debug)]
pub struct MarketFilter {
    pub marketStartTime: TimeRange,
    pub eventTypeIds: Vec<i32>,
    pub marketBettingTypes: Vec<String>,
    // pub turnInPlayEnabled: Option<bool>,
    pub marketTypeCodes: Vec<String>,
}

#[derive(Serialize, Debug)]
pub struct TimeRange {
    // pub from: String,
    pub to: String,
}
#[derive(Serialize)]
struct MarketSubscriptionMessage<'a> {
    pub op: &'a str,
    pub id: u64,
    // pub eventTypeId: u32,
    pub marketFilter: MarketFilter,
    // pub marketDataFilter: MarketDataFilter,
    pub fromCurrency: String,
    pub numberOfMarketId: u32,
    pub targetCurrency: String,
    // pub streamingConflateRate: u32,
    pub streamingHeartbeatRate: u32,
    pub segmentationEnabled: bool,
    pub marketProjection: Vec<String>,
    pub conflateMs: i32,
}
// #[derive(Serialize)]
// struct MarketDataFilter {
//     ladderLevels: Option<u8>,              // e.g., Some(3)
//     fields: Option<Vec<String>>,           // e.g., Some(vec!["EX_BEST_OFFERS", "EX_LTP"])
//    // includeMarketDefinition: Option<bool>, // Optional
// }
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Load environment variables
    let bf_stream_server = env::var("BF_STREAM_SERVER")?;
    let bf_rest_server_url = env::var("BF_REST_SERVER_URL")?;
    // let redis_be_url = env::var("REDIS_BE_URL")?;
    let redis_be_url = env::var("REDIS_STREAMS_URL")?;
    let bf_account = "";

    // Retrieve Betfair authentication credentials
    let credentials = get_bf_auth(bf_account.to_string(), bf_rest_server_url.clone())
        .await
        .ok_or_else(|| {
            eprintln!(
                "[error] Credentials Not Found for account: {:?}",
                bf_account
            );
            std::process::exit(1);
        })
        .unwrap();

    // Establish TLS connection to Betfair
    let tls_stream = Arc::new(Mutex::new(
        connect_betfair_tls_stream(credentials.clone(), bf_stream_server).await?,
    ));

    // Initialize Redis client and application state
    let redis_be_client = redis::Client::open(redis_be_url.clone())?;
    let state = Arc::new(AppState {
        redis_client: redis_be_client,
    });

    // Spawn Redis subscription task
    let state_clone = Arc::clone(&state);
    tokio::spawn(async move {
        let _ = subscribe_to_redis_topics(state_clone).await;
    });

    // Delay to allow initial setup to complete
    sleep(tokio::time::Duration::from_secs(2)).await;

    // let cc = credentials.to_owned().clone().currency_code.clone();
    // let currency_code = credentials.currency_code.as_deref().unwrap_or("GBP");
    let currency_code = credentials
        .src_currency
        .clone()
        .unwrap_or_else(|| "GBP".to_string());

    // Spawn task to handle market subscriptions
    tokio::spawn(handle_market_subscriptions(
        tls_stream.clone(),
        currency_code.clone(),
    ));

    // Subscribe to Redis and start handling messages
    let redis_client = redis::Client::open(redis_be_url)?;
    let con = redis_client.get_connection()?;

    subscribe(tls_stream.clone(), con, state).await?;

    Ok(())
}

async fn handle_market_subscriptions(
    tls_stream: Arc<Mutex<TlsStream<TcpStream>>>,
    currency_code: String,
) -> RedisResult<()> {
    println!("Waiting for Subscription");

    let allowed_betting_types: Vec<String> = env::var("BETTING_TYPES")
        .unwrap_or_else(|_| "ODDS,ASIAN_HANDICAP_SINGLE_LINE,LINE".to_string()) // Default to 7 if not set
        .split(',')
        .filter_map(|s| s.trim().parse().ok())
        .collect();

    let max_markets: u32 = env::var("WS_MAX_MARKETS")
        .unwrap_or_else(|_| "10".to_string())
        .parse()
        .unwrap_or(10);

    let max_days: u32 = env::var("MARKET_BUFFER_DAYS")
        .unwrap_or_else(|_| "3".to_string())
        .parse()
        .unwrap_or(3);

    let event_type_ids: Vec<i32> = env::var("WS_EVENT_TYPE_IDS")
        .unwrap_or_else(|_| "7".to_string()) // Default to 7 if not set
        .split(',')
        .filter_map(|s| s.trim().parse().ok())
        .collect();

    let market_type_codes: Vec<String> = env::var("MARKET_TYPE_CODES")
        .unwrap_or_else(|_| "WIN".to_string()) // Default to 7 if not set
        .split(',')
        .filter_map(|s| s.trim().parse().ok())
        .collect();

    let market_projections: Vec<String> = env::var("MARKET_PROJECTIONS")
        .unwrap_or_else(|_| "COMPETITION,EVENT,EVENT_TYPE,RUNNER_DESCRIPTION".to_string())
        .split(',')
        .filter_map(|s| s.trim().parse().ok())
        .collect();

    println!("Betting Types {:?}", allowed_betting_types);
    println!("Event Types {:?}", event_type_ids);
    println!("Market Type Codes {:?}", market_type_codes);
    println!("Market Projectsion {:?}", market_projections);

    let market_subscription_msg = MarketSubscriptionMessage {
        op: "marketSubscription",
        id: 1,
        marketFilter: MarketFilter {
            marketStartTime: TimeRange {
                to: get_date_time(Utc::now() + Duration::days(max_days.into()), false),
            },
            eventTypeIds: event_type_ids,
            marketBettingTypes: allowed_betting_types,
            // turnInPlayEnabled: Some(true),
            marketTypeCodes: market_type_codes,
        },
        numberOfMarketId: max_markets,
        fromCurrency: currency_code.to_owned(),
        targetCurrency: currency_code.to_owned(),
        conflateMs: 1000,
        // streamingConflateRate: 500,
        streamingHeartbeatRate: 5000,
        marketProjection: market_projections,
        segmentationEnabled: false,
        // marketDataFilter: MarketDataFilter {
        //     ladderLevels: Some(3),
        //     fields: Some(vec!["EX_BEST_OFFERS".to_string(), "EX_TRADED".to_string(), "EX_LTP".to_string()]),
        // },
    };

    let market_subscription_payload = serde_json::to_string(&market_subscription_msg)
        .expect("Failed to serialize market subscription message");

    println!("{}", market_subscription_payload);

    let mut stream = tls_stream.lock().await;
    stream
        .write_all(market_subscription_payload.as_bytes())
        .await?;
    stream.write_all(b"\r\n").await?;

    Ok(())
}

fn get_date_time(utc_date_time: DateTime<Utc>, b_midnight: bool) -> String {
    if !b_midnight {
        return utc_date_time.to_rfc3339();
    }
    // Create a NaiveDateTime with midnight time
    let date = utc_date_time.date_naive();
    let naive_midnight = NaiveDateTime::new(date, chrono::NaiveTime::from_hms_opt(0, 0, 0).unwrap());
    Utc.from_utc_datetime(&naive_midnight).to_rfc3339()
}

// pub async fn subscribe(
//     tls_stream: Arc<Mutex<TlsStream<TcpStream>>>,
//     mut con: Connection,
// ) -> Result<(), RedisError> {
//     let n_shards = env::var("N_SHARDS")
//         .unwrap_or_else(|_| "1".to_string())
//         .parse::<usize>()
//         .expect("Invalid number of shards");
//     println!("Number of shards: {}", n_shards);

//     // Removing the following line the feed stops working.
//     let _re = Regex::new(r#""mc":\[\{"id":"([0-9]+\.[0-9]+)""#).unwrap();

//     let mut buf = String::new();
//     let mut stream_guard = tls_stream.lock().await;
//     let mut stream_reader = BufReader::new(&mut *stream_guard);

//     loop {
//         let _ = stream_reader.read_line(&mut buf).await;
//         if !buf.contains("mcm") {
//             if !buf.is_empty() {
//                 println!("{}", buf);
//             }
//             buf.clear();
//             continue;
//         }
//         process_buffer(&mut buf, &mut con, n_shards).await;

//         buf.clear();
//     }
// }

pub async fn subscribe(
    tls_stream: Arc<Mutex<TlsStream<TcpStream>>>,
    mut con: Connection,
    state: Arc<AppState>,
) -> Result<(), RedisError> {
    // Retrieve and parse the number of shards
    let n_shards = env::var("N_SHARDS")
        .unwrap_or_else(|_| "1".to_string())
        .parse::<usize>()
        .expect("Invalid number of shards");
    println!("Number of shards: {}", n_shards);

    // Pre-compile the regex to avoid recompilation in every iteration
    let _re = Regex::new(r#""mc":\[\{"id":"([0-9]+\.[0-9]+)""#).unwrap();

    // Lock the TLS stream and create the stream reader
    let mut buf = String::new();
    let mut stream_guard: futures_util::lock::MutexGuard<TlsStream<TcpStream>> =
        tls_stream.lock().await;
    let mut stream_reader = BufReader::new(&mut *stream_guard);

    let _timeout_duration = tokio::time::Duration::from_secs(1 * 60 * 60); // 24 hours
    let _timeout = sleep(_timeout_duration);

    {
        // let mut async_con = state
        //     .redis_client
        //     .get_multiplexed_async_connection()
        //     .await
        //     .unwrap();
        let mut async_con = match state.redis_client.get_multiplexed_async_connection().await {
            Ok(conn) => conn,
            Err(err) => {
                eprintln!("❌ Failed to connect to Redis: {err}");
                std::process::exit(1)
            }
        };

        for i in 0..n_shards {
            let stream_name = get_shard_hash_for(i);
            // Use the DEL command to remove all entries, ignoring errors
            let _: Result<i64, _> = redis::cmd("DEL")
                .arg(stream_name)
                .query_async(&mut async_con)
                .await;
            // match redis::cmd("XTRIM")
            //     .arg(&stream_name)
            //     // .arg("MAXLEN")
            //     .arg("DEL")
            //     .arg(0)
            //     .query_async::<MultiplexedConnection, i64>(&mut async_con)
            //     .await
            // {
            //     Ok(trimmed_count) => {
            //         println!(
            //             "Successfully trimmed {} entries from '{}'",
            //             trimmed_count, stream_name
            //         );
            //     }
            //     Err(e) => {
            //         // Log or ignore the error
            //         eprintln!("Failed to trim stream '{}': {:?}", stream_name, e);
            //     }
            // }
        }
    }
    tokio::select! {
        // _ = timeout => {
        //     println!("Exiting after 1 hours.");
        //     // let _: () = con.publish("shutdown", "ws-rust").expect("Failed to publish message");
        //     match state.redis_client.get_connection() {
        //         Ok(mut con)=>{
        //             con.publish::<&str, &str, i32>("RESTARTING", "ws-rust").expect("Failed to publish message");
        //             std::process::exit(1);
        //         }
        //         Err(_) => std::process::exit(1)
        //     }
        // }
        _ = async {
                loop {
                    let read_timeout = tokio::time::timeout(tokio::time::Duration::from_secs(60), stream_reader.read_line(&mut buf));

                    match read_timeout.await {
                        // Ok(0) => break, // EOF reached
                        Ok(Ok(_)) => {
                            // Process only if the buffer contains the target string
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
                            std::process::exit(1);
                            // break;
                        }
                    Err(_) => {
                        println!("No data for 60 seconds... Exiting...");
                        std::process::exit(1);
                    }
                }
            }
        } => {
            // Loop has finished naturally, exiting.
        }
    }
    Ok(())
}

async fn process_buffer(buf: &mut String, con: &mut Connection, n_shards: usize) {
    let mut start = 0;
    let mut depth = 0;
    let mut in_string = false;

    for (i, c) in buf.char_indices() {
        match c {
            '{' if !in_string => {
                if depth == 0 {
                    start = i;
                }
                depth += 1;
            }
            '}' if !in_string => {
                depth -= 1;
                if depth == 0 {
                    let json_str = &buf[start..=i];
                    let msg = preprocess_json(json_str);
                    match serde_json::from_str::<Message>(&msg) {
                        Ok(message) => {
                            process_message(message, con, n_shards).await;
                        }
                        Err(e) => {
                            println!("{}", msg);
                            println!("Failed to parse JSON message: {}", e);
                        }
                    }
                }
            }
            '"' => {
                if i == 0 || buf.as_bytes()[i - 1] != b'\\' {
                    in_string = !in_string;
                }
            }
            _ => {}
        }
    }
}

// async fn process_message(message: Message, con: &mut Connection, n_shards: usize) {
//     for market_change in message.mc {
//         let serialized =
//             serde_json::to_string(&market_change).expect("Failed to serialize market change");
//         let market_id = format!("bf_{}", &market_change.market_id);
//         let shard_stream = get_shard_stream(&market_id, n_shards);
//         let _: redis::RedisResult<()> = con.xadd(&shard_stream, "*", &[("data", &serialized)]);
//         println!(
//             "{}",
//             if !market_change.img.is_none() && market_change.img.unwrap() {
//                 "F"
//             } else {
//                 "I"
//             }
//         );
//     }
// }

async fn process_message(message: Message, con: &mut Connection, n_shards: usize) {
    for market_change in message.mc {
        // Serialize the market change data
        let serialized = match serde_json::to_string(&market_change) {
            Ok(data) => data,
            Err(e) => {
                eprintln!("Failed to serialize market change: {}", e);
                continue; // Skip this iteration if serialization fails
            }
        };

        let market_id = format!("bf_{}", market_change.market_id);
        let shard_stream = get_shard_stream(&market_id, n_shards);

        // Add to Redis stream and handle potential errors
        let _: redis::RedisResult<()> = con.xadd(&shard_stream, "*", &[("data", &serialized)]);
        // if let _ = con.xadd(&shard_stream, "*", &[("data", &serialized)]) {
        //             eprintln!("Failed to add market change to Redis stream: {}", e);
        //             continue; // Skip this iteration if Redis operation fails
        //         }

        // Print the type of market change based on the 'img' field
        let change_type = match market_change.img {
            Some(true) => "F",
            _ => "I",
        };
        println!("{}", change_type);
    }
}

// async fn subscribe_to_redis_topics(state: Arc<AppState>) {
//     let con = state
//         .redis_client
//         .get_async_connection()
//         .await
//         .unwrap_or_else(|e| {
//             panic!("Failed to get Redis connection: {}", e);
//         });

//     let mut pubsub = con.into_pubsub();

//     // List of topics to subscribe
//     let topics = vec!["BF_CHANGES"];

//     // Subscribe to initial topics
//     for topic in topics.iter().map(|s| s.trim()) {
//         if let Err(e) = pubsub.subscribe(topic).await {
//             eprintln!("Failed to subscribe to topic '{}': {}", topic, e);
//         } else {
//             println!("Subscribed to {}", topic);
//         }
//     }

//     loop {
//         let mut on_message = pubsub.on_message();
//         while let Some(msg) = on_message.next().await {
//             match handle_message(msg).await {
//                 Ok(_) => (),
//                 Err(e) => panic!("Error handling message: {}", e),
//             }
//         }
//     }
// }

// async fn subscribe_to_redis_topics(state: Arc<AppState>) -> Result<(), Box<dyn std::error::Error>> {
//     let con = state.redis_client.get_async_connection().await?;
//     let mut pubsub = con.into_pubsub();

//     // List of topics to subscribe
//     let topics = ["BF_CHANGES"];

//     // Subscribe to initial topics
//     for &topic in &topics {
//         pubsub.subscribe(topic).await?;
//         println!("Subscribed to {}", topic);
//     }

//     // Continuously listen for messages
//     while let Some(msg) = pubsub.on_message().next().await {
//         if let Err(e) = handle_message(msg).await {
//             eprintln!("Error handling message: {}", e);
//         }
//     }

//     Ok(())
// }

async fn subscribe_to_redis_topics(state: Arc<AppState>) -> Result<(), Box<dyn std::error::Error>> {
    // Spawn a blocking task for synchronous Redis pub/sub
    tokio::task::spawn_blocking(move || {
        let mut attempt = 0;
        loop {
            attempt += 1;
            
            match state.redis_client.get_connection() {
                Ok(mut con) => {
                    let mut pubsub = con.as_pubsub();

                    // List of topics to subscribe
                    let topics = ["BF_CHANGES", "RESTARTING"];

                    // Subscribe to initial topics
                    for &topic in &topics {
                        if let Err(e) = pubsub.subscribe(topic) {
                            eprintln!("❌ Failed to subscribe to {}: {}", topic, e);
                            continue;
                        }
                        println!("✅ Subscribed to {}", topic);
                    }

                    // Reset attempt counter on successful connection
                    attempt = 0;
                    println!("🔗 Redis subscription connection established");

                    // Continuously listen for messages
                    loop {
                        match pubsub.get_message() {
                            Ok(msg) => {
                                let payload: Result<String, _> = msg.get_payload();
                                let channel = msg.get_channel_name();
                                
                                match payload {
                                    Ok(payload_str) => {
                                        println!("📨 Received message on channel '{}': {}", channel, payload_str);
                                        
                                        if channel == "BF_CHANGES" {
                                            eprintln!("🔄 BF_CHANGES signal received: {}", payload_str);
                                            eprintln!("💥 Exiting application due to BF_CHANGES signal...");
                                            std::process::exit(0);
                                        } else if channel == "RESTARTING" {
                                            eprintln!("🔄 RESTARTING signal received: {}", payload_str);
                                            eprintln!("💥 Exiting application due to RESTARTING signal...");
                                            std::process::exit(0);
                                        }
                                    }
                                    Err(e) => {
                                        eprintln!("❌ Failed to get payload: {}", e);
                                    }
                                }
                            }
                            Err(e) => {
                                eprintln!("❌ Error receiving message: {}", e);
                                // Break out of the message loop to reconnect
                                break;
                            }
                        }
                    }
                    
                    // If we reach here, the connection was lost
                    eprintln!("⚠️ Redis subscription connection lost, reconnecting...");
                }
                Err(e) => {
                    eprintln!(
                        "❌ Failed to connect to Redis: {}. Retrying... (Attempt {})",
                        e, attempt
                    );

                    // Implement exponential backoff with a maximum delay
                    let delay = (attempt as u64).min(6); // Cap at 64 seconds
                    let backoff_duration = 2u64.pow(delay.try_into().unwrap());
                    println!("⏳ Waiting {} seconds before retry...", backoff_duration);
                    std::thread::sleep(std::time::Duration::from_secs(backoff_duration));
                }
            }
        }
    }).await.map_err(|e| Box::new(e) as Box<dyn std::error::Error>)
}

