use bf_common_utils::get_bf_auth::{connect_betfair_tls_stream, get_bf_auth};
use bf_common_utils::shard_key::get_shard_stream;
use bf_model::full_update::preprocess_json;
use chrono::prelude::*;
use chrono::Duration;
// use chrono_tz::GMT::UTC;
use futures_util::lock::Mutex;
use futures_util::StreamExt;
//use redis::AsyncCommands;
// use redis::Connection;
// use redis::RedisError;
use redis::{Commands, Connection, RedisError, RedisResult};
use regex::Regex;
// use rustls::pki_types::ServerName;
// use rustls::RootCertStore;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
// use tokio_rustls::TlsConnector;
// use rustls::ClientConfig;
use serde::Serialize;
use std::env;
use std::sync::Arc;
use tokio::net::TcpStream;
// use tokio_rustls::rustls::ClientConfig;
use tokio_rustls::TlsStream;
// use webpki_roots::TLS_SERVER_ROOTS;
use bf_model::full_update::Message;
use tokio::time::sleep;

#[derive(Clone)]
struct AppState {
    redis_client: redis::Client,
}

// #[derive(Serialize, Debug)]
// struct AuthenticationMessage<'a> {
//     op: &'a str,
//     appKey: &'a str,
//     session: &'a str,
//     id: u64,
// }

#[derive(Serialize, Debug)]
pub struct MarketFilter {
    pub marketStartTime: TimeRange,
    pub eventTypeIds: Vec<i32>,
    pub marketBettingTypes: Vec<String>,
    pub turnInPlayEnabled: Option<bool>,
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
    pub fromCurrency: String,
    pub numberOfMarketId: u32,
    pub targetCurrency: String,
    pub streamingConflateRate: u32,
    pub streamingHartbeatRate: u32,
    pub segmentationEnabled: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // env_logger::init();

    let bf_stream_server = env::var("BF_STREAM_SERVER").expect("BF_STREAM_SERVER not defined");

    let bf_rest_server_url =
        env::var("BF_REST_SERVER_URL").expect("BF_REST_SERVER_URL not defined");

    // TODO: change to quote
    let bf_account = "";

    let credentials = get_bf_auth(bf_account.to_string(), bf_rest_server_url.to_owned()).await;
    if credentials.is_none() {
        panic!("Credentials Not Found {:?}", bf_account);
    }
    // Retrieve and parse the token from Redis
    let tls_stream = Arc::new(Mutex::new(
        connect_betfair_tls_stream(credentials.unwrap(), bf_stream_server).await?,
    ));

    // Connect to Betfair and create a TLS stream
    let redis_be_url = env::var("REDIS_BE_URL")?;
    // let client = redis::Client::open(redis_be_url.to_string())?;

    // let redis_fe_url = env::var("REDIS_FE_URL")?;
    // let con = client.get_connection()?;

    let redis_be_client = redis::Client::open(redis_be_url).unwrap();
    let state = Arc::new(AppState {
        redis_client: redis_be_client,
    });

    // Clone the state and spawn the subscribe_to_redis_topics task
    let state_clone = Arc::clone(&state);
    tokio::spawn(async move {
        subscribe_to_redis_topics(state_clone).await;
    });

    sleep(tokio::time::Duration::from_secs(2)).await;

    tokio::spawn(handle_market_subscriptions(tls_stream.clone()));

    // Run the subscription task
    let redis_fe_url = env::var("REDIS_BE_URL")?;
    let redis_fe_client = redis::Client::open(redis_fe_url).unwrap();
    let con = redis_fe_client.get_connection()?;

    subscribe(tls_stream.clone(), con).await?;

    Ok(())
}

async fn handle_market_subscriptions(
    // mut rx: mpsc::UnboundedReceiver<String>,
    tls_stream: Arc<Mutex<TlsStream<TcpStream>>>,
) -> RedisResult<()> {
    println!("Waiting for Subscripition");
    let allowd_betting_types: Vec<String> = vec![
        "ODDS".to_string(),
        "ASIAN_HANDICAP_SINGLE_LINE".to_string(),
        "LINE".to_string(),
    ];

    let max_markets = env::var("WS_MAX_MARKETS")
        .unwrap_or_else(|_| "10".to_string()) // Default to "10" if not set
        .parse::<u32>()
        .unwrap_or(10);

    let event_type_ids: Vec<i32> = env::var("WS_EVENT_TYPE_IDS")
        .unwrap_or_else(|_| "7".to_string()) // Default to this set if not set  7,4,2,1,
        .split(',')
        .filter_map(|s| s.parse::<i32>().ok()) // Convert each part to an i32
        .collect();

    println!("MarketIds {:?}", event_type_ids);

    let market_subscription_msg: MarketSubscriptionMessage = MarketSubscriptionMessage {
        op: "marketSubscription",
        id: 1,
        // eventTypeId: 7,
        marketFilter: MarketFilter {
            marketStartTime: {
                TimeRange {
                    // from: get_date_time(Utc::now(), true),
                    to: get_date_time(Utc::now() + Duration::days(3), false),
                }
            },
            eventTypeIds: event_type_ids,
            marketBettingTypes: allowd_betting_types,
            turnInPlayEnabled: Some(true),
            // marketIds: market_ids_vec,
        },
        fromCurrency: "GBP".to_owned(),
        numberOfMarketId: max_markets,
        targetCurrency: "USD".to_owned(),
        streamingConflateRate: 500,
        streamingHartbeatRate: 35000,
        segmentationEnabled: false,
    };
    let market_subscription_payload = serde_json::to_string(&market_subscription_msg).unwrap();
    println!("{}", market_subscription_payload);
    let mut stream = tls_stream.lock().await;
    let _ = stream
        .write_all(market_subscription_payload.as_bytes())
        .await;
    let _ = stream.write_all("\r\n".to_string().as_bytes()).await;

    Ok(())
}

fn get_date_time(utc_date_time: DateTime<Utc>, b_midnight: bool) -> String {
    if !b_midnight {
        return utc_date_time.to_rfc3339();
    }
    // Create a NaiveDateTime with midnight time
    let date = utc_date_time.date_naive();
    let naive_midnight = NaiveDateTime::new(date, chrono::NaiveTime::from_hms(0, 0, 0));
    DateTime::<Utc>::from_utc(naive_midnight, Utc).to_rfc3339()
}

// async fn connect_betfair_tls_stream(betfair: Value) -> Result<TlsStream<TcpStream>, String> {
//     let app_key = betfair
//         .get("app_key")
//         .and_then(Value::as_str)
//         .ok_or("Missing app_key")?
//         .to_string();
//     let session = betfair
//         .get("token")
//         .and_then(Value::as_str)
//         .ok_or("Missing token")?
//         .to_string();

//     let auth_msg = AuthenticationMessage {
//         op: "authentication",
//         appKey: &app_key,
//         session: &session,
//         id: 1,
//     };

//     println!("TLS connect starting");
//     let root_store = RootCertStore {
//         roots: webpki_roots::TLS_SERVER_ROOTS.into(),
//     };

//     let client_config = ClientConfig::builder()
//         .with_root_certificates(root_store)
//         .with_no_client_auth();

//     let tls_config = Arc::new(client_config);
//     let connector = TlsConnector::from(tls_config);

//     let tcp_stream = TcpStream::connect("stream-api.betfair.com:443")
//         .await
//         .map_err(|e| e.to_string())?;
//     let domain = ServerName::try_from("stream-api.betfair.com").map_err(|e| e.to_string())?;

//     let mut tls_stream = connector
//         .connect(domain, tcp_stream)
//         .await
//         .map_err(|e| e.to_string())?;

//     let auth_payload = serde_json::to_string(&auth_msg).map_err(|e| e.to_string())?;
//     println!("{}", auth_payload);

//     tls_stream
//         .write_all(auth_payload.as_bytes())
//         .await
//         .map_err(|e| e.to_string())?;
//     tls_stream
//         .write_all(b"\r\n")
//         .await
//         .map_err(|e| e.to_string())?;

//     Ok(tokio_rustls::TlsStream::Client(tls_stream))
// }

// fn extract_next_mc_id(data: &str, re: &Regex) -> Option<String> {
//     re.captures(data)
//         .and_then(|caps| caps.get(1).map(|id| id.as_str().to_string()))
// }

// fn extract_next_mc_id(data: &str, re: &Regex) -> Option<String> {
//     // Regex to find the id next to "mc":[
//     if let Some(captures) = re.captures(data) {
//         if let Some(id) = captures.get(1) {
//             return Some(id.as_str().to_string());
//         }
//     }
//     None
// }

pub async fn subscribe(
    tls_stream: Arc<Mutex<TlsStream<TcpStream>>>,
    mut con: Connection,
) -> Result<(), RedisError> {
    let n_shards = env::var("N_SHARDS")
        .unwrap_or_else(|_| "1".to_string())
        .parse::<usize>()
        .expect("Invalid number of shards");
    println!("Number of shards: {}", n_shards);

    // Removing the following line the feed stops working.
    let _re = Regex::new(r#""mc":\[\{"id":"([0-9]+\.[0-9]+)""#).unwrap();

    let mut buf = String::new();
    let mut stream_guard = tls_stream.lock().await;
    let mut stream_reader = BufReader::new(&mut *stream_guard);

    loop {
        let _ = stream_reader.read_line(&mut buf).await;
        if !buf.contains("mcm") {
            if !buf.is_empty() {
                println!("{}", buf);
            }
            buf.clear();
            continue;
        }
        process_buffer(&mut buf, &mut con, n_shards).await;

        buf.clear();
    }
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

async fn process_message(message: Message, con: &mut Connection, n_shards: usize) {
    for market_change in message.mc {
        let serialized =
            serde_json::to_string(&market_change).expect("Failed to serialize market change");
        let market_id = format!("bf_{}", &market_change.market_id);
        let shard_stream = get_shard_stream(&market_id, n_shards);
        let _: redis::RedisResult<()> = con.xadd(&shard_stream, "*", &[("data", &serialized)]);
        println!(
            "{}",
            if !market_change.img.is_none() && market_change.img.unwrap() {
                "F"
            } else {
                "I"
            }
        );
        // println!(
        //     "market_id: {} {}",
        //     market_change.market_id,
        //     if !market_change.img.is_none() && market_change.img.unwrap() {
        //         "Full"
        //     } else {
        //         "Inc"
        //     }
        // );
    }
}

async fn subscribe_to_redis_topics(state: Arc<AppState>) {
    let con = state
        .redis_client
        .get_async_connection()
        .await
        .unwrap_or_else(|e| {
            panic!("Failed to get Redis connection: {}", e);
        });

    let mut pubsub = con.into_pubsub();

    // List of topics to subscribe
    let topics = vec!["BF_CHANGES"];

    // Subscribe to initial topics
    for topic in topics.iter().map(|s| s.trim()) {
        if let Err(e) = pubsub.subscribe(topic).await {
            eprintln!("Failed to subscribe to topic '{}': {}", topic, e);
        } else {
            println!("Subscribed to {}", topic);
        }
    }

    loop {
        let mut on_message = pubsub.on_message();
        while let Some(msg) = on_message.next().await {
            match handle_message(msg).await {
                Ok(_) => (),
                Err(e) => panic!("Error handling message: {}", e),
            }
        }
    }
}

async fn handle_message(msg: redis::Msg) -> Result<(), String> {
    let payload: String = msg
        .get_payload()
        .map_err(|e| format!("Failed to get payload: {}", e))?;
    let channel = msg.get_channel_name();

    if channel == "BF_CHANGES" {
        eprintln!("BF_CHANGES {} {}", channel, payload);
        panic!("Exiting...due to BF_CHANGES");
    }

    Ok(())
}
