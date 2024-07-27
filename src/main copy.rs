use bf_common_utils::shard_key::get_shard_stream;
use chrono::prelude::*;
use chrono::Duration;
use chrono_tz::Europe::London;
use futures_util::lock::Mutex;
use redis::AsyncCommands;
use redis::Connection;
use redis::RedisError;
use redis::{Commands, RedisResult};
use rustls::pki_types::ServerName;
use rustls::RootCertStore;
use serde::Serialize;
use serde_json::Value;
use std::env;
use std::sync::Arc;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;
use tokio::net::TcpStream;
use tokio_rustls::rustls::ClientConfig;
use tokio_rustls::TlsConnector;
use tokio_rustls::TlsStream;
// use webpki_roots::TLS_SERVER_ROOTS;
use bf_model::full_update::Message;
use serde_json::{Serializer, Value as JsonValue};

#[derive(Serialize, Debug)]
struct AuthenticationMessage<'a> {
    op: &'a str,
    appKey: &'a str,
    session: &'a str,
    id: u64,
}

#[derive(Serialize, Debug)]
pub struct MarketFilter {
    pub marketStartTime: TimeRange,
    pub eventTypeIds: Vec<i32>,
    pub marketBettingTypes: Vec<String>,
    pub turnInPlayEnabled: Option<bool>,
}

#[derive(Serialize, Debug)]
pub struct TimeRange {
    pub from: String,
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
    env_logger::init();

    // Retrieve and parse the token from Redis
    let tls_stream = {
        let redis_fe_url = env::var("REDIS_FE_URL")?;
        let client = redis::Client::open(redis_fe_url)?;
        let mut con = client.get_async_connection().await?;

        let s_token = "betfair_token_quote".to_string();
        let exists: bool = con.exists(&s_token).await?;
        if !exists {
            return Err(format!("Token '{}' does not exist in Redis.", s_token).into());
        }
        let token: Option<String> = con.get(&s_token).await?;
        drop(con);
        let betfair = &serde_json::from_str::<Value>(&token.unwrap())?[0];
        Arc::new(Mutex::new(
            connect_betfair_tls_stream(betfair.clone()).await?,
        ))
    };

    // Connect to Betfair and create a TLS stream
    let redis_be_url = env::var("REDIS_BE_URL")?;
    let client = redis::Client::open(redis_be_url)?;
    let mut con = client.get_connection()?;

    // Spawn the market subscription handler
    tokio::spawn(handle_market_subscriptions(tls_stream.clone()));

    // Run the subscription task
    subscribe(tls_stream.clone(), &mut con).await?;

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
        .unwrap_or_else(|_| "1".to_string()) // Default to "10" if not set
        .parse::<u32>()
        .unwrap_or(10);

    let event_type_ids: Vec<i32> = env::var("WS_EVENT_TYPE_IDS")
        .unwrap_or_else(|_| "7".to_string()) // Default to this set if not set  7,4,2,1,
        .split(',')
        .filter_map(|s| s.parse::<i32>().ok()) // Convert each part to an i32
        .collect();

    println!("Event Type ids {:?}", event_type_ids);

    let market_subscription_msg: MarketSubscriptionMessage = MarketSubscriptionMessage {
        op: "marketSubscription",
        id: 1,
        // eventTypeId: 7,
        marketFilter: MarketFilter {
            marketStartTime: {
                TimeRange {
                    from: get_uk_date_time(Utc::now()),
                    to: get_uk_date_time(Utc::now() + Duration::days(3)),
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
        segmentationEnabled: true,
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

fn get_uk_date_time(utc_date_time: DateTime<Utc>) -> String {
    utc_date_time.with_timezone(&London).to_rfc3339()
}

async fn connect_betfair_tls_stream(betfair: Value) -> Result<TlsStream<TcpStream>, String> {
    let app_key = betfair
        .get("app_key")
        .and_then(Value::as_str)
        .ok_or("Missing app_key")?
        .to_string();
    let session = betfair
        .get("token")
        .and_then(Value::as_str)
        .ok_or("Missing token")?
        .to_string();

    let auth_msg = AuthenticationMessage {
        op: "authentication",
        appKey: &app_key,
        session: &session,
        id: 1,
    };

    println!("TLS connect starting");
    let root_store = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.into(),
    };

    let client_config = ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();

    let tls_config = Arc::new(client_config);
    let connector = TlsConnector::from(tls_config);

    let tcp_stream = TcpStream::connect("stream-api.betfair.com:443")
        .await
        .map_err(|e| e.to_string())?;
    let domain = ServerName::try_from("stream-api.betfair.com").map_err(|e| e.to_string())?;

    let mut tls_stream = connector
        .connect(domain, tcp_stream)
        .await
        .map_err(|e| e.to_string())?;

    let auth_payload = serde_json::to_string(&auth_msg).map_err(|e| e.to_string())?;
    println!("{}", auth_payload);

    tls_stream
        .write_all(auth_payload.as_bytes())
        .await
        .map_err(|e| e.to_string())?;
    tls_stream
        .write_all(b"\r\n")
        .await
        .map_err(|e| e.to_string())?;

    Ok(tokio_rustls::TlsStream::Client(tls_stream))
}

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
    con: &mut Connection,
) -> Result<(), RedisError> {
    // let bDebug = true;
    // let stream_name = env::var("STREAM_NAME").unwrap_or_default();
    // let stream = stream_name.clone();
    let n_shards = env::var("N_SHARDS")
        .unwrap_or_else(|_| "1".to_string())
        .parse::<usize>()
        .expect("Invalid number of shards");
    println!("Number of shards: {}", n_shards);

    // let _: () = con.xtrim("bf_test_v2", redis::streams::StreamMaxlen::Equals(0))?;
    // con.xtrim("bf_test_v2", redis::streams::StreamMaxlen::Equals(0))?;

    // let re = Regex::new(r#""mc":\[\{"id":"([0-9]+\.[0-9]+)""#).unwrap();

    let mut buf = String::new();
    let mut stream_guard = tls_stream.lock().await;
    let mut stream_reader = BufReader::new(&mut *stream_guard);

    loop {
        let _ = stream_reader.read_line(&mut buf).await;
        if buf.contains("FAILURE") {
            panic!("{}", &buf);
        }
        if !buf.contains("mcm") {
            if !buf.is_empty() {
                println!("{}", buf);
            }
            buf.clear();
            continue;
        }
        println!("Processing {}", &buf);
        // process_buffer(&mut buf, &mut con, n_shards).await;
        // let id = extract_next_mc_id(&buf, &re).unwrap_or("ID not found".to_string());

        // let current_stream_name = if !stream_name.is_empty() {
        //     &stream_name
        // } else {
        //     &get_stream_name(&id)
        // };

        // let data = format!("[{}]", &buf);
        // let v = serde_json::from_str::<JsonValue>(&data).unwrap();
        // // let v = serde_json::to_value(&data).unwrap();
        // println!("<<{}", v);
        // let va = v.as_array().unwrap();
        // println!("**{}", va.len());
        // println!("<{}", &buf);

        // if !bDebug {
        //     let _ = con.xadd::<_, _, _, String, String>(
        //         // "bf_test_v2",
        //         &get_shard_stream(&id, n_shards),
        //         "*",
        //         &[("data", buf.clone())],
        //     );
        // }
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
                    match serde_json::from_str::<Message>(json_str) {
                        Ok(message) => {
                            process_message(message, con, n_shards).await;
                        }
                        Err(e) => {
                            println!("Failed to parse JSON message: {}", e);
                            println!("{}", json_str);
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
    println!("Received message with clk: {}", message.clk);
    for market_change in message.mc {
        let serialized =
            serde_json::to_string(&market_change).expect("Failed to serialize market change");
        let shard_stream = get_shard_stream(&market_change.market_id, n_shards);
        let _: redis::RedisResult<()> = con.xadd(&shard_stream, "*", &[("data", &serialized)]);
        println!(
            "Processing market change with id: {}",
            market_change.market_id
        );
    }
}
