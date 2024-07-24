use bf_model::stream_key::get_stream_name;
use chrono::prelude::*;
use chrono::Duration;
use chrono_tz::Europe::London;
use native_tls::TlsConnector;
use native_tls::TlsStream;
use redis::Connection;
use redis::RedisError;
use redis::{Commands, RedisResult};
use regex::Regex;
use serde::Serialize;
use serde_json::Value;
use std::env;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Write;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::Mutex;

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
    pub eventTypeIds: Vec<u32>,
    pub marketBettingTypes: Vec<String>,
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
    pub eventTypeId: u32,
    pub marketFilter: MarketFilter,
    pub fromCurrency: String,
    pub numberOfMarketId: u32,
    pub targetCurrency: String,
    pub streamingConflateRate: u32,
    pub streamingHartbeatRate: u32,
}

#[tokio::main]
async fn main() -> RedisResult<()> {
    env_logger::init();
    let mut token: String = "".to_string();
    {
        let redis_fe_url = env::var("REDIS_FE_URL").expect("REDIS_FE_URL not set");
        let client = redis::Client::open(redis_fe_url)?;
        let mut con = client.get_connection()?;
        let s_token = "betfair_token_quote".to_string();
        // let token = Some(con.get("betfair_token_quote".to_string()).unwrap());
        let exists: bool = con.exists(s_token.clone()).unwrap();
        if !exists {
            eprintln!("Token '{}' does not exist in Redis.", s_token);
            return Ok(());
        }
        token = con.get(s_token).unwrap();
    }
    let betfair = &serde_json::from_str::<Value>(&token).unwrap()[0];

    let redis_be_url = env::var("REDIS_BE_URL").expect("REDIS_BE_URL not set");
    let client = redis::Client::open(redis_be_url)?;
    let mut con = client.get_connection()?;

    // let value: String = con.get("betfair_token_quote".to_string()).?;
    // println!("{}", value);
    let tls_stream = Arc::new(Mutex::new(
        connect_betfair_tls_stream(betfair.clone()).unwrap(),
    ));

    // Spawn the market subscription handler
    tokio::spawn(handle_market_subscriptions(tls_stream.clone()));
    let _ = subscribe(tls_stream.clone(), con).await;
    Ok(())
}

async fn handle_market_subscriptions(
    // mut rx: mpsc::UnboundedReceiver<String>,
    tls_stream: Arc<Mutex<TlsStream<TcpStream>>>,
) -> RedisResult<()> {
    println!("Waiting for Subscripition");
    // let mut subscribed_markets = vec!["1.230774669".to_string()];
    // let mut subscribed_markets: HashSet<String> = HashSet::new();
    // subscribed_markets.insert("1.230774669".to_string());
    // let market_ids_vec: Vec<String> = subscribed_markets.iter().cloned().collect();
    let allowd_betting_types: Vec<String> = vec![
        "ODDS".to_string(),
        "ASIAN_HANDICAP_SINGLE_LINE".to_string(),
        "LINE".to_string(),
    ];

    let market_subscription_msg = MarketSubscriptionMessage {
        op: "marketSubscription",
        id: 1,
        eventTypeId: 7,
        marketFilter: MarketFilter {
            marketStartTime: {
                TimeRange {
                    from: get_uk_date_time(Utc::now()),
                    to: get_uk_date_time(Utc::now() + Duration::days(3)),
                }
            },
            eventTypeIds: vec![7],
            marketBettingTypes: allowd_betting_types,
            // marketIds: market_ids_vec,
        },
        fromCurrency: "GBP".to_owned(),
        numberOfMarketId: 10,
        targetCurrency: "USD".to_owned(),
        streamingConflateRate: 500,
        streamingHartbeatRate: 35000,
    };
    let market_subscription_payload = serde_json::to_string(&market_subscription_msg).unwrap();
    println!("{}", market_subscription_payload);
    let mut stream = tls_stream.lock().unwrap();
    stream
        .write_all(market_subscription_payload.as_bytes())
        .unwrap();
    stream.write_all("\r\n".to_string().as_bytes()).unwrap();

    Ok(())
}

fn get_uk_date_time(utc_date_time: DateTime<Utc>) -> String {
    utc_date_time.with_timezone(&London).to_rfc3339()
}

fn connect_betfair_tls_stream(betfair: Value) -> Result<TlsStream<TcpStream>, String> {
    // let app_key = env::var("BETFAIR_APP_KEY").expect("BETFAIR_APP_KEY not set");
    // let session_token = env::var("BETFAIR_SESSION_TOKEN").expect("BETFAIR_SESSION_TOKEN not set");

    let app_key = format!("{}", betfair.get("app_key").unwrap().as_str().unwrap());
    let session = format!("{}", betfair.get("token").unwrap().as_str().unwrap());
    // Authenticate
    let auth_msg = AuthenticationMessage {
        op: "authentication",
        appKey: &app_key,
        session: &session,
        id: 1,
    };

    // println!("{:?}", auth_msg);
    // if auth_msg.id == 1 {
    //     panic!("Test");
    // }
    println!("TLS connect starting");

    let connector = TlsConnector::new().unwrap();
    let tcp_stream = match TcpStream::connect(&"stream-api.betfair.com:443") {
        Ok(stream) => stream,
        Err(e) => return Err(e.to_string()),
    };
    let mut tls_stream = match connector.connect(&"stream-api.betfair.com", tcp_stream) {
        Ok(stream) => stream,
        Err(e) => return Err(e.to_string()),
    };

    let auth_payload = serde_json::to_string(&auth_msg).unwrap();
    println!("{}", auth_payload);
    tls_stream.write_all(auth_payload.as_bytes()).unwrap();
    tls_stream.write_all("\r\n".to_string().as_bytes()).unwrap();

    return Ok(tls_stream);
}

fn extract_next_mc_id(data: &str, re: &Regex) -> Option<String> {
    // Regex to find the id next to "mc":[
    if let Some(captures) = re.captures(data) {
        if let Some(id) = captures.get(1) {
            return Some(id.as_str().to_string());
        }
    }
    None
}
pub async fn subscribe(
    tls_stream: Arc<Mutex<TlsStream<TcpStream>>>,
    mut con: Connection,
) -> Result<(), RedisError> {
    let single_stream = env::var("SINGLE_STREAM").unwrap_or_else(|_| "".to_string());
    let stream = single_stream.clone();

    let _: () = con.xtrim("bf_test_v2", redis::streams::StreamMaxlen::Equals(0))?;

    let mut buf = String::new();
    let mut stream_guard = tls_stream.lock().unwrap();
    let mut stream_reader = BufReader::new(&mut *stream_guard);
    let re = Regex::new(r#""mc":\[\{"id":"([0-9]+\.[0-9]+)""#).unwrap();

    loop {
        stream_reader.read_line(&mut buf).unwrap();
        if buf.contains("mcm") == false {
            if !buf.is_empty() {
                println!("{}", buf);
            }
            buf.clear();
            continue;
        }
        let id = extract_next_mc_id(&buf, &re).unwrap_or("ID not found".to_string());

        let stream_name = if !stream.clone().is_empty() {
            stream.clone()
        } else {
            get_stream_name(&id)
        };

        println!("<{}", &buf);

        let _ = con.xadd::<&str, &str, &str, String, String>(
            // "bf_test_v2",
            &stream_name,
            "*",
            &[("data", buf.clone())],
        );
        buf.clear();
    }
}
