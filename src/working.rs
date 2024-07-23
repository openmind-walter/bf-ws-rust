// use futures_util::{SinkExt, StreamExt};
// use log::{error, info};
use native_tls::TlsConnector;
use native_tls::TlsStream;
use redis::RedisError;
use redis::{Commands, RedisResult};
use serde::Serialize;
use std::collections::HashSet;
use std::env;
use std::io::BufReader;
use std::io::Write;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::Mutex;
// use tokio::process;
use std::io::BufRead;
use tokio::sync::mpsc;
use tokio::task;
use tokio::time::{sleep, Duration};

#[derive(Serialize)]
struct AuthenticationMessage<'a> {
    op: &'a str,
    appKey: &'a str,
    session: &'a str,
    id: u64,
}

#[derive(Serialize)]
struct MarketFilter {
    marketIds: Vec<String>,
}

#[derive(Serialize)]
struct MarketSubscriptionMessage<'a> {
    op: &'a str,
    id: u64,
    marketFilter: MarketFilter,
    fromCurrency: &'a str,
    numberOfMarketId: i32,
    targetCurrency: &'a str,
    allowdBettingTypes: Vec<String>, // "ODDS","ASIAN_HANDICAP_SINGLE_LINE","LINE"],
    streamingConflateRate: i32,
    streamingHartbeatRate: i32,
}

#[tokio::main]
async fn main() -> RedisResult<()> {
    env_logger::init();

    let (tx, rx) = mpsc::unbounded_channel();

    let tls_stream = Arc::new(Mutex::new(connect_betfair_tls_stream().unwrap()));

    // Spawn the market subscription handler
    tokio::spawn(handle_market_subscriptions(rx, tls_stream.clone()));

    // Call the subscribe function
    subscribe(tx, tls_stream.clone()).await?;

    // // Spawn a task to run the subscribe function concurrently
    // let subscribe_handle = {
    //     // let tls_stream = tls_stream.clone();
    //     task::spawn(subscribe(tx, tls_stream.clone()))
    // };

    // // Main loop
    // let print_logic = task::spawn(async move {
    //     loop {
    //         println!("Other logic");
    //         sleep(Duration::from_secs(10)).await;
    //     }
    // });

    // // Handle market subscriptions
    // let handle_market_subscriptions =
    //     { task::spawn(handle_market_subscriptions(rx, tls_stream.clone())) };

    // // Await the tasks to finish (they won't in this case)
    // let _ = print_logic.await;
    // let _ = handle_market_subscriptions.await;
    // let _ = subscribe_handle.await;
    Ok(())
}

async fn handle_market_subscriptions(
    mut rx: mpsc::UnboundedReceiver<String>,
    tls_stream: Arc<Mutex<TlsStream<TcpStream>>>,
) -> RedisResult<()> {
    println!("Waiting for Subscribition");
    // let mut subscribed_markets = vec!["1.230774669".to_string()];
    let mut subscribed_markets: HashSet<String> = HashSet::new();
    subscribed_markets.insert("1.230774669".to_string());
    let market_ids_vec: Vec<String> = subscribed_markets.iter().cloned().collect();
    let mut u_id: u64 = 2;
    let mut market_subscription_msg = MarketSubscriptionMessage {
        op: "marketSubscription",
        id: u_id,
        marketFilter: MarketFilter {
            marketIds: market_ids_vec,
        },
        fromCurrency: "GBP",
        numberOfMarketId: 50,
        targetCurrency: "USD",
        allowdBettingTypes: vec![
            "ODDS".to_string(),
            "ASIAN_HANDICAP_SINGLE_LINE".to_string(),
            "LINE".to_string(),
        ],
        streamingConflateRate: 0,
        streamingHartbeatRate: 35000,
    };
    while let Some(market_id) = rx.recv().await {
        println!("Recd {}", market_id);
        let mut new_markets: HashSet<String> = HashSet::new();
        new_markets.insert(market_id);
        subscribed_markets.extend(new_markets);
        {
            let market_ids_vec: Vec<String> = subscribed_markets.iter().cloned().collect();
            println!("Markets {:?}", market_ids_vec);
            u_id = u_id + 1;
            market_subscription_msg.id = u_id;
            market_subscription_msg.marketFilter = MarketFilter {
                marketIds: market_ids_vec.clone(),
            };
            let market_subscription_payload =
                serde_json::to_string(&market_subscription_msg).unwrap();
            println!("{}", market_subscription_payload);
            let mut stream = tls_stream.lock().unwrap();
            stream
                .write_all(market_subscription_payload.as_bytes())
                .unwrap();
            stream.write_all("\r\n".to_string().as_bytes()).unwrap();
        }
    }
    println!("End Waiting for Subscribition");
    Ok(())
}

fn connect_betfair_tls_stream() -> Result<TlsStream<TcpStream>, String> {
    let app_key = env::var("BETFAIR_APP_KEY").expect("BETFAIR_APP_KEY not set");
    let session_token = env::var("BETFAIR_SESSION_TOKEN").expect("BETFAIR_SESSION_TOKEN not set");

    // Authenticate
    let auth_msg = AuthenticationMessage {
        op: "authentication",
        appKey: &app_key,
        session: &session_token,
        id: 1,
    };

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

pub async fn subscribe(
    tx: mpsc::UnboundedSender<String>,
    tls_stream: Arc<Mutex<TlsStream<TcpStream>>>,
) -> Result<(), RedisError> {
    let redis_be_url = env::var("REDIS_BE_URL").expect("REDIS_BE_URL not set");

    let client = redis::Client::open(redis_be_url)?;
    let mut con = client.get_connection()?;
    let _: () = con.xtrim("bf_test", redis::streams::StreamMaxlen::Equals(0))?;

    let mut rcon = client.get_connection().unwrap();
    let mut pubsub = rcon.as_pubsub();

    // let mut pubsub = client.get_async_connection().await?.into_pubsub();
    pubsub.subscribe("TOPIC_LIST")?;

    tokio::spawn(async move {
        loop {
            let mut buf = String::new();
            {
                let mut stream_guard = tls_stream.lock().unwrap();
                let mut stream_reader = BufReader::new(&mut *stream_guard);
                stream_reader.read_line(&mut buf).unwrap();
            }
            if buf.contains("mcm") == false {
                continue;
            }
            println!("<{}", &buf);
            let _ = con.xadd::<&str, &str, &str, String, String>(
                "bf_test",
                "*",
                &[("data", buf.clone())],
            );
            buf.clear();
        }
    });

    println!("Sending 1.2...");
    let _ = tx.send("1.230774669".to_string());
    println!("End Sending 1.2...");

    println!("Waiting for a marketId");
    while let Ok(msg) = pubsub.get_message() {
        let payload: String = msg.get_payload().unwrap();
        // let s: String = format!("{}\r\n", payload);
        println!("Received market id: {}", payload);
        let _ = tx.send(payload);
    }

    Ok(())
}
