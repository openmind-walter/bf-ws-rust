use tokio_tungstenite::{Connector, connect_async_tls_with_config};
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio::time::{sleep, Duration};
use serde::{Deserialize, Serialize};
use futures_util::{StreamExt, SinkExt};
use std::env;
use log::{info, error};
use url::Url; 
use native_tls::TlsConnector;
use native_tls::TlsStream;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Write;
use std::net::TcpStream;
use redis::{Commands, RedisResult};
use redis::RedisError;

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
    // segmentationEnabled: bool,
    // conflateMs: u32,
    // heartbeatMs: u32,
}

#[tokio::main]
async fn main() -> RedisResult<()> {
    env_logger::init();
    subscribe().await;
}

fn connect_betfair_tls_stream() -> Result<TlsStream<TcpStream>, String> {

  let app_key = env::var("BETFAIR_APP_KEY").expect("BETFAIR_APP_KEY not set");
  let session_token = env::var("BETFAIR_SESSION_TOKEN").expect("BETFAIR_SESSION_TOKEN not set");
  let market_id = &"1.230774669";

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
  println!("{}",auth_payload);
  tls_stream.write_all(auth_payload.as_bytes()).unwrap();
  tls_stream.write_all("\r\n".to_string().as_bytes()).unwrap();

  let mut marketIds = Vec::new();
  marketIds.push("1.230774669".to_string());
  let market_subscription_msg = MarketSubscriptionMessage {
      op: "marketSubscription",
      id: 1,
      // marketFilter: MarketFilter { inPlayOnly: true },
      marketFilter: MarketFilter { marketIds: marketIds },
      // segmentationEnabled: false,
      // conflateMs: 0,
      // heartbeatMs: 5000,
  };

  let market_subscription_payload = serde_json::to_string(&market_subscription_msg).unwrap();
  println!("{}",market_subscription_payload);
  tls_stream.write_all(market_subscription_payload.as_bytes()).unwrap();
  tls_stream.write_all("\r\n".to_string().as_bytes()).unwrap();

  return Ok(tls_stream);
}

pub async fn subscribe() -> Result<(), RedisError> {
  let client = redis::Client::open("redis://18.200.237.252:6479/")?;
  let mut con = client.get_connection()?;
  let _: () = con.xtrim("bf_test", redis::streams::StreamMaxlen::Equals(0))?;

  let stream = connect_betfair_tls_stream().unwrap();
  let mut stream_reader = BufReader::new(stream);
  let mut buf = String::new();
  while stream_reader.read_line(&mut buf).unwrap_or(0) > 0 {
      println!("<{}", &buf);
      con.xadd("bf_test", "*", &[("data", buf.clone())])?;
      buf.clear();
  }
  Ok(())
}
