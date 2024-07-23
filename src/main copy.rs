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
  //   "bf_username": "AuExchCo",
  //   "token": "j2m7GDa3AGCFSiDtL8H3HFQSQaI3TxS4BLCWHYTiYxM=",
  //   "app_key": "IUVl3raqjcnZaYI7"
  // }
    
  //   let app_key = env::var("BETFAIR_APP_KEY").expect("BETFAIR_APP_KEY not set");
  //   let session_token = env::var("BETFAIR_SESSION_TOKEN").expect("BETFAIR_SESSION_TOKEN not set");

    
  //   // let app_key = "IUVl3raqjcnZaYI7"
  //   // let token = "j2m7GDa3AGCFSiDtL8H3HFQSQaI3TxS4BLCWHYTiYxM"
  //   let url = url::Url::parse("wss://stream-api.betfair.com:443").unwrap();
  //   let url_str = url.to_string();
  //   // let (ws_stream, _) = connect_async_tls_with_config(&url_str,None, true, Some(connector)).await.expect("Failed to connect");


  //   let connector = TlsConnector::new().unwrap();
  //   let  tcp_stream = match TcpStream::connect(&"stream-api.betfair.com:443") {
  //     Ok(stream) => stream,
  //     Err(e) => return Err(e.to_string()),
  //   };

  //   let mut tls_stream = match connector.connect(&"stream-api.betfair.com", tcp_stream) {
  //       Ok(stream) => stream,
  //       Err(e) => return Err(e.to_string()),
  //   };


  //   info!("WebSocket connected");

  //   let (mut write, mut read) = tls_stream.split();

    // // Authenticate
    // let auth_msg = AuthenticationMessage {
    //     op: "authentication",
    //     appKey: &app_key,
    //     session: &session_token,
    //     id: 1,
    // };

  //   let auth_payload = serde_json::to_string(&auth_msg).unwrap();
  //   write.send(Message::Text(auth_payload)).await.unwrap();
  //   info!("Authentication message sent");

  //   // Handle incoming messages
  //   tokio::spawn(async move {
  //       while let Some(msg) = read.next().await {
  //           match msg {
  //               Ok(Message::Text(text)) => {
  //                   info!("Received: {}", text);
  //               }
  //               Ok(Message::Binary(bin)) => {
  //                   info!("Received binary data: {:?}", bin);
  //               }
  //               Ok(Message::Close(close_frame)) => {
  //                   info!("Connection closed: {:?}", close_frame);
  //                   break;
  //               }
  //               Err(e) => {
  //                   error!("Error receiving message: {}", e);
  //                   break;
  //               }
  //               _ => {}
  //           }
  //       }
  //   });

  //  // Subscribe to in-play markets
  //  let market_subscription_msg = MarketSubscriptionMessage {
  //       // id: 2,
  //       op: "marketSubscription",
  //       marketFilter: MarketFilter { inPlayOnly: true },
  //       segmentationEnabled: false,
  //       conflateMs: 0,
  //       heartbeatMs: 5000,
  //   };

  //   let market_subscription_payload = serde_json::to_string(&market_subscription_msg).unwrap();
  //   write.send(Message::Text(market_subscription_payload)).await.unwrap();
  //   info!("Market subscription message sent");

    subscribe().await;
    // Simulate doing other work, keeping the connection alive
    loop {
        sleep(Duration::from_secs(10)).await;
    }
}


fn connect_betfair_tls_stream() -> Result<TlsStream<TcpStream>, String> {

  let app_key = env::var("BETFAIR_APP_KEY").expect("BETFAIR_APP_KEY not set");
  let session_token = env::var("BETFAIR_SESSION_TOKEN").expect("BETFAIR_SESSION_TOKEN not set");
  let market_id = &"1.230774669";

  // let auth_msg = format!(
  //     "{{\"op\": \"authentication\",\"id\":1, \"appKey\": \"{}\", \"session\": \"{}\"}}\r\n",
  //     &app_key, &session_token
  // );
  // println!("{}", auth_msg);

  // let sub_msg = format!(
  //     "{{\"op\":\"marketSubscription\",\"id\":1,\"marketFilter\":{{\"marketIds\":[\"{}\"]}}}}\r\n",
  //     &market_id
  // );

  // Authenticate
  let auth_msg = AuthenticationMessage {
    op: "authentication",
    appKey: &app_key,
    session: &session_token,
    id: 1,
};

  // println!("{}", sub_msg);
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


  // tls_stream.write_all(auth_msg.as_bytes()).unwrap();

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

  // write.send(Message::Text(market_subscription_payload)).await.unwrap();
  info!("Market subscription message sent");

  // tls_stream.write_all(sub_msg.as_bytes()).unwrap();

  return Ok(tls_stream);
}

pub async fn subscribe() -> Result<(), RedisError> {
  // let market_id = &cfg.market_id;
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
