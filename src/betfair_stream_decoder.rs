use serde_json::Value;
use std::collections::HashMap;

type CurrencyRate = f64;
type OpMcm = fn(market_subscription_message: &MarketChangeMessage, deltas: &Vec<String>);
type OpStatus = fn(status_message: &StatusMessage);
type OpConnection = fn(connection_message: &ConnectionMessage);
type OpHeartbeat = fn();

#[derive(Clone)]
struct MarketCache;

#[derive(Clone, Deserialize)]
struct Message {
    op: String,
    #[serde(flatten)]
    rest: HashMap<String, Value>, // Use to capture other fields
}

#[derive(Clone, Deserialize)]
struct ConnectionMessage;

#[derive(Clone, Deserialize)]
struct StatusMessage;

#[derive(Clone, Deserialize)]
struct MarketChangeMessage {
    ct: Option<String>,
    #[serde(flatten)]
    rest: HashMap<String, Value>, // Use to capture other fields
}

struct BetfairStreamDecoder {
    market_cache: HashMap<String, MarketCache>,
    currency_rate: CurrencyRate,
    op_mcm: OpMcm,
    op_status: OpStatus,
    op_connection: OpConnection,
    op_heartbeat: OpHeartbeat,
    deltas: Vec<String>,
}

impl BetfairStreamDecoder {
    pub fn new(
        currency_rate: CurrencyRate,
        op_mcm: OpMcm,
        op_status: OpStatus,
        op_connection: OpConnection,
        op_heartbeat: OpHeartbeat,
    ) -> Self {
        BetfairStreamDecoder {
            market_cache: HashMap::new(),
            currency_rate,
            op_mcm,
            op_status,
            op_connection,
            op_heartbeat,
            deltas: Vec::new(),
        }
    }

    pub fn data_received(&mut self, packet: &str) {
        if !packet.is_empty() {
            if let Ok(message) = serde_json::from_str::<Message>(packet) {
                self.decode_packet(message);
            }
        }
    }

    pub fn get_cache(&self) -> &HashMap<String, MarketCache> {
        &self.market_cache
    }

    pub fn reset(&mut self) {
        self.clear_cache();
    }

    pub fn update_currency_rate(&mut self, currency_rate: CurrencyRate) {
        self.currency_rate = currency_rate;
    }

    fn clear_cache(&mut self) {
        self.market_cache.clear();
    }

    fn decode_packet(&mut self, message: Message) {
        match message.op.as_str() {
            "connection" => {
                let connection_message: ConnectionMessage =
                    serde_json::from_value(Value::Object(message.rest)).unwrap();
                (self.op_connection)(&connection_message);
            }
            "status" => {
                let status_message: StatusMessage =
                    serde_json::from_value(Value::Object(message.rest)).unwrap();
                (self.op_status)(&status_message);
            }
            "mcm" => {
                let market_change_message: MarketChangeMessage =
                    serde_json::from_value(Value::Object(message.rest)).unwrap();
                self.decode_market_change_message(&market_change_message);
            }
            _ => {}
        }
    }

    fn decode_market_change_message(&mut self, market_subscription_message: &MarketChangeMessage) {
        if let Some(ct) = &market_subscription_message.ct {
            if ct == "HEARTBEAT" {
                self.decode_heartbeat(market_subscription_message);
                return;
            }
        }
        (self.op_mcm)(market_subscription_message, &self.deltas);
        self.deltas.clear();
    }

    fn decode_heartbeat(&self, _heartbeat: &MarketChangeMessage) {
        (self.op_heartbeat)();
    }
}
