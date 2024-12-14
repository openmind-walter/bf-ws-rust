export REDIS_BE_URL=redis://18.201.198.233:6379/
export REDIS_FE_URL=redis://18.201.198.233:6479/
export REDIS_STREAMS_URL=redis://18.201.198.233:6479/
export BF_REST_SERVER_URL=https://dev-bf-rest.bookiekit.net
export N_SHARDS=10
export WS_MAX_MARKETS=3
export WS_EVENT_TYPE_IDS="4339"
export BF_STREAM_SERVER=stream-api-integration.betfair.com
cargo run --bin out

