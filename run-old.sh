export REDIS_FE_URL=redis://18.200.237.252:6379/
export REDIS_BE_URL=redis://18.200.237.252:6479/
export N_SHARDS=1
export WS_MAX_MARKETS=3
export WS_EVENT_TYPE_IDS="7,4339"
cargo run --bin old

