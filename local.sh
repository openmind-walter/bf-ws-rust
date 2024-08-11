docker run  \
-e BF_REST_SERVER_URL=https://dev-bf-rest.bookiekit.net \
-e API_SERVER_URL=https://dev-api.bookiekit.net \
-e REDIS_BE_URL=redis://18.201.198.233:6379/ \
-e REDIS_FE_URL=redis://18.201.198.233:6479/ \
-e N_SHARDS=10 \
-e WS_MAX_MARKETS=3 \
-e WS_EVENT_TYPE_IDS="7,4339" \
test
