# docker run  \
# -e POSTGRES_URL=postgresql://dev_user:1Q1nlohIrRABJfGs@dev-db.c1cm6qsw2h67.eu-west-1.rds.amazonaws.com:5432/dev_db \
# -e BF_REST_SERVER_URL=https://dev-bf-rest.bookiekit.net \
# -e API_SERVER_URL=https://dev-api.bookiekit.net \
# test

#!/bin/bash

# Load .env file
if [ -f .env ]; then
  # Prepare an array to hold the Docker environment arguments
  DOCKER_ENV_ARGS=()

  # Read each line from the .env file
  while IFS= read -r line || [[ -n "$line" ]]; do
    # Skip comment lines and empty lines
    if [[ "$line" =~ ^# ]] || [[ -z "$line" ]]; then
      continue
    fi

    # Extract the key and value
    KEY=$(echo "$line" | cut -d '=' -f 1)
    VALUE=$(echo "$line" | cut -d '=' -f 2-)

    # Add to Docker environment arguments
    DOCKER_ENV_ARGS+=("-e" "$KEY=$VALUE")
  done < .env
else
  echo ".env file not found!"
  exit 1
fi

CONTAINER_NAME=$(basename "$PWD")

docker stop ${CONTAINER_NAME}
docker remove ${CONTAINER_NAME}
# Docker run command
docker run \
  --name ${CONTAINER_NAME} \
  "${DOCKER_ENV_ARGS[@]}" \
  ${CONTAINER_NAME}
