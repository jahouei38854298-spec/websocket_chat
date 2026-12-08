# WebSocket Chat

A real-time messaging application built with FastAPI, WebSockets, MySQL, and a browser-based frontend.

## Technology Stack

- Python 3.12
- FastAPI
- WebSockets
- MySQL 8
- Caddy
- Docker and Docker Compose

## Features

- Real-time messaging
- User registration and authentication
- Private and group conversations
- Message history
- Message reactions and receipts
- File and attachment handling
- User profiles
- Administrative panel
- Light and dark interface themes

## Docker Deployment (Local)

### Prerequisites

Install:

- Docker Engine
- Docker Compose plugin

### 1. Clone the repository

```bash
git clone https://github.com/jahouei38854298-spec/websocket_chat.git
cd websocket_chat
```

### 2. Create the environment file

```bash
cp .env.docker.example .env.docker
```

Edit `.env.docker` and replace these placeholders with strong, unique values:

- `DB_PASSWORD`
- `MYSQL_ROOT_PASSWORD`
- `SESSION_SECRET_KEY`

The session secret must contain at least 32 characters.

Keep `.env.docker` private. Never commit it to Git.

### 3. Start the application

```bash
docker compose --env-file .env.docker up -d --build
```

This starts:

- MySQL
- FastAPI application
- Caddy frontend and reverse proxy

### 4. Open the application

Open:

http://localhost:8080

### 5. Create the initial administrator

After the services are running, execute:

```bash
docker compose --env-file .env.docker exec app python create_initial_admin.py
```

Enter the administrator display name and a password of at least 12 characters.

The initial administrator can only be created when the users table is empty. The setup script uses a database lock to prevent concurrent initialization.

### 6. Useful Docker commands

View service status:

```bash
docker compose --env-file .env.docker ps
```

View application logs:

```bash
docker compose --env-file .env.docker logs -f app
```

View all service logs:

```bash
docker compose --env-file .env.docker logs -f
```

Restart services:

```bash
docker compose --env-file .env.docker restart
```

Stop services without deleting persistent data:

```bash
docker compose --env-file .env.docker down
```

Start again:

```bash
docker compose --env-file .env.docker up -d
```

## Persistent Data

Docker named volumes are used for:

- `mysql_data`: MySQL database
- `uploads_data`: uploaded files
- `logs_data`: application logs
- `caddy_data`: Caddy data
- `caddy_config`: Caddy configuration state

Stopping or removing containers with `docker compose down` does not remove these named volumes.

**Warning:** `docker compose down -v` removes the named volumes and permanently deletes their stored data. Do not use it unless you intentionally want to destroy the local database and uploaded files.

## Database Backup

Create a database dump:

```bash
mkdir -p backups

docker compose --env-file .env.docker exec -T mysql \
  sh -c 'exec mysqldump -uroot -p"$MYSQL_ROOT_PASSWORD" "$MYSQL_DATABASE"' \
  > "backups/mysql_$(date +%Y%m%d_%H%M%S).sql"
```

Keep database backups in a secure location. The `backups/` directory is excluded from Git.

## Important Security Notes

- `.env.docker` contains private credentials and must never be committed.
- Change all example passwords and the session secret before starting.
- The supplied Caddy configuration uses plain HTTP on port 8080 and is intended for local development.
- Do not expose this HTTP configuration directly to the public internet.
- A public deployment requires HTTPS, a valid domain, secure cookie settings, and an appropriately configured reverse proxy.
- Keep database and application services on the internal Docker network.

## Environment Configuration

The Docker environment template is:

`.env.docker.example`

Copy it to `.env.docker` and provide your own values before starting the services.

## License

Add the project's chosen license before distributing it under an open-source license.
