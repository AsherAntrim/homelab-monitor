# 📊 Homelab Monitor

A unified homelab monitoring dashboard that tracks network devices via UniFi SSH integration, monitors real-time power consumption through the Sense Energy Monitor API, and logs EV charging sessions with cost estimation — all served from a single lightweight web UI backed by SQLite.

## Features

### Network Monitoring
- Real-time device tracking via SSH into a UniFi gateway (UDM/USG)
- Connect/disconnect event logging with timestamps
- Per-device details: IP, MAC, hostname, SSID, signal strength, uptime, traffic stats
- VLAN/network name resolution via MongoDB client queries

### Power Monitoring
- Live whole-home power consumption via the Sense Energy Monitor API
- Per-device wattage breakdown with historical tracking
- Per-device cost estimation based on configurable electricity rate
- Solar production tracking (if applicable)

### EV Charging Tracker
- Automatic session detection for multiple EVs (Tesla, Chevy Bolt, etc.)
- Per-session kWh accumulation and cost estimation
- Peak wattage and charging curve recording
- 30-day rolling statistics and per-vehicle filtering

## Tech Stack

- **Python / Flask** — Web framework and API layer
- **SQLite** — Lightweight persistent storage
- **Sense Energy API** — Real-time power data via `sense_energy`
- **Paramiko (SSH)** — UniFi gateway client data via MongoDB on the gateway
- **APScheduler** — Background polling for Sense and UniFi
- **Gunicorn** — Production WSGI server
- **Docker** — Containerized deployment

## Prerequisites

- A [Sense Energy Monitor](https://sense.com/) installed and linked to an account
- A UniFi gateway (UDM, UDM SE, USG, etc.) with SSH access enabled
- An SSH key authorized on the gateway
- Docker and Docker Compose

## Quick Start

```bash
# Clone the repo
git clone https://github.com/AsherAntrim/homelab-monitor.git
cd homelab-monitor

# Configure credentials
cp .env.example .env
# Edit .env with your Sense credentials, UniFi SSH details, and electricity rate

# Place your SSH private key
mkdir -p ssh
cp /path/to/your/id_ed25519 ssh/id_ed25519
chmod 600 ssh/id_ed25519

# Start the stack
docker-compose up -d

# Dashboard is available at http://localhost:8097
```

## Configuration

| Variable | Description | Default |
|---|---|---|
| `SENSE_EMAIL` | Sense account email | *(required)* |
| `SENSE_PASSWORD` | Sense account password | *(required)* |
| `UNIFI_HOST` | UniFi gateway IP | `192.168.1.1` |
| `UNIFI_SSH_USER` | SSH username on the gateway | `root` |
| `UNIFI_SSH_KEY` | Path to SSH private key (inside container) | `/app/ssh/id_ed25519` |
| `ELECTRICITY_RATE` | Cost per kWh in dollars | `0.12` |
| `SENSE_POLL_INTERVAL` | Seconds between Sense API polls | `60` |
| `UNIFI_POLL_INTERVAL` | Seconds between UniFi SSH polls | `30` |
| `DB_PATH` | SQLite database file path | `/data/homelab-monitor.db` |
| `PORT` | Web server listen port | `8097` |

## Architecture

```
┌──────────────┐      SSH/MongoDB       ┌──────────────┐
│ UniFi Gateway├◄──────────────────────►│              │
└──────────────┘                        │              │
                                        │   Homelab    │    HTTP     ┌──────────┐
┌──────────────┐      Sense API         │   Monitor    ├────────────►│ Web UI   │
│ Sense Energy ├◄──────────────────────►│   (Flask)    │             └──────────┘
│ Monitor      │                        │              │
└──────────────┘                        │              │
                                        └──────┬───────┘
                                               │
                                        ┌──────▼───────┐
                                        │   SQLite DB  │
                                        └──────────────┘
```

Background pollers run on configurable intervals via APScheduler. Each poll cycle queries the UniFi gateway over SSH (reading the local MongoDB instance for client data) and the Sense Energy API for real-time power readings. Results are persisted to SQLite. The Flask web UI serves a single-page dashboard that fetches data from JSON API endpoints and renders charts and tables client-side.

## License

[MIT](LICENSE)
