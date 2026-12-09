# Lab 1 - Kafka and Spark to results

## Requirements
Students: see [PREREQUISITES.md](PREREQUISITES.md) (knowledge, laptop, setup steps) and run `tools/check_prereqs.ps1` or `tools/check_prereqs.sh`.

In short:
- Docker Desktop (WSL 2 backend on Windows), at least **6 GB RAM** allocated to Docker and about 5 GB of free disk.
- Free ports on localhost: 5432, 8888, 4040, 29092, and from session 4: 3000 (Grafana), 6379 (Redis), 8000 (lab 5 API).

## Start
```
cd lab
docker compose up -d --build
```
The first build downloads images and connectors (a few minutes). Do it **before the class**.
Check that everything is healthy:
```
docker compose ps
```
Open Jupyter: http://localhost:8888/lab?token=efrei, then open `work/lab1_student.ipynb`.

## Start the simulator
```
docker compose --profile sim up -d simulator
```
Stop it with `docker compose stop simulator`.

## Useful commands
| Goal | Command |
|---|---|
| Look at the alerts topic | `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic alerts --from-beginning` |
| Query Postgres | `docker compose exec postgres psql -U lab -d shop -c "SELECT * FROM revenue_per_minute ORDER BY window_start DESC LIMIT 10"` |
| Restart the lab from scratch | In the notebook: `reset_lab(spark)`; then `docker compose down -v` to also wipe Kafka and Postgres |
| Spark UI | http://localhost:4040 |

## What the simulator sends
About 20 events per second on topic `clicks` (key = `user_id`): views, add-to-cart, purchases. On purpose:
- ~3% duplicated events
- ~3% late events (1 to 4 minutes old)
- ~1% malformed JSON
- a burst of 5 payments from one user about every 45 seconds
- some purchases above 1500 EUR

## Troubleshooting
| Symptom | Cause and fix |
|---|---|
| Spark cannot connect to Kafka | Kafka is not healthy yet: wait for `docker compose ps`, then restart the query |
| All columns are null | The schema does not match the JSON |
| Out of memory | Give Docker more RAM (6 GB or more) |
| Query fails after a restart | Two queries share one checkpoint, or the Delta table was deleted but not its checkpoint: use `reset_lab(spark)` |
| Port already in use | Stop the local service using it, or change the port mapping in `docker-compose.yml` |
| Silver table is empty | The simulator is not running |

## Files
- `docker-compose.yml`: Kafka (KRaft), Postgres, Redis, Grafana, Spark + Jupyter, simulator (profile `sim`)
- `notebooks/`: the student notebook and helpers (mounted into Jupyter)
- `tools/`: scripts that check your machine before class
- Ports are bound to `127.0.0.1` only, and passwords are for the lab only.
