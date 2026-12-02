# Kafka Ride-Sharing Streaming Pipeline

## Summary
Built an end-to-end streaming pipeline that generates synthetic ride-sharing events, publishes them through Apache Kafka, persists them in PostgreSQL, and displays live metrics through a Streamlit dashboard.

## Architecture
Synthetic trip producer → Kafka → Python consumer → PostgreSQL → Streamlit dashboard

## Implementation
- The producer generates trip events containing attributes such as city, distance, fare, surge, and trip status.
- Kafka decouples event production from consumption.
- The consumer writes trip records to PostgreSQL for downstream analysis.
- Streamlit displays streaming trip metrics.
- Docker Compose defines the Kafka and PostgreSQL services.

## Repository structure
- `producer.py`: synthetic event generation
- `consumer.py`: ingestion into PostgreSQL
- `dashboard.py`: monitoring dashboard
- `docker-compose.yml`: infrastructure configuration
- `requirements.txt`: Python dependencies
- `ScreenshotsForGrading/`: example outputs

## Getting started
Install Docker and Python, inspect the local service configuration, and install dependencies with `pip install -r requirements.txt`. Start the infrastructure with `docker compose up -d`, run the producer and consumer in separate terminals, and launch the dashboard with `streamlit run dashboard.py`.

## Scope
This is a local demonstration using synthetic data. Production-scale throughput, fault tolerance, and delivery guarantees have not been benchmarked.

## Technologies
Apache Kafka, PostgreSQL, Python, Streamlit, Docker Compose.
