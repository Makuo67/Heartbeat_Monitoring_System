#!/usr/bin/env python3
"""System health check — verifies connectivity to Kafka and PostgreSQL."""
import os
import socket
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dotenv import load_dotenv

load_dotenv()

from src.config import db_config, kafka_config


def _check_tcp(host: str, port: int, label: str) -> bool:
    try:
        sock = socket.create_connection((host, port), timeout=3)
        sock.close()
        print(f"  [OK]  {label} reachable at {host}:{port}")
        return True
    except OSError as exc:
        print(f"  [FAIL] {label} unreachable at {host}:{port} — {exc}")
        return False


def _check_kafka() -> bool:
    servers = kafka_config.bootstrap_servers
    host, _, port_str = servers.partition(":")
    port = int(port_str) if port_str else 9092
    ok = _check_tcp(host, port, "Kafka broker")
    if ok:
        try:
            from confluent_kafka import Producer
            p = Producer({"bootstrap.servers": servers})
            meta = p.list_topics(timeout=5)
            topic_count = len(meta.topics)
            print(f"         Topics visible: {topic_count}")
        except Exception as exc:
            print(f"  [WARN] Kafka metadata query failed: {exc}")
    return ok


def _check_postgres() -> bool:
    ok = _check_tcp(db_config.host, db_config.port, "PostgreSQL")
    if ok:
        try:
            import psycopg2
            conn = psycopg2.connect(
                host=db_config.host,
                port=db_config.port,
                database=db_config.database,
                user=db_config.user,
                password=db_config.password,
                connect_timeout=3,
            )
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) FROM customers; SELECT COUNT(*) FROM heartbeat_readings;"
                )
                customer_count = cur.fetchone()[0]
                conn.close()
            print(f"         Customers seeded: {customer_count}")
        except Exception as exc:
            print(f"  [WARN] PostgreSQL auth/query failed: {exc}")
    return ok


def main() -> None:
    print("\n=== Heartbeat Monitoring System — Health Check ===\n")
    print("Kafka:")
    kafka_ok = _check_kafka()
    print("\nPostgreSQL:")
    pg_ok = _check_postgres()
    print()

    if kafka_ok and pg_ok:
        print("All services healthy ✓\n")
        sys.exit(0)
    else:
        print("One or more services unavailable ✗\n")
        sys.exit(1)


if __name__ == "__main__":
    main()
