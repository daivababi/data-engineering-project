#!/usr/bin/env python3

"""Continuously archive Ridango vehicle-status polling attempts in MongoDB."""

from __future__ import annotations

import json
import logging
import os
import time
import uuid
from datetime import UTC, datetime
from typing import Any
from zoneinfo import ZoneInfo

import websocket
from pymongo import MongoClient


URL = "wss://api.ridango.com/rt-ws/vehicle-status"
TARTU_BBOX_MIN_LONGITUDE = float(os.getenv("TARTU_BBOX_MIN_LONGITUDE", "26.4820"))
TARTU_BBOX_MAX_LONGITUDE = float(os.getenv("TARTU_BBOX_MAX_LONGITUDE", "26.9720"))
TARTU_BBOX_MIN_LATITUDE = float(os.getenv("TARTU_BBOX_MIN_LATITUDE", "58.2871"))
TARTU_BBOX_MAX_LATITUDE = float(os.getenv("TARTU_BBOX_MAX_LATITUDE", "58.4751"))
SUBSCRIPTION = {
    "regionId": 32,
    "topLeftCoordinates": {
        "longitude": TARTU_BBOX_MIN_LONGITUDE,
        "latitude": TARTU_BBOX_MAX_LATITUDE,
    },
    "bottomRightCoordinates": {
        "longitude": TARTU_BBOX_MAX_LONGITUDE,
        "latitude": TARTU_BBOX_MIN_LATITUDE,
    },
}

MONGO_URI = os.environ["MONGO_URI"]
MONGO_DATABASE = os.getenv("MONGO_DATABASE", "tartu_bus")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "ridango_poll_events")
POLL_INTERVAL_SECONDS = float(os.getenv("POLL_INTERVAL_SECONDS", "15"))
WEBSOCKET_TIMEOUT_SECONDS = float(os.getenv("WEBSOCKET_TIMEOUT_SECONDS", "30"))
TALLINN_TIMEZONE = ZoneInfo("Europe/Tallinn")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


class RidangoApiError(Exception):
    def __init__(self, payload: dict[str, Any]) -> None:
        self.payload = payload
        super().__init__(str(payload.get("errorMessage", "Ridango API error")))


def utc_now() -> datetime:
    return datetime.now(UTC)


def tallinn_timestamp(timestamp: datetime) -> str:
    return timestamp.astimezone(TALLINN_TIMEZONE).isoformat(timespec="milliseconds")


def poll_id(started_at: datetime, payload: Any) -> str:
    """Return a deterministic UUID derived from the poll timestamp and payload."""
    hash_input = json.dumps(
        {"started_at": started_at.isoformat(), "payload": payload},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return str(uuid.uuid5(uuid.NAMESPACE_URL, hash_input))


def fetch_response() -> list[dict[str, Any]]:
    connection = websocket.create_connection(
        URL,
        origin="https://tartu.pilet.ee",
        timeout=WEBSOCKET_TIMEOUT_SECONDS,
    )
    try:
        connection.send(json.dumps(SUBSCRIPTION))
        while True:
            message = json.loads(connection.recv())
            if isinstance(message, list):
                return message
            if isinstance(message, dict) and message.get("errorMessage"):
                raise RidangoApiError(message)
    finally:
        connection.close()


def successful_event(started_at: datetime, payload: list[dict[str, Any]]) -> dict[str, Any]:
    finished_at = utc_now()
    return {
        "poll_id": poll_id(started_at, payload),
        "started_at": started_at,
        "finished_at": finished_at,
        "started_at_tallinn": tallinn_timestamp(started_at),
        "finished_at_tallinn": tallinn_timestamp(finished_at),
        "status": "success" if payload else "empty",
        "vehicle_count": len(payload),
        "subscription": SUBSCRIPTION,
        "payload": payload,
    }


def failed_event(started_at: datetime, error: Exception) -> dict[str, Any]:
    payload = error.payload if isinstance(error, RidangoApiError) else None
    finished_at = utc_now()
    return {
        "poll_id": poll_id(started_at, payload),
        "started_at": started_at,
        "finished_at": finished_at,
        "started_at_tallinn": tallinn_timestamp(started_at),
        "finished_at_tallinn": tallinn_timestamp(finished_at),
        "status": "api_error" if payload is not None else "error",
        "error_type": type(error).__name__,
        "error_message": str(error),
        "subscription": SUBSCRIPTION,
        "payload": payload,
    }


def main() -> None:
    if POLL_INTERVAL_SECONDS <= 0:
        raise ValueError("POLL_INTERVAL_SECONDS must be greater than zero")
    if not (
        TARTU_BBOX_MIN_LONGITUDE < TARTU_BBOX_MAX_LONGITUDE
        and TARTU_BBOX_MIN_LATITUDE < TARTU_BBOX_MAX_LATITUDE
    ):
        raise ValueError("Tartu bounding-box minimums must be below maximums")

    client = MongoClient(MONGO_URI)
    collection = client[MONGO_DATABASE][MONGO_COLLECTION]
    collection.create_index("poll_id", unique=True)
    collection.create_index([("status", 1), ("started_at", -1)])

    logger.info("Starting Ridango poller; interval=%s seconds", POLL_INTERVAL_SECONDS)
    next_poll_deadline = time.monotonic()
    while True:
        started_at = utc_now()
        try:
            event = successful_event(started_at, fetch_response())
        except Exception as error:
            event = failed_event(started_at, error)

        try:
            collection.insert_one(event)
            logger.info("Stored poll event %s (%s)", event["poll_id"], event["status"])
        except Exception:
            logger.exception("Could not store poll event in MongoDB")

        next_poll_deadline += POLL_INTERVAL_SECONDS
        time.sleep(max(0, next_poll_deadline - time.monotonic()))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logger.info("Ridango poller stopped")
