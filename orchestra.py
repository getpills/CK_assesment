# orchestrator_v2.py
import asyncio
import json
import logging
import time
from typing import Dict, Optional

import asyncpg
from aiohttp import web
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("orchestrator_v2")

KAFKA_ADDR = "localhost:9092"
TOPIC_TASKS = "runner_tasks2"
TOPIC_SCENARIOS = "new_scenarios"
HEARTBEAT_EXPIRY = 10
HEALTHCHECK_INTERVAL = 3

heartbeats: Dict[str, float] = {}
pool: Optional[asyncpg.Pool] = None


class Heartbeat(BaseModel):
    runner_id: int
    timestamp: Optional[float] = None


async def init_database():
    global pool
    pool = await asyncpg.create_pool(
        user="postgres",
        password="mysecretpassword",
        database="postgres",
        host="localhost",
        port=5432
    )


async def runner_ping(request: web.Request):
    data = await request.json()
    try:
        hb = Heartbeat(**data)
    except Exception:
        return web.json_response({"error": "invalid payload"}, status=400)
    ts = hb.timestamp or time.time()
    heartbeats[hb.runner_id] = ts
    return web.json_response({"ok": True})


async def start_http_server():
    app = web.Application()
    app.router.add_post("/runner-status", runner_ping)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, port=5050)
    await site.start()
    log.info("HTTP server listening on 5050")


class ScenarioStorage:
    def __init__(self, db_pool: asyncpg.Pool):
        self.db = db_pool

    async def mark_pending(self, scenario_id: str):
        async with self.db.acquire() as conn:
            await conn.execute(
                "UPDATE scenarios SET status='in_startup_processing', runner_id=NULL WHERE id=$1",
                scenario_id
            )

    async def get_active(self, runner_id: str):
        async with self.db.acquire() as conn:
            return await conn.fetch(
                "SELECT id FROM scenarios WHERE status='active' AND runner_id=$1", runner_id
            )

    async def get_pending_unassigned(self):
        async with self.db.acquire() as conn:
            return await conn.fetch(
                "SELECT id FROM scenarios WHERE status='in_startup_processing' AND runner_id IS NULL"
            )


async def listen_new_scenarios(producer: AIOKafkaProducer, storage: ScenarioStorage):
    consumer = AIOKafkaConsumer(
        TOPIC_SCENARIOS,
        bootstrap_servers=KAFKA_ADDR,
        group_id="orch_v2",
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8"))
    )
    await consumer.start()
    log.info("Kafka consumer connected to %s", TOPIC_SCENARIOS)

    try:
        async for msg in consumer:
            payload = msg.value
            if payload.get("type") != "new_scenario":
                continue
            sid = payload.get("scenario_id")
            log.info("Received scenario %s", sid)
            await storage.mark_pending(sid)
            await producer.send_and_wait(TOPIC_TASKS, {"type": "run_scenario", "scenario_id": str(sid)})
            log.info("Dispatched scenario %s", sid)
    finally:
        await consumer.stop()


async def health_check(producer: AIOKafkaProducer, storage: ScenarioStorage):
    now = time.time()
    sent_scenarios = set()

    # check runners
    for rid, ts in list(heartbeats.items()):
        if now - ts > HEARTBEAT_EXPIRY:
            log.warning("Runner %s missed heartbeat", rid)
            rows = await storage.get_active(rid)
            for row in rows:
                sid = row["id"]
                sent_scenarios.add(sid)
                await storage.mark_pending(sid)
                await producer.send_and_wait(TOPIC_TASKS, {"type": "run_scenario", "scenario_id": str(sid)})
                log.info("Re-dispatched %s", sid)
            heartbeats.pop(rid)

    # unassigned pending scenarios
    rows = await storage.get_pending_unassigned()
    for row in rows:
        sid = row["id"]
        if sid in sent_scenarios:
            continue
        try:
            await producer.send_and_wait(TOPIC_TASKS, {"type": "run_scenario", "scenario_id": str(sid)})
            log.info("Re-dispatched unassigned scenario %s", sid)
        except Exception as e:
            log.error("Failed to send %s: %s", sid, e)


async def health_loop(producer: AIOKafkaProducer, storage: ScenarioStorage):
    while True:
        try:
            await health_check(producer, storage)
        except Exception as e:
            log.exception("Health loop error: %s", e)
        await asyncio.sleep(HEALTHCHECK_INTERVAL)


async def main():
    await init_database()
    await start_http_server()
    storage = ScenarioStorage(pool)

    async with AIOKafkaProducer(
        bootstrap_servers=KAFKA_ADDR,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    ) as producer:
        log.info("Kafka producer started")
        await asyncio.gather(
            listen_new_scenarios(producer, storage),
            health_loop(producer, storage)
        )


if __name__ == "__main__":
    asyncio.run(main())
