# runner_v2.py
import asyncio
import json
import time
import base64
import asyncpg
import aiohttp
import cv2
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

KAFKA_SERVER = "localhost:9092"
TOPIC_INPUT = "runner_tasks2"
TOPIC_OUTPUT = "inference_frames"
RUNNER_ID = 2

DB_PARAMS = {
    "user": "postgres",
    "password": "mysecretpassword",
    "database": "postgres",
    "host": "localhost",
    "port": 5432
}

HEARTBEAT_INTERVAL = 3
HEARTBEAT_URL = "http://localhost:5050/runner-status"


async def create_consumer():
    consumer = AIOKafkaConsumer(
        TOPIC_INPUT,
        bootstrap_servers=KAFKA_SERVER,
        group_id="runner_v2_group",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode("utf-8"))
    )
    await consumer.start()
    return consumer


async def heartbeat_loop():
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                await session.post(HEARTBEAT_URL,json={"runner_id": RUNNER_ID, "timestamp": time.time()})
            except Exception as e:
                print(f"[Runner {RUNNER_ID}] Heartbeat error: {e}")
            await asyncio.sleep(HEARTBEAT_INTERVAL)


async def handle_task(msg_value, db, producer):
    if msg_value.get("type") != "run_scenario":
        return

    scenario_id = msg_value["scenario_id"]
    async with db.acquire() as conn:
        row = await conn.fetchrow("SELECT status, vid_id FROM scenarios WHERE id=$1", scenario_id)
        if not row:
            print(f"[Runner {RUNNER_ID}] Scenario {scenario_id} not found")
            return
        if row["status"] != "in_startup_processing":
            print(f"[Runner {RUNNER_ID}] Skipping {scenario_id}")
            return

        vid_id = row["vid_id"]
        await conn.execute("UPDATE scenarios SET status='active', runner_id=$1 WHERE id=$2", RUNNER_ID, scenario_id)

    print(f"[Runner {RUNNER_ID}] Processing scenario {scenario_id} (vid_id={vid_id})")
    cap = cv2.VideoCapture(f"videos/{vid_id}.mp4")
    frame_counter = 0

    while cap.isOpened():
        ret, frame = cap.read()
        if not ret:
            break

        if frame_counter % 25 == 0:
            _, buf = cv2.imencode(".jpg", frame)
            img_b64 = base64.b64encode(buf).decode("utf-8")
            await producer.send_and_wait(TOPIC_OUTPUT, {
                "scenario_id": scenario_id,
                "frame_index": frame_counter,
                "image_base64": img_b64
            })
            await asyncio.sleep(1)  # throttle

        frame_counter += 1

    cap.release()
    async with db.acquire() as conn:
        await conn.execute("UPDATE scenarios SET status='inactive' WHERE id=$1", scenario_id)

    print(f"[Runner {RUNNER_ID}] Finished scenario {scenario_id}")


async def main():
    db_pool = await asyncpg.create_pool(**DB_PARAMS)
    consumer = await create_consumer()
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    await producer.start()
    asyncio.create_task(heartbeat_loop())
    print(f"[Runner {RUNNER_ID}] Started")

    try:
        async for msg in consumer:
            asyncio.create_task(handle_task(msg.value, db_pool, producer))
    finally:
        await consumer.stop()
        await producer.stop()
        await db_pool.close()


if __name__ == "__main__":
    asyncio.run(main())
