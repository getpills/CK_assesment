# service.py
import asyncio
import json
import logging
import uuid
from contextlib import asynccontextmanager
from typing import Optional

import asyncpg
import uvicorn
from aiokafka import AIOKafkaProducer
from fastapi import Depends, FastAPI, HTTPException
from pydantic import BaseModel
from pydantic_settings import BaseSettings

# ----- Logging -----
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("scenarios_service")


# ----- Configuration -----
class Settings(BaseSettings):
    db_user: str = "postgres"
    db_password: str = "mysecretpassword"
    db_database: str = "postgres"
    db_host: str = "localhost"
    db_port: int = 5432

    kafka_bootstrap: str = "localhost:9092"
    kafka_topic: str = "new_scenarios"

    host: str = "0.0.0.0"
    port: int = 8000

    class Config:
        env_prefix = ""
        # read from environment when present


settings = Settings()


# ----- Pydantic models -----
class ScenarioCreateReq(BaseModel):
    vid_id: int


class StatusUpdateReq(BaseModel):
    status: str


class ScenarioResp(BaseModel):
    id: str
    status: str
    vid_id: int
    predict: str


class SimpleResp(BaseModel):
    scenario_id: str
    new_status: str


# ----- Repository (DB access) -----
class ScenarioRepo:
    def __init__(self, pool: asyncpg.Pool):
        self._pool = pool

    async def insert_scenario(
        self, scenario_id: str, status: str, vid_id: int, predict: str
    ) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO scenarios (id, status, vid_id, predict)
                VALUES ($1, $2, $3, $4)
                """,
                scenario_id,
                status,
                vid_id,
                predict,
            )

    async def update_status(self, scenario_id: str, status: str) -> bool:
        async with self._pool.acquire() as conn:
            result = await conn.execute(
                "UPDATE scenarios SET status = $1 WHERE id = $2", status, scenario_id
            )
            # asyncpg returns a command tag like "UPDATE <n>"
            try:
                affected = int(result.split()[-1])
            except Exception:
                affected = 0
            return affected > 0

    async def get_status(self, scenario_id: str) -> Optional[str]:
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow("SELECT status FROM scenarios WHERE id = $1", scenario_id)
            return row["status"] if row else None

    async def get_predict(self, scenario_id: str) -> Optional[str]:
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow("SELECT predict FROM scenarios WHERE id = $1", scenario_id)
            return row["predict"] if row else None


# ----- Lifespan / app factory -----
app = FastAPI(title="Scenarios Service")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # create DB pool
    logger.info("Creating DB pool...")
    pool = await asyncpg.create_pool(
        user=settings.db_user,
        password=settings.db_password,
        database=settings.db_database,
        host=settings.db_host,
        port=settings.db_port,
    )
    app.state.db_pool = pool
    app.state.repo = ScenarioRepo(pool)

    # create Kafka producer
    logger.info("Starting Kafka producer...")
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    await producer.start()
    app.state.kafka_producer = producer

    try:
        yield
    finally:
        # shutdown producer then pool
        logger.info("Stopping Kafka producer...")
        try:
            await app.state.kafka_producer.stop()
        except Exception as exc:
            logger.exception("Failed to stop kafka producer: %s", exc)

        logger.info("Closing DB pool...")
        try:
            await app.state.db_pool.close()
        except Exception as exc:
            logger.exception("Failed to close DB pool: %s", exc)


app.router.lifespan_context = lifespan  # type: ignore


# ----- Dependencies -----
def get_repo() -> ScenarioRepo:
    repo: ScenarioRepo = app.state.repo  # type: ignore
    return repo


def get_producer() -> AIOKafkaProducer:
    return app.state.kafka_producer  # type: ignore


# ----- Endpoints -----
@app.post("/scenario/", response_model=ScenarioResp)
async def create_scenario(
    req: ScenarioCreateReq, repo: ScenarioRepo = Depends(get_repo), producer: AIOKafkaProducer = Depends(get_producer)
):
    scenario_id = str(uuid.uuid4())
    status = "init_startup"
    predict = f"prediction_for_{scenario_id}"

    try:
        await repo.insert_scenario(scenario_id, status, req.vid_id, predict)
    except asyncpg.PostgresError as exc:
        logger.exception("DB error inserting scenario: %s", exc)
        raise HTTPException(status_code=500, detail="database error")

    # publish to kafka (fire-and-wait)
    event = {"type": "new_scenario", "scenario_id": scenario_id}
    try:
        await producer.send_and_wait(settings.kafka_topic, event)
    except Exception as exc:
        logger.exception("Failed to publish kafka event: %s", exc)
        # We don't roll back DB here; choose behavior. Returning 202 could be alternative.
        raise HTTPException(status_code=500, detail="failed to notify downstream")

    return ScenarioResp(id=scenario_id, status=status, vid_id=req.vid_id, predict=predict)


@app.post("/scenario/{scenario_id}/", response_model=SimpleResp)
async def update_scenario_status(scenario_id: str, req: StatusUpdateReq, repo: ScenarioRepo = Depends(get_repo)):
    updated = await repo.update_status(scenario_id, req.status)
    if not updated:
        raise HTTPException(status_code=404, detail="Scenario not found")
    return SimpleResp(scenario_id=scenario_id, new_status=req.status)


@app.get("/scenario/{scenario_id}/")
async def get_scenario_status(scenario_id: str, repo: ScenarioRepo = Depends(get_repo)):
    status = await repo.get_status(scenario_id)
    if status is None:
        raise HTTPException(status_code=404, detail="Scenario not found")
    return {"scenario_id": scenario_id, "status": status}


@app.get("/prediction/{scenario_id}/")
async def get_prediction(scenario_id: str, repo: ScenarioRepo = Depends(get_repo)):
    predict = await repo.get_predict(scenario_id)
    if predict is None:
        raise HTTPException(status_code=404, detail="Scenario not found")
    return {"scenario_id": scenario_id, "prediction": predict}


@app.get("/health")
async def healthcheck():
    # quick liveness probe -- checks whether app state has pool and producer
    ok = True
    details = {}
    try:
        pool = app.state.db_pool  # type: ignore
        details["db_pool"] = "ok" if pool else "missing"
    except Exception as exc:
        details["db_pool"] = f"error: {exc}"
        ok = False

    try:
        prod = app.state.kafka_producer  # type: ignore
        details["kafka_producer"] = "ok" if prod else "missing"
    except Exception as exc:
        details["kafka_producer"] = f"error: {exc}"
        ok = False

    return {"ok": ok, "details": details}


# ----- Run server -----
if __name__ == "__main__":
    uvicorn.run("api:app", host=settings.host, port=settings.port, reload=False)
