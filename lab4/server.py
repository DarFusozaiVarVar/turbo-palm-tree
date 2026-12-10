from __future__ import annotations

import asyncio
import logging
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from urllib.parse import quote_plus

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import DateTime, Integer, String, func, select, text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent

# Works both locally (lab4/config/.env.secrets) and inside the container
# (variables injected by docker compose env_file).
for candidate in (BASE_DIR / ".env.secrets", BASE_DIR / "config" / ".env.secrets"):
    if candidate.is_file():
        load_dotenv(candidate)
        break

POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")
POSTGRES_DB = os.getenv("POSTGRES_DB", "postgres")

# Writing always goes to the HAProxy "primary" listener, reading to the
# "replicas" listener.  HAProxy decides which Patroni node is which by
# querying /primary and /replica on the Patroni REST API.
WRITE_HOST = os.getenv("POSTGRES_WRITE_HOST", "haproxy")
WRITE_PORT = os.getenv("POSTGRES_WRITE_PORT", "5432")
READ_HOST = os.getenv("POSTGRES_READ_HOST", "haproxy")
READ_PORT = os.getenv("POSTGRES_READ_PORT", "5433")

LOG_PATH = os.getenv("LOG_PATH", str(BASE_DIR / "logs" / "app.log"))
try:
    Path(LOG_PATH).parent.mkdir(parents=True, exist_ok=True)
except OSError:
    LOG_PATH = str(BASE_DIR / "app.log")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler(LOG_PATH)],
)
logger = logging.getLogger("lab4.app")


def make_url(host: str, port: str) -> str:
    return (
        f"postgresql+asyncpg://{quote_plus(POSTGRES_USER)}:"
        f"{quote_plus(POSTGRES_PASSWORD)}@{host}:{port}/{POSTGRES_DB}"
    )


WRITE_URL = make_url(WRITE_HOST, WRITE_PORT)
READ_URL = make_url(READ_HOST, READ_PORT)

write_engine = create_async_engine(
    WRITE_URL,
    echo=False,
    pool_pre_ping=True,
    pool_recycle=180,
    pool_size=5,
    max_overflow=10,
)
read_engine = create_async_engine(
    READ_URL,
    echo=False,
    pool_pre_ping=True,
    pool_recycle=180,
    pool_size=5,
    max_overflow=10,
)

WriteSession = async_sessionmaker(write_engine, expire_on_commit=False, class_=AsyncSession)
ReadSession = async_sessionmaker(read_engine, expire_on_commit=False, class_=AsyncSession)


class Base(DeclarativeBase):
    pass


class User(Base):
    __tablename__ = "lab4_users"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    email: Mapped[str] = mapped_column(String(200), unique=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class UserCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    email: str = Field(min_length=3, max_length=200)


class UserRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    name: str
    email: str
    created_at: datetime


DDL = """
CREATE TABLE IF NOT EXISTS lab4_users (
    id          SERIAL PRIMARY KEY,
    name        VARCHAR(100) NOT NULL,
    email       VARCHAR(200) NOT NULL UNIQUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


async def init_schema(max_attempts: int = 90, delay: float = 2.0) -> bool:
    """Create the demo table on the primary; changes replicate to replicas."""
    for attempt in range(1, max_attempts + 1):
        try:
            async with write_engine.begin() as conn:
                await conn.execute(text(DDL))
            logger.info("Schema is ready on the primary (attempt %s).", attempt)
            return True
        except Exception as exc:  # cluster may still be bootstrapping
            if attempt == 1 or attempt % 10 == 0:
                logger.warning(
                    "Database is not ready yet (attempt %s/%s): %s",
                    attempt,
                    max_attempts,
                    exc,
                )
            await asyncio.sleep(delay)
    logger.error("Could not initialise the schema: database is unavailable.")
    return False


@asynccontextmanager
async def lifespan(_: FastAPI):
    logger.info("Starting Lab 4 application. write=%s read=%s", WRITE_URL.split("@")[-1], READ_URL.split("@")[-1])
    await init_schema()
    yield
    await write_engine.dispose()
    await read_engine.dispose()
    logger.info("Application stopped.")


app = FastAPI(
    title="Lab 4 - PostgreSQL HA with Patroni",
    description="Writes go to the Patroni primary, reads go to a streaming replica.",
    lifespan=lifespan,
)

if (BASE_DIR / "css").is_dir():
    app.mount("/css", StaticFiles(directory=str(BASE_DIR / "css")), name="css")

templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))


def serialize_user(user: User) -> dict:
    return {
        "id": user.id,
        "name": user.name,
        "email": user.email,
        "created_at": user.created_at.isoformat() if user.created_at else None,
    }


# ---------------------------------------------------------------------------
# UI
# ---------------------------------------------------------------------------


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return templates.TemplateResponse(
        request=request,
        name="main.html",
        context={"title": "Lab 4 - Patroni HA cluster"},
    )


# ---------------------------------------------------------------------------
# Read operations (replica listener, port 5433)
# ---------------------------------------------------------------------------


@app.get("/api/users")
async def read_users(limit: int = Query(default=100, ge=1, le=1000)):
    """Read users from a streaming replica (HAProxy :5433)."""
    try:
        async with ReadSession() as session:
            rows = (
                await session.execute(select(User).order_by(User.id.desc()).limit(limit))
            ).scalars().all()
            is_replica = bool(
                (await session.execute(text("SELECT pg_is_in_recovery()"))).scalar()
            )
            server = (
                await session.execute(
                    text("SELECT COALESCE(inet_server_addr()::text, 'local')")
                )
            ).scalar()
    except Exception as exc:
        logger.exception("Read from replica failed")
        raise HTTPException(status_code=503, detail=f"Replica is unavailable: {exc}") from exc

    return {
        "source": "replica",
        "is_replica": is_replica,
        "server": server,
        "count": len(rows),
        "users": [serialize_user(user) for user in rows],
    }


@app.get("/api/users/{user_id}", response_model=UserRead)
async def read_user(user_id: int):
    """Read one user from a streaming replica."""
    try:
        async with ReadSession() as session:
            user = await session.get(User, user_id)
    except Exception as exc:
        logger.exception("Read of user %s failed", user_id)
        raise HTTPException(status_code=503, detail=f"Replica is unavailable: {exc}") from exc

    if user is None:
        raise HTTPException(status_code=404, detail="User not found")
    return user


# ---------------------------------------------------------------------------
# Write operations (primary listener, port 5432)
# ---------------------------------------------------------------------------


@app.post("/api/users", status_code=201)
async def create_user(payload: UserCreate):
    """Write a new user to the current Patroni primary (HAProxy :5432)."""
    last_error: Exception | None = None
    for attempt in range(1, 6):
        try:
            async with WriteSession() as session:
                user = User(
                    name=payload.name.strip(),
                    email=payload.email.strip().lower(),
                )
                session.add(user)
                await session.commit()
                await session.refresh(user)
            return {"source": "primary", "user": serialize_user(user)}
        except IntegrityError as exc:
            raise HTTPException(
                status_code=409, detail="A user with this email already exists"
            ) from exc
        except (DBAPIError, OSError) as exc:
            last_error = exc
            logger.warning("Write attempt %s/5 failed: %s", attempt, exc)
            await asyncio.sleep(min(1.5 * attempt, 4.0))
        except Exception as exc:
            last_error = exc
            logger.exception("Unexpected write error")
            await asyncio.sleep(1.0)

    raise HTTPException(
        status_code=503,
        detail=f"Primary is unavailable after retries: {last_error}",
    )


# ---------------------------------------------------------------------------
# Diagnostics
# ---------------------------------------------------------------------------


async def probe(engine) -> dict:
    started = time.perf_counter()
    try:
        async with engine.connect() as conn:
            row = (
                await conn.execute(
                    text(
                        "SELECT pg_is_in_recovery(), "
                        "COALESCE(inet_server_addr()::text, 'local'), "
                        "current_database()"
                    )
                )
            ).one()
        return {
            "ok": True,
            "role": "replica" if row[0] else "primary",
            "server": row[1],
            "database": row[2],
            "latency_ms": round((time.perf_counter() - started) * 1000, 2),
        }
    except Exception as exc:
        return {
            "ok": False,
            "error": str(exc),
            "latency_ms": round((time.perf_counter() - started) * 1000, 2),
        }


@app.get("/health")
async def health():
    write_status, read_status = await asyncio.gather(
        probe(write_engine), probe(read_engine)
    )
    healthy = write_status["ok"] and read_status["ok"]
    return JSONResponse(
        status_code=200 if healthy else 503,
        content={
            "status": "ok" if healthy else "degraded",
            "write_endpoint": f"{WRITE_HOST}:{WRITE_PORT}",
            "read_endpoint": f"{READ_HOST}:{READ_PORT}",
            "primary": write_status,
            "replica": read_status,
        },
    )


@app.get("/api/dbinfo")
async def dbinfo():
    """Show which physical PostgreSQL node currently serves reads/writes."""
    write_status, read_status = await asyncio.gather(
        probe(write_engine), probe(read_engine)
    )
    return {
        "write_endpoint": f"{WRITE_HOST}:{WRITE_PORT}",
        "read_endpoint": f"{READ_HOST}:{READ_PORT}",
        "primary": write_status,
        "replica": read_status,
    }
