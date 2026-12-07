import asyncio
import json
import logging
import os
import re
import socket
import subprocess
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from urllib.parse import quote_plus

from dotenv import dotenv_values
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from jinja2 import Environment, FileSystemLoader, select_autoescape
from sqlalchemy import TIMESTAMP, DateTime, Integer, String, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

# Инициализация среды
base_dir = os.path.dirname(os.path.abspath(__file__))
dotenv_path = os.path.join(base_dir, ".env.secrets")
config = dotenv_values(dotenv_path)
CONFIG_PATH = '/app/config/config.json'
POSTGRES_USER = config["POSTGRES_USER"]
POSTGRES_PASSWORD = config["POSTGRES_PASSWORD"]
POSTGRES_DB = config["POSTGRES_DB"]
POSTGRES_HOST = config.get("POSTGRES_HOST", "db")
POSTGRES_PORT = config.get("POSTGRES_PORT", "5432")
LOG_PATH = config["LOG_PATH"]
CONFIG_PATH = config["CONFIG_PATH"]

POSTGRES_URL = (
    f"postgresql+asyncpg://{quote_plus(POSTGRES_USER)}:{quote_plus(POSTGRES_PASSWORD)}"
    f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)

os.makedirs(os.path.dirname(LOG_PATH), exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler(LOG_PATH)],
)

logger = logging.getLogger(name=__name__)

logger.info("Приложение инициализируется...")

#Инициализация соединения с базой данных
engine = create_async_engine(POSTGRES_URL, echo=True)
async_session_maker = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)

class Base(DeclarativeBase):
    pass

async def get_async_session():
    async with async_session_maker() as session:
        yield session


# ————————————————————

try:
    jinja_env = Environment(
        loader=FileSystemLoader("blogAppTemplates"),
        autoescape=select_autoescape(
            disabled_extensions=("txt",),
            default_for_string=True,
            default=True,
        ),
    )
    templates = Jinja2Templates(env=jinja_env)
    logger.info("Jinja2 environment успешно загружен.")
except Exception as e:
    logger.critical(f"Ошибка инициализации Jinja2: {e}", exc_info=True)

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Инициализирующая процедура: регистрируем экземпляр приложения в etcd.
    await register_instance_on_startup()
    try:
        yield
    finally:
        # Никакого специального исключения из списка активных узлов.
        # Останавливаем только heartbeat; ключ исчезнет по истечении lease.
        await stop_instance_heartbeat_on_shutdown()


app = FastAPI(lifespan=lifespan)

try:
    app.mount("/css", StaticFiles(directory="css"), name="css")
    logger.info("Статические файлы /css успешно смонтированы.")
except Exception as e:
    logger.error(f"Не удалось смонтировать папку css: {e}")

try:
    app.mount("/scripts", StaticFiles(directory="scripts"), name="scripts")
    logger.info("Статические файлы /scripts успешно смонтированы.")
except Exception as e:
    logger.error(f"Не удалось смонтировать папку scripts: {e}")


# Updates the image of the day status on servers, if Bloom Filter says this picture was already, let another picture take the role
# also don't forget to connect with symbol picture builder to make cool page render effect I guess?
async def imgOfTheday_update(image_path, caption):
    logger.info("Получен запрос на изменение изображения дня.")

    try:
        a = Path(image_path)
        with open(a, "r") as file:
            logger.info("Image file exists and is ready to read")

    except FileNotFoundError:
        logger.info("Image file does not exist")

    if not os.path.exists(image_path):
        logger.error(f"Файл данных {image_path} не найден!")
        raise HTTPException(
            status_code=500, detail="Internal Server Error: Data missing"
        )

    try:
        return

    except Exception as e:
        logger.error(
            f"Ошибка при обработке  запроса на рендер изображения дня: {e}",
            exc_info=True,
        )
        raise HTTPException(status_code=500, detail="Internal Server Error")


@app.get("/", response_class=HTMLResponse)
async def root(request: Request):
    logger.info("Получен GET-запрос на маршрут '/'")
    json_path = "BlogListed.json"
    # content = {}

    if not os.path.exists(json_path):
        logger.error(f"Файл данных {json_path} не найден!")
        raise HTTPException(
            status_code=500, detail="Internal Server Error: Data missing"
        )

    try:
        # template = jinja_env.get_template("MotherBase.html")

        with open(json_path, "r", encoding="utf-8") as file:
            blog_dict = json.load(file)

        blocks_count = len(blog_dict.get("BlogListedBlocks", []))
        logger.info(f"Успешно прочитано блоков из JSON: {blocks_count}")

        return templates.TemplateResponse(
            request=request,
            name="MotherBase.html",
            context={
                "blog_block_list": blog_dict["BlogListedBlocks"],
                "current_image": blog_dict.get("ImageOfTheDay", "cat_PNG115421.png"),
                "current_caption": blog_dict.get(
                    "ImageCaption", "This is the picture of the cat!"
                ),
            },
        )

    except Exception as e:
        logger.error(f"Ошибка при обработке корневого маршрута: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Internal Server Error")


@app.get("/blog")
async def blog_block_get(block_id: int):
    try:
        return block_id
    except Exception as e:
        logger.error(f"Ошибка при обработке маршрута блога: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Internal Server Error")

class User(Base):
    __tablename__ = "users"

    id: Mapped[int] = mapped_column(Integer(), primary_key=True)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    email: Mapped[str] = mapped_column(String(100), unique=True, nullable=False)

@app.get("/testUsers")
async def testUsers(session: AsyncSession = Depends(get_async_session)):
    try:
        result = await session.execute(select(User))
        users = result.scalars().all()
        return users
    except Exception as e:
        logger.error(f"Ошибка при обработке данных: {e}", exc_info=True)

@app.post("/addUserInfo")
async def addUserTest(session: AsyncSession = Depends(get_async_session)):
    try:
        new_user = User(name="Вова", email="A@a.com") 
        session.add(new_user)
        await session.commit()
        await session.refresh(new_user)
        return new_user
    except Exception as e:
        logger.error(f"Ошибка при обработке данных: {e}", exc_info=True)

class ga4_sessions(Base):
    __tablename__ = "ga4_sessions"

    id: Mapped[int] = mapped_column(Integer(), primary_key=True)
    session_id: Mapped[str] = mapped_column(String(), nullable=False)
    event_timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=datetime.utcnow)

@app.post("createPost")
async def create_post(post_data: str):
    try:
        return True
    except Exception as e:
        logger.warning(f"Ошибка форматирования данных: {e}", exc_info=True)

import etcd_methods
import docker_manager

# cluster = [
#     "etcd-1:2379",
#     "etcd-2:2379",
#     "etcd-3:2379",
# ]   

raw = os.environ.get("ETCD_ENDPOINTS") or config.get(
    "ETCD_ENDPOINTS", "localhost:12371,localhost:12372,localhost:12373"
)
cluster = [e.strip() for e in raw.split(",") if e.strip()]
etcd_cluster = etcd_methods.ETCD_CLUSTER(cluster)

# Имя и адрес текущего экземпляра приложения. В Docker по умолчанию
# используется hostname контейнера, поэтому каждый новый экземпляр уникален.
INSTANCE_NAME = os.environ.get("APP_INSTANCE_NAME") or socket.gethostname()
INSTANCE_ADDRESS = os.environ.get("APP_INSTANCE_ADDRESS") or f"http://{INSTANCE_NAME}:8000"

# TTL etcd-аренды активного узла. Отказ процесса обнаруживается по истечении
# аренды, без специального graceful shutdown.
try:
    INSTANCE_TTL = int(os.environ.get("APP_INSTANCE_TTL", "10"))
except ValueError:
    INSTANCE_TTL = 10
if INSTANCE_TTL <= 0:
    INSTANCE_TTL = 10

_background_tasks: set[asyncio.Task] = set()


async def _register_instance() -> dict:
    metadata = {
        "service": "http-server",
        "pid": os.getpid(),
    }
    return await asyncio.to_thread(
        etcd_cluster.etcd_instance_register,
        INSTANCE_NAME,
        INSTANCE_ADDRESS,
        metadata,
        INSTANCE_TTL,
    )


async def _register_instance_forever():
    while True:
        try:
            registered = await _register_instance()
            logger.info(f"Экземпляр приложения зарегистрирован в etcd: {registered}")
            return
        except Exception as e:
            logger.warning(f"Повторная регистрация в etcd не удалась: {e}")
            await asyncio.sleep(2)


async def register_instance_on_startup():
    for attempt in range(1, 11):
        try:
            registered = await _register_instance()
            logger.info(f"Экземпляр приложения зарегистрирован в etcd: {registered}")
            return
        except Exception as e:
            logger.warning(
                f"Не удалось зарегистрировать экземпляр в etcd "
                f"(попытка {attempt}/10): {e}"
            )
            await asyncio.sleep(2)

    logger.error(
        "Регистрация экземпляра приложения в etcd не удалась, "
        "продолжаем попытки в фоне"
    )
    task = asyncio.create_task(_register_instance_forever())
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)


async def stop_instance_heartbeat_on_shutdown():
    try:
        await asyncio.to_thread(etcd_cluster.etcd_instance_deregister, INSTANCE_NAME)
        logger.info(
            f"Heartbeat экземпляра {INSTANCE_NAME} остановлен. "
            "Активная запись будет удалена etcd по истечении аренды."
        )
    except Exception as e:
        logger.warning(f"Не удалось остановить heartbeat экземпляра: {e}")


@app.get("/nodes")
@app.get("/allNodes")
async def app_all_nodes():
    """Список всех узлов кластера приложения (не только активных)."""
    try:
        return JSONResponse(etcd_cluster.etcd_instance_list())
    except Exception as e:
        logger.warning(f"Ошибка: {e}", exc_info=True)
        raise HTTPException(status_code=503, detail=str(e))


@app.get("/instances")
async def app_instances():
    # Оставлено для совместимости с прежним именем эндпоинта.
    return await app_all_nodes()


@app.get("/activeNodes")
async def app_active_nodes():
    """Список активных узлов кластера приложения."""
    try:
        active = etcd_cluster.etcd_instance_list_active()
        try:
            total_registered = etcd_cluster.etcd_instance_list()["nodes_count"]
        except Exception as e:
            logger.warning(f"Не удалось получить список всех узлов: {e}")
            total_registered = active["active_count"]

        return JSONResponse({
            "total_registered": total_registered,
            "active_count": active["active_count"],
            "active_nodes": active["active_nodes"],
        })
    except Exception as e:
        logger.warning(f"Ошибка: {e}", exc_info=True)
        raise HTTPException(status_code=503, detail=str(e))


@app.get("/etcdNodes")
async def etcd_nodes():
    """Диагностика: список участников etcd (не узлов приложения)."""
    try:
        return JSONResponse(etcd_cluster.etcd_member_list())
    except Exception as e:
        logger.warning(f"Ошибка: {e}", exc_info=True)
        raise HTTPException(status_code=503, detail=str(e))


@app.get("/etcdActiveNodes")
async def etcd_active_nodes():
    """Диагностика: список доступных участников etcd."""
    try:
        return JSONResponse(etcd_cluster.etcd_member_list_active())
    except Exception as e:
        logger.warning(f"Ошибка: {e}", exc_info=True)
        raise HTTPException(status_code=503, detail=str(e))


def _next_instance_name() -> str:
    try:
        existing = {
            node.get("name")
            for node in etcd_cluster.etcd_instance_list()["nodes"]
            if isinstance(node, dict)
        }
    except Exception:
        existing = set()

    index = 1
    while f"http-server-{index}" in existing:
        index += 1
    return f"http-server-{index}"


async def _wait_for_instance_registration(name: str, timeout: float = 20.0) -> bool:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        try:
            nodes = await asyncio.to_thread(etcd_cluster.etcd_instance_list)
            active = await asyncio.to_thread(etcd_cluster.etcd_instance_list_active)
            all_names = {
                node.get("name")
                for node in nodes["nodes"]
                if isinstance(node, dict)
            }
            active_names = {
                node.get("name")
                for node in active["active_nodes"]
                if isinstance(node, dict)
            }
            if name in all_names and name in active_names:
                return True
        except Exception as e:
            logger.debug(f"Ожидание регистрации {name}: {e}")
        await asyncio.sleep(0.5)
    return False


@app.post("/addNode")
async def add_app_node(request: Request, name: str | None = None):
    """Создаёт новый контейнер приложения и ждёт его регистрации в etcd."""
    try:
        try:
            body = await request.json()
        except Exception:
            body = {}
        if name is None and isinstance(body, dict):
            name = body.get("name")

        name = (name or "").strip() or _next_instance_name()
        if not re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9.-]{0,61}[A-Za-z0-9])?", name):
            raise HTTPException(
                status_code=400,
                detail="name должен быть корректным именем Docker-контейнера",
            )

        address = f"http://{name}:8000"
        container = await asyncio.to_thread(
            docker_manager.create_app_container,
            name,
            {
                "ETCD_ENDPOINTS": ",".join(etcd_cluster.ETCD_NODES),
                "APP_INSTANCE_NAME": name,
                "APP_INSTANCE_ADDRESS": address,
                "APP_INSTANCE_TTL": str(INSTANCE_TTL),
            },
        )

        registered = await _wait_for_instance_registration(name)
        result = {
            **container,
            "address": address,
            "registered": registered,
        }
        logger.info(f"Добавлен новый узел приложения: {result}")
        return JSONResponse(result, status_code=201 if registered else 202)
    except HTTPException:
        raise
    except Exception as e:
        logger.warning(f"Ошибка добавления узла: {e}", exc_info=True)
        raise HTTPException(status_code=503, detail=str(e))


@app.post("/addEtcdNode")
async def etcd_add_node(peer_url: str, is_learner: bool = True):
    """Диагностическое добавление участника etcd (не используется кластером приложения)."""
    if not peer_url.startswith(("http://", "https://")):
        raise HTTPException(
            status_code=400,
            detail="peer_url должен начинаться с http:// или https://",
        )
    try:
        added_node = etcd_cluster.etcd_member_add(
            peer_url,
            is_learner=is_learner,
        )
        logger.info(f"В кластер etcd добавлен узел: {added_node}")
        return JSONResponse(added_node)
    except Exception as e:
        logger.warning(f"Ошибка: {e}", exc_info=True)
        raise HTTPException(status_code=503, detail=str(e))

# if __name__ == "__main__":
#     import uvicorn
#     uvicorn.run("main:app", host="127.0.0.1", port=8000, reload=True)