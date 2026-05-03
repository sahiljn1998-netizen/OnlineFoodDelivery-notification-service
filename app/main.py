import json
import logging
import os
import time
import uuid
from datetime import datetime
from typing import Optional

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import Column, DateTime, Integer, String, Text, create_engine, text
from sqlalchemy.orm import Session, declarative_base, sessionmaker


SERVICE_NAME = "notification-service"
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./data/notification.db")

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(message)s")
logger = logging.getLogger(SERVICE_NAME)

if DATABASE_URL.startswith("sqlite:///"):
    db_path = DATABASE_URL.replace("sqlite:///", "", 1)
    db_dir = os.path.dirname(db_path)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)

engine = create_engine(
    DATABASE_URL,
    connect_args={"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {},
)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

REQUEST_COUNT = Counter("http_requests_total", "Total HTTP requests", ["service", "method", "path", "status"])
REQUEST_LATENCY = Histogram("http_request_duration_seconds", "HTTP request duration in seconds", ["service", "method", "path"])
NOTIFICATIONS_SENT = Counter("notifications_sent_total", "Notifications recorded by channel and event", ["channel", "event_type"])


class NotificationLog(Base):
    __tablename__ = "notifications_log"

    notification_id = Column(Integer, primary_key=True, index=True)
    order_id = Column(Integer, nullable=True, index=True)
    customer_id = Column(Integer, nullable=True, index=True)
    channel = Column(String(20), nullable=False, index=True)
    destination = Column(String(180), nullable=False)
    event_type = Column(String(80), nullable=False, index=True)
    status = Column(String(20), nullable=False, default="SENT", index=True)
    payload_json = Column(Text, nullable=False, default="{}")
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)


class NotificationCreate(BaseModel):
    order_id: Optional[int] = None
    customer_id: Optional[int] = None
    channel: str = Field(..., pattern="^(EMAIL|SMS|APP)$")
    destination: str = Field(..., min_length=2, max_length=180)
    event_type: str = Field(..., min_length=2, max_length=80)
    payload: dict = Field(default_factory=dict)


class NotificationOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    notification_id: int
    order_id: Optional[int] = None
    customer_id: Optional[int] = None
    channel: str
    destination: str
    event_type: str
    status: str
    payload_json: str
    created_at: datetime


class NotificationPage(BaseModel):
    page: int
    size: int
    total: int
    items: list[NotificationOut]


class ErrorResponse(BaseModel):
    code: str
    message: str
    correlationId: str


app = FastAPI(
    title="Online Food Delivery - Notification Service",
    version="1.0.0",
    description="Owns notification logs for order, payment, and delivery updates.",
)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def error_payload(request: Request, code: str, message: str) -> dict:
    return {
        "code": code,
        "message": message,
        "correlationId": getattr(request.state, "correlation_id", "unknown"),
    }


def fail(status_code: int, code: str, message: str):
    raise HTTPException(status_code=status_code, detail={"code": code, "message": message})


def route_path(request: Request) -> str:
    route = request.scope.get("route")
    return getattr(route, "path", request.url.path)


def masked_destination(destination: str) -> str:
    if "@" in destination:
        name, domain = destination.split("@", 1)
        return f"{name[:2]}***@{domain}"
    if len(destination) > 4:
        return f"***{destination[-4:]}"
    return "***"


@app.middleware("http")
async def correlation_logging_metrics(request: Request, call_next):
    correlation_id = request.headers.get("X-Correlation-Id") or str(uuid.uuid4())
    request.state.correlation_id = correlation_id
    started = time.perf_counter()
    status_code = 500
    path = route_path(request)
    try:
        response = await call_next(request)
        status_code = response.status_code
        response.headers["X-Correlation-Id"] = correlation_id
        return response
    finally:
        latency_ms = round((time.perf_counter() - started) * 1000, 2)
        REQUEST_COUNT.labels(SERVICE_NAME, request.method, path, str(status_code)).inc()
        REQUEST_LATENCY.labels(SERVICE_NAME, request.method, path).observe(latency_ms / 1000)
        logger.info(
            json.dumps(
                {
                    "service": SERVICE_NAME,
                    "correlationId": correlation_id,
                    "method": request.method,
                    "path": path,
                    "status": status_code,
                    "latencyMs": latency_ms,
                }
            )
        )


@app.exception_handler(HTTPException)
async def http_exception_handler(request: Request, exc: HTTPException):
    detail = exc.detail if isinstance(exc.detail, dict) else {"code": "HTTP_ERROR", "message": str(exc.detail)}
    return JSONResponse(
        status_code=exc.status_code,
        content=error_payload(request, detail.get("code", "HTTP_ERROR"), detail.get("message", "Request failed")),
    )


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(status_code=422, content=error_payload(request, "VALIDATION_ERROR", "Request validation failed"))


@app.on_event("startup")
def on_startup():
    Base.metadata.create_all(bind=engine)


@app.get("/health")
def health(db: Session = Depends(get_db)):
    db.execute(text("SELECT 1"))
    return {"status": "ok", "service": SERVICE_NAME}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/v1/notifications", response_model=NotificationOut, status_code=201)
def create_notification(payload: NotificationCreate, db: Session = Depends(get_db)):
    log = NotificationLog(
        order_id=payload.order_id,
        customer_id=payload.customer_id,
        channel=payload.channel,
        destination=masked_destination(payload.destination),
        event_type=payload.event_type,
        status="SENT",
        payload_json=json.dumps(payload.payload, sort_keys=True),
        created_at=datetime.utcnow(),
    )
    db.add(log)
    db.commit()
    db.refresh(log)
    NOTIFICATIONS_SENT.labels(payload.channel, payload.event_type).inc()
    return log


@app.get("/v1/notifications", response_model=NotificationPage)
def list_notifications(
    page: int = Query(1, ge=1),
    size: int = Query(20, ge=1, le=100),
    order_id: Optional[int] = None,
    customer_id: Optional[int] = None,
    event_type: Optional[str] = None,
    db: Session = Depends(get_db),
):
    query = db.query(NotificationLog)
    if order_id:
        query = query.filter(NotificationLog.order_id == order_id)
    if customer_id:
        query = query.filter(NotificationLog.customer_id == customer_id)
    if event_type:
        query = query.filter(NotificationLog.event_type == event_type)
    total = query.count()
    items = query.order_by(NotificationLog.notification_id.desc()).offset((page - 1) * size).limit(size).all()
    return {"page": page, "size": size, "total": total, "items": items}


@app.get("/v1/notifications/{notification_id}", response_model=NotificationOut)
def get_notification(notification_id: int, db: Session = Depends(get_db)):
    notification = db.get(NotificationLog, notification_id)
    if not notification:
        fail(404, "NOTIFICATION_NOT_FOUND", "Notification not found")
    return notification
