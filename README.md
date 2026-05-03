# Notification Service

Owns `notifications_log`. The demo uses it to persist order/payment notifications with masked destinations.

## Run locally

```bash
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8006
```

## Main endpoints

- `POST /v1/notifications`
- `GET /v1/notifications`
- `GET /v1/notifications/{notification_id}`
