"""A FastAPI app that runs jobs from jobferry.

  pip install fastapi uvicorn
  QUEUE_SECRET=sqs_... uvicorn handler:app --host 0.0.0.0 --port 8000

0.0.0.0 lets the container reach it on Linux. Every request without a right signature is refused.
"""
import hashlib, hmac, json, os, time

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse

app = FastAPI()
SECRET = os.environ["QUEUE_SECRET"].encode()


async def queue_job(request: Request) -> dict:
    """Only jobferry may call these routes: checks the signature, over the path and the raw body, before reading it."""
    body = await request.body()
    timestamp = request.headers.get("x-queue-timestamp", "")
    # scope["path"] is the path that was routed; request.url is rebuilt from the Host header, which the sender picks
    signed = f"{timestamp}.{request.scope['path']}.".encode() + body
    good = hmac.new(SECRET, signed, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(good.encode(), request.headers.get("x-queue-signature", "").encode()):
        raise HTTPException(401, "bad signature")
    if abs(time.time() - int(timestamp)) > 300:
        raise HTTPException(401, "too old")
    return json.loads(body)  # id, queue, key, attempt, payload


done: set[int] = set()  # in a real app: a unique column in your database


@app.post("/queue/score")
def score(job: dict = Depends(queue_job)):  # def, not async def: slow code here does not block the server
    if job["id"] in done:  # delivery is at least once, so the same job can come again
        return {"ok": True}
    if job["payload"].get("busy") and job["attempt"] == 1:  # the AI provider said 429: wait, without using up an attempt
        return JSONResponse({"retry_after_s": 1}, 429)
    print("scoring", job["payload"], "for", job["key"], flush=True)
    done.add(job["id"])
    return {"ok": True}  # 2xx = done. An exception gives a 500, and the job is tried again later.
