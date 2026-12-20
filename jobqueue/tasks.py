"""Demo tasks. Real projects replace these with their own business logic.

Rule for every task here: running it TWICE must be harmless (idempotent),
because retries and crash recovery mean a job can legitimately run twice."""
import os
import time

from jobqueue import config
from jobqueue.redis_client import get_redis
from jobqueue.registry import JobContext, task


def _atomic_write(path: str, data: bytes) -> None:
    """Write to a temp file, then rename. A crash mid-write can never leave
    a half-written file at `path`, and re-running just overwrites it."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "wb") as f:
        f.write(data)
    os.replace(tmp, path)


# ------------------------------------------------------------------ e-mail
@task("send_email", timeout=30)
def send_email(payload: dict, ctx: JobContext):
    """Pretend to send an e-mail. The 'sent mail' is a file named after the
    JOB ID, so a duplicate run overwrites the same file instead of sending a
    second mail. (A real provider offers the same trick: an idempotency key.)"""
    time.sleep(0.2)  # simulate network latency to the mail server
    body = f"To: {payload.get('to')}\nSubject: {payload.get('subject')}\n\n{payload.get('body', '')}\n"
    path = os.path.join(config.OUTPUT_DIR, "emails", f"{ctx.job_id}.txt")
    _atomic_write(path, body.encode())
    return {"delivered_to": payload.get("to"), "file": path}


# --------------------------------------------------------------------- PDF
def build_minimal_pdf(title: str, lines: list[str]) -> bytes:
    """Hand-build a tiny valid one-page PDF (no external library needed)."""
    def esc(s: str) -> str:
        return str(s).replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")

    ops = ["BT", "/F1 18 Tf", "72 740 Td", f"({esc(title)}) Tj", "/F1 12 Tf"]
    for line in lines:
        ops += ["0 -22 Td", f"({esc(line)}) Tj"]
    ops.append("ET")
    stream = "\n".join(ops).encode("latin-1", "replace")
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R "
        b"/Resources << /Font << /F1 5 0 R >> >> >>",
        b"<< /Length " + str(len(stream)).encode() + b" >>\nstream\n" + stream + b"\nendstream",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    ]
    out = bytearray(b"%PDF-1.4\n")
    offsets = []
    for i, obj in enumerate(objects, start=1):
        offsets.append(len(out))
        out += f"{i} 0 obj\n".encode() + obj + b"\nendobj\n"
    xref_pos = len(out)
    out += f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode()
    for off in offsets:
        out += f"{off:010d} 00000 n \n".encode()
    out += (f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\n"
            f"startxref\n{xref_pos}\n%%EOF\n").encode()
    return bytes(out)


@task("generate_pdf", timeout=60)
def generate_pdf(payload: dict, ctx: JobContext):
    pdf = build_minimal_pdf(payload.get("title", "Untitled"), payload.get("lines", []))
    path = os.path.join(config.OUTPUT_DIR, "pdfs", f"{ctx.job_id}.pdf")
    _atomic_write(path, pdf)
    return {"file": path, "bytes": len(pdf)}


# ------------------------------------------------------------------- image
@task("process_image", timeout=120)
def process_image(payload: dict, ctx: JobContext):
    """Make a gradient image (PPM format) and a half-size thumbnail of it:
    a stand-in for CPU-heavy image work."""
    w = min(int(payload.get("width", 200)), 512)
    h = min(int(payload.get("height", 200)), 512)
    pixels = [bytes((x * 255 // w, y * 255 // h, 128)) for y in range(h) for x in range(w)]
    full = b"P6\n%d %d\n255\n" % (w, h) + b"".join(pixels)
    tw, th = w // 2, h // 2
    thumb_px = [pixels[(y * 2) * w + (x * 2)] for y in range(th) for x in range(tw)]
    thumb = b"P6\n%d %d\n255\n" % (tw, th) + b"".join(thumb_px)
    base = os.path.join(config.OUTPUT_DIR, "images", ctx.job_id)
    _atomic_write(base + ".ppm", full)
    _atomic_write(base + "_thumb.ppm", thumb)
    return {"size": [w, h], "thumbnail": [tw, th]}


# ------------------------------------------------- tiny tasks for testing
@task("add")
def add(payload: dict, ctx: JobContext):
    return payload["a"] + payload["b"]


@task("sleep")
def sleep_task(payload: dict, ctx: JobContext):
    time.sleep(float(payload.get("seconds", 1)))
    return {"slept": payload.get("seconds", 1)}


@task("always_fail")
def always_fail(payload: dict, ctx: JobContext):
    raise RuntimeError("this task always fails (used to demo retries + DLQ)")


@task("flaky")
def flaky(payload: dict, ctx: JobContext):
    """Fails until attempt number > fail_times, then succeeds."""
    if ctx.attempt <= int(payload.get("fail_times", 2)):
        raise RuntimeError(f"transient failure on attempt {ctx.attempt}")
    return {"succeeded_on_attempt": ctx.attempt}


# ------------------------------------------------------ chaos-test helpers
@task("record_effect", timeout=30)
def record_effect(payload: dict, ctx: JobContext):
    """Idempotent side effect: SADD into a set. Running twice changes nothing.
    `runs` counts every start, so the chaos test can show duplicates."""
    r = get_redis()
    r.hincrby(f"{config.KEY_PREFIX}chaos:runs", ctx.job_id, 1)   # counts every START
    time.sleep(float(payload.get("work_seconds", 0.05)))          # a kill here = half-done job
    r.sadd(f"{config.KEY_PREFIX}chaos:effects", ctx.job_id)
    return "ok"


@task("crash_once", timeout=30)
def crash_once(payload: dict, ctx: JobContext):
    """Kills the whole worker process on the first attempt (simulates a
    crash/OOM-kill); behaves on the retry."""
    if ctx.attempt == 1:
        os._exit(137)
    return {"recovered_on_attempt": ctx.attempt}


@task("poison", timeout=30)
def poison(payload: dict, ctx: JobContext):
    """Always kills its worker: the 'poison pill' that must end in the DLQ
    instead of crashing workers forever."""
    os._exit(137)
