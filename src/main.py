from fastapi import FastAPI

app = FastAPI(
    title="Fault-Tolerant Event Ticket Booking System",
    version="0.1.0"
)


@app.get("/health")
def health_check():
    return {"status": "ok"}
