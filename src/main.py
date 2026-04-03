# FastAPI app entry point — fully wired in Wave 4
from fastapi import FastAPI

app = FastAPI(
    title="Universal Order Ingestion Service",
    version="0.1.0",
)


@app.get("/health")
async def health_check():
    return {"status": "healthy"}
