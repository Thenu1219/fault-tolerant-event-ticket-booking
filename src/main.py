from contextlib import asynccontextmanager

from fastapi import FastAPI

from src.api.internal import router
from src.api.public import router as public_router
from src.config import NodeConfig, load_config
from src.node import NodeRuntime


def create_app(config: NodeConfig | None = None) -> FastAPI:
    """Create an import-safe app; a configured runtime exists only in lifespan."""
    @asynccontextmanager
    async def lifespan(application: FastAPI):
        runtime = NodeRuntime(load_config() if config is None else config)
        application.state.runtime = None
        # start() cleans partial startup resources before propagating failure.
        await runtime.start()
        application.state.runtime = runtime
        try:
            yield
        finally:
            application.state.runtime = None
            await runtime.stop()

    application = FastAPI(
        title="Fault-Tolerant Event Ticket Booking System",
        version="0.1.0",
        lifespan=lifespan,
    )
    application.include_router(router)
    application.include_router(public_router)

    @application.get("/health")
    def health_check():
        return {"status": "ok"}

    return application


app = create_app()
