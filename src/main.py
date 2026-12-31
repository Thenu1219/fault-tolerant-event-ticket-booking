from contextlib import asynccontextmanager
import os

from fastapi import FastAPI

from src.api.internal import router
from src.api.public import router as public_router
from src.config import NodeConfig, load_config
from src.node import NodeRuntime


def create_app(config: NodeConfig | None = None, *, enable_faults: bool | None = None) -> FastAPI:
    """Create an import-safe app; a configured runtime exists only in lifespan."""
    if enable_faults is None:
        setting = os.environ.get("FTB_ENABLE_FAULTS", "0")
        if setting not in ("0", "1"):
            raise ValueError("FTB_ENABLE_FAULTS must be 0 or 1")
        enable_faults = setting == "1"
    elif type(enable_faults) is not bool:
        raise ValueError("Invalid fault enablement")

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        runtime = NodeRuntime(load_config() if config is None else config,
                              **({"enable_faults": True} if enable_faults else {}))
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
    if enable_faults:
        from src.api.faults import router as fault_router
        from src.api.clock import router as clock_router
        application.include_router(fault_router)
        application.include_router(clock_router)

    @application.get("/health")
    def health_check():
        return {"status": "ok"}

    return application


app = create_app()
