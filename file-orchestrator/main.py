"""Ponto de entrada do Databricks App (e do modo local)."""

import logging
import os

import uvicorn

from server.app import create_app

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

app = create_app()

if __name__ == "__main__":
    # Databricks Apps informa a porta em DATABRICKS_APP_PORT.
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("DATABRICKS_APP_PORT", "8000")))
