import pytest
import pandas as pd
from datetime import date, timedelta
from pathlib import Path
from sqlalchemy import create_engine, text

SCHEMA_PATH = Path(__file__).parent.parent / 'init_db' / '01_init.sql'


# ── Fixtures de datos para tests unitarios ───────────────────────────────────

@pytest.fixture
def df_raw_valido():
    return pd.DataFrame({
        'nombre': ['Juan Perez', 'Maria Lopez', 'Ana Gomez'],
        'email': ['juan@example.com', 'MARIA@example.com', ' ana@example.com '],
        'fecha_registro': ['2023-10-01', '2023-10-02', '2023-10-05'],
    })


@pytest.fixture
def df_enriquecimiento():
    return pd.DataFrame({
        'email': ['juan@example.com', 'maria@example.com'],
        'pais': ['mexico', 'argentina'],
        'ciudad': ['ciudad de mexico', 'buenos aires'],
    })


@pytest.fixture
def df_limpio():
    return pd.DataFrame({
        'nombre': ['Juan Perez', 'Maria Lopez', 'Ana Gomez'],
        'email': ['juan@example.com', 'maria@example.com', 'ana@example.com'],
        'fecha_registro': [
            date.today() - timedelta(days=100),
            date.today() - timedelta(days=500),
            date.today() - timedelta(days=800),
        ],
    })


# ── Fixtures de base de datos para tests de integración ─────────────────────

@pytest.fixture(scope='session')
def pg_engine():
    from testcontainers.postgres import PostgresContainer
    with PostgresContainer('postgres:15-alpine') as container:
        engine = create_engine(container.get_connection_url())
        with engine.begin() as conn:
            conn.execute(text(SCHEMA_PATH.read_text()))
        yield engine
        engine.dispose()


@pytest.fixture
def limpiar_tablas(pg_engine):
    """Trunca las tablas antes de cada test de integración."""
    with pg_engine.begin() as conn:
        conn.execute(text(
            'TRUNCATE usuarios_verificados, pipeline_logs RESTART IDENTITY CASCADE'
        ))
    yield
