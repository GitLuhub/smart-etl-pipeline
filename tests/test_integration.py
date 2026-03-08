"""
Tests de integración — requieren Docker en ejecución (testcontainers).

Ejecutar solo integración:   pytest -m integration
Excluir integración:         pytest -m "not integration"
"""
import pytest
import pandas as pd
from datetime import date, datetime, timedelta
from sqlalchemy import text

import pipeline
from pipeline import cargar_datos, registrar_log_db, ejecutar_pipeline

pytestmark = pytest.mark.integration


# ── cargar_datos ─────────────────────────────────────────────────────────────

class TestCargarDatos:
    def _df_usuario(self, nombre='Juan Perez', email='juan@test.com', pais='Mexico',
                    ciudad='Ciudad De Mexico', categoria='VETERANO'):
        return pd.DataFrame({
            'nombre': [nombre],
            'email': [email],
            'fecha_registro': [date(2023, 10, 1)],
            'pais': [pais],
            'ciudad': [ciudad],
            'categoria_usuario': [categoria],
        })

    def test_inserta_nuevo_registro(self, pg_engine, limpiar_tablas):
        cargar_datos(self._df_usuario(), pg_engine)
        with pg_engine.connect() as conn:
            row = conn.execute(
                text("SELECT nombre, pais, categoria_usuario FROM usuarios_verificados WHERE email = 'juan@test.com'")
            ).fetchone()
        assert row is not None
        assert row.nombre == 'Juan Perez'
        assert row.pais == 'Mexico'
        assert row.categoria_usuario == 'VETERANO'

    def test_upsert_actualiza_registro_existente_sin_duplicar(self, pg_engine, limpiar_tablas):
        cargar_datos(self._df_usuario(), pg_engine)
        cargar_datos(self._df_usuario(nombre='Juan Actualizado', pais='Argentina'), pg_engine)

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text("SELECT nombre, pais FROM usuarios_verificados WHERE email = 'juan@test.com'")
            ).fetchall()
        assert len(rows) == 1
        assert rows[0].nombre == 'Juan Actualizado'
        assert rows[0].pais == 'Argentina'

    def test_inserta_multiples_registros(self, pg_engine, limpiar_tablas):
        df = pd.DataFrame({
            'nombre': ['Ana', 'Carlos'],
            'email': ['ana@test.com', 'carlos@test.com'],
            'fecha_registro': [date(2023, 1, 1), date(2023, 2, 1)],
            'pais': ['Colombia', 'Chile'],
            'ciudad': ['Bogota', 'Santiago'],
            'categoria_usuario': ['VETERANO', 'VETERANO'],
        })
        cargar_datos(df, pg_engine)
        with pg_engine.connect() as conn:
            count = conn.execute(text('SELECT COUNT(*) FROM usuarios_verificados')).scalar()
        assert count == 2

    def test_upsert_no_modifica_fecha_carga_original(self, pg_engine, limpiar_tablas):
        cargar_datos(self._df_usuario(), pg_engine)
        with pg_engine.connect() as conn:
            fecha_original = conn.execute(
                text("SELECT fecha_carga FROM usuarios_verificados WHERE email = 'juan@test.com'")
            ).scalar()

        cargar_datos(self._df_usuario(nombre='Juan V2'), pg_engine)
        with pg_engine.connect() as conn:
            fecha_tras_upsert = conn.execute(
                text("SELECT fecha_carga FROM usuarios_verificados WHERE email = 'juan@test.com'")
            ).scalar()

        assert fecha_original == fecha_tras_upsert


# ── registrar_log_db ─────────────────────────────────────────────────────────

class TestRegistrarLogDb:
    def test_inserta_log_de_exito(self, pg_engine, limpiar_tablas):
        registrar_log_db(pg_engine, 'EXITO', filas_procesadas=5, filas_rechazadas=2,
                         start_time=datetime.now())
        with pg_engine.connect() as conn:
            row = conn.execute(
                text('SELECT estado, filas_procesadas, filas_rechazadas FROM pipeline_logs ORDER BY log_id DESC LIMIT 1')
            ).fetchone()
        assert row.estado == 'EXITO'
        assert row.filas_procesadas == 5
        assert row.filas_rechazadas == 2

    def test_inserta_log_de_error_con_mensaje(self, pg_engine, limpiar_tablas):
        registrar_log_db(pg_engine, 'ERROR', error_msg='Conexión rechazada por el host',
                         start_time=datetime.now())
        with pg_engine.connect() as conn:
            row = conn.execute(
                text('SELECT estado, mensaje_error FROM pipeline_logs ORDER BY log_id DESC LIMIT 1')
            ).fetchone()
        assert row.estado == 'ERROR'
        assert 'Conexión rechazada' in row.mensaje_error

    def test_log_registra_fecha_inicio_y_fin(self, pg_engine, limpiar_tablas):
        inicio = datetime.now()
        registrar_log_db(pg_engine, 'EXITO', start_time=inicio)
        with pg_engine.connect() as conn:
            row = conn.execute(
                text('SELECT fecha_inicio, fecha_fin FROM pipeline_logs ORDER BY log_id DESC LIMIT 1')
            ).fetchone()
        assert row.fecha_inicio is not None
        assert row.fecha_fin is not None
        assert row.fecha_fin >= row.fecha_inicio

    def test_mensaje_error_vacio_cuando_no_hay_error(self, pg_engine, limpiar_tablas):
        registrar_log_db(pg_engine, 'EXITO', start_time=datetime.now())
        with pg_engine.connect() as conn:
            row = conn.execute(
                text('SELECT mensaje_error FROM pipeline_logs ORDER BY log_id DESC LIMIT 1')
            ).fetchone()
        assert row.mensaje_error == ''


# ── Pipeline completo (end-to-end) ───────────────────────────────────────────

class TestPipelineCompleto:
    CSV_VALIDO = (
        'nombre,email,fecha_registro\n'
        'Juan Perez,juan@example.com,2023-10-01\n'
        'Maria Lopez,maria@example.com,2023-10-02\n'
        ',sin_nombre@example.com,2023-10-03\n'       # rechazada: nombre nulo
        'Carlos Diaz,carlos@example.com,fecha_mala\n' # rechazada: fecha inválida
        'Juan Perez,juan@example.com,2023-10-01\n'    # rechazada: duplicado
    )
    JSON_ENRICH = '[{"email": "juan@example.com", "pais": "Mexico", "ciudad": "CDMX"}]'

    def _setup_archivos(self, tmp_path):
        (tmp_path / 'datos_origen.csv').write_text(self.CSV_VALIDO)
        (tmp_path / 'datos_enriquecimiento.json').write_text(self.JSON_ENRICH)

    def _parchear_pipeline(self, monkeypatch, tmp_path, pg_engine):
        monkeypatch.chdir(tmp_path)
        url = pg_engine.url
        monkeypatch.setattr(pipeline, 'DB_USER', url.username)
        monkeypatch.setattr(pipeline, 'DB_PASS', url.password or '')
        monkeypatch.setattr(pipeline, 'DB_HOST', url.host)
        monkeypatch.setattr(pipeline, 'DB_PORT', str(url.port))
        monkeypatch.setattr(pipeline, 'DB_NAME', url.database)

    def test_carga_solo_filas_validas(self, pg_engine, limpiar_tablas, tmp_path, monkeypatch):
        self._setup_archivos(tmp_path)
        self._parchear_pipeline(monkeypatch, tmp_path, pg_engine)

        ejecutar_pipeline()

        with pg_engine.connect() as conn:
            count = conn.execute(text('SELECT COUNT(*) FROM usuarios_verificados')).scalar()
        assert count == 2  # juan y maria

    def test_registra_log_de_exito(self, pg_engine, limpiar_tablas, tmp_path, monkeypatch):
        self._setup_archivos(tmp_path)
        self._parchear_pipeline(monkeypatch, tmp_path, pg_engine)

        ejecutar_pipeline()

        with pg_engine.connect() as conn:
            row = conn.execute(
                text('SELECT estado, filas_procesadas, filas_rechazadas FROM pipeline_logs ORDER BY log_id DESC LIMIT 1')
            ).fetchone()
        assert row.estado == 'EXITO'
        assert row.filas_procesadas == 2
        assert row.filas_rechazadas == 3

    def test_enriquece_con_datos_del_json(self, pg_engine, limpiar_tablas, tmp_path, monkeypatch):
        self._setup_archivos(tmp_path)
        self._parchear_pipeline(monkeypatch, tmp_path, pg_engine)

        ejecutar_pipeline()

        with pg_engine.connect() as conn:
            row = conn.execute(
                text("SELECT pais, ciudad FROM usuarios_verificados WHERE email = 'juan@example.com'")
            ).fetchone()
        assert row.pais == 'Mexico'

    def test_segunda_ejecucion_es_idempotente(self, pg_engine, limpiar_tablas, tmp_path, monkeypatch):
        self._setup_archivos(tmp_path)
        self._parchear_pipeline(monkeypatch, tmp_path, pg_engine)

        ejecutar_pipeline()
        ejecutar_pipeline()  # segunda vez: debe hacer upsert, no duplicar

        with pg_engine.connect() as conn:
            count = conn.execute(text('SELECT COUNT(*) FROM usuarios_verificados')).scalar()
        assert count == 2

    def test_pipeline_registra_error_cuando_csv_no_existe(self, pg_engine, limpiar_tablas,
                                                           tmp_path, monkeypatch):
        # Solo el JSON existe, el CSV no
        (tmp_path / 'datos_enriquecimiento.json').write_text(self.JSON_ENRICH)
        self._parchear_pipeline(monkeypatch, tmp_path, pg_engine)

        ejecutar_pipeline()

        with pg_engine.connect() as conn:
            row = conn.execute(
                text('SELECT estado FROM pipeline_logs ORDER BY log_id DESC LIMIT 1')
            ).fetchone()
        assert row.estado == 'ERROR'
