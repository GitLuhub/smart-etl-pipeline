"""
Tests unitarios — no requieren base de datos.
Cubren: extraer_datos, extraer_enriquecimiento, aplicar_calidad_datos, transformar_datos.
"""
import pytest
import pandas as pd
from datetime import date, timedelta

from pipeline import (
    aplicar_calidad_datos,
    transformar_datos,
    extraer_datos,
    extraer_enriquecimiento,
)


# ── extraer_datos ────────────────────────────────────────────────────────────

class TestExtraerDatos:
    def test_retorna_dataframe_con_columnas_esperadas(self, tmp_path, monkeypatch):
        csv = tmp_path / 'datos_origen.csv'
        csv.write_text('nombre,email,fecha_registro\nJuan,juan@b.com,2023-01-01\n')
        monkeypatch.chdir(tmp_path)
        result = extraer_datos()
        assert list(result.columns) == ['nombre', 'email', 'fecha_registro']

    def test_carga_todas_las_filas(self, tmp_path, monkeypatch):
        csv = tmp_path / 'datos_origen.csv'
        csv.write_text('nombre,email,fecha_registro\nA,a@b.com,2023-01-01\nB,b@b.com,2023-01-02\n')
        monkeypatch.chdir(tmp_path)
        result = extraer_datos()
        assert len(result) == 2


# ── extraer_enriquecimiento ──────────────────────────────────────────────────

class TestExtraerEnriquecimiento:
    def test_normaliza_email_a_lowercase_y_strip(self, tmp_path, monkeypatch):
        json = tmp_path / 'datos_enriquecimiento.json'
        json.write_text('[{"email": "  JUAN@EXAMPLE.COM  ", "pais": "Mexico", "ciudad": "CDMX"}]')
        monkeypatch.chdir(tmp_path)
        result = extraer_enriquecimiento()
        assert result.iloc[0]['email'] == 'juan@example.com'

    def test_retorna_todas_las_filas(self, tmp_path, monkeypatch):
        json = tmp_path / 'datos_enriquecimiento.json'
        json.write_text(
            '[{"email": "a@b.com", "pais": "X", "ciudad": "Y"},'
            ' {"email": "c@d.com", "pais": "Z", "ciudad": "W"}]'
        )
        monkeypatch.chdir(tmp_path)
        result = extraer_enriquecimiento()
        assert len(result) == 2


# ── aplicar_calidad_datos ────────────────────────────────────────────────────

class TestAplicarCalidadDatos:
    def _df(self, **kwargs):
        base = {'nombre': 'Juan', 'email': 'a@b.com', 'fecha_registro': '2023-01-01'}
        base.update(kwargs)
        return pd.DataFrame({k: [v] for k, v in base.items()})

    def test_elimina_duplicados_por_email(self):
        df = pd.DataFrame({
            'nombre': ['Juan', 'Juan'],
            'email': ['a@b.com', 'a@b.com'],
            'fecha_registro': ['2023-01-01', '2023-01-01'],
        })
        result, procesadas, rechazadas = aplicar_calidad_datos(df)
        assert len(result) == 1
        assert procesadas == 1
        assert rechazadas == 1

    def test_elimina_filas_con_nombre_nulo(self):
        df = pd.DataFrame({
            'nombre': [None, 'Maria'],
            'email': ['a@b.com', 'b@b.com'],
            'fecha_registro': ['2023-01-01', '2023-01-01'],
        })
        result, _, _ = aplicar_calidad_datos(df)
        assert len(result) == 1
        assert result.iloc[0]['email'] == 'b@b.com'

    def test_elimina_filas_con_email_nulo(self):
        df = pd.DataFrame({
            'nombre': ['Juan', 'Maria'],
            'email': [None, 'b@b.com'],
            'fecha_registro': ['2023-01-01', '2023-01-01'],
        })
        result, _, _ = aplicar_calidad_datos(df)
        assert len(result) == 1

    def test_elimina_filas_con_fecha_invalida(self):
        df = pd.DataFrame({
            'nombre': ['Juan', 'Maria'],
            'email': ['a@b.com', 'b@b.com'],
            'fecha_registro': ['fecha_invalida', '2023-01-01'],
        })
        result, _, _ = aplicar_calidad_datos(df)
        assert len(result) == 1
        assert result.iloc[0]['email'] == 'b@b.com'

    def test_rechaza_email_con_formato_invalido(self):
        df = pd.DataFrame({
            'nombre': ['Juan', 'Maria'],
            'email': ['no_es_un_email', 'b@b.com'],
            'fecha_registro': ['2023-01-01', '2023-01-01'],
        })
        result, _, _ = aplicar_calidad_datos(df)
        assert len(result) == 1
        assert result.iloc[0]['email'] == 'b@b.com'

    def test_normaliza_nombre_a_title_case(self):
        df = self._df(nombre='  juan perez  ')
        result, _, _ = aplicar_calidad_datos(df)
        assert result.iloc[0]['nombre'] == 'Juan Perez'

    def test_normaliza_email_lowercase_y_strip(self):
        df = self._df(email='  JUAN@EXAMPLE.COM  ')
        result, _, _ = aplicar_calidad_datos(df)
        assert result.iloc[0]['email'] == 'juan@example.com'

    def test_fecha_registro_se_convierte_a_date(self):
        df = self._df(fecha_registro='2023-10-01')
        result, _, _ = aplicar_calidad_datos(df)
        assert isinstance(result.iloc[0]['fecha_registro'], date)

    def test_contadores_procesadas_y_rechazadas(self):
        # fila 1: válida → procesada
        # fila 2: nombre None → rechazada
        # fila 3: duplicado de email fila 1 → rechazada
        # fila 4: email sin formato → rechazada
        df = pd.DataFrame({
            'nombre': ['Juan', None, 'Clon', 'Carlos'],
            'email': ['a@b.com', 'b@b.com', 'a@b.com', 'no_email'],
            'fecha_registro': ['2023-01-01'] * 4,
        })
        result, procesadas, rechazadas = aplicar_calidad_datos(df)
        assert procesadas == 1
        assert rechazadas == 3


# ── transformar_datos ────────────────────────────────────────────────────────

class TestTransformarDatos:
    def _df_enrich_vacio(self):
        return pd.DataFrame(columns=['email', 'pais', 'ciudad'])

    def test_join_agrega_pais_y_ciudad(self, df_limpio, df_enriquecimiento):
        result = transformar_datos(df_limpio, df_enriquecimiento)
        juan = result[result['email'] == 'juan@example.com'].iloc[0]
        assert juan['pais'] == 'Mexico'
        assert juan['ciudad'] == 'Ciudad De Mexico'

    def test_usuario_sin_match_tiene_nan_en_campos_enriquecidos(self, df_limpio, df_enriquecimiento):
        result = transformar_datos(df_limpio, df_enriquecimiento)
        ana = result[result['email'] == 'ana@example.com'].iloc[0]
        assert pd.isna(ana['pais'])
        assert pd.isna(ana['ciudad'])

    def test_normaliza_pais_y_ciudad_title_case(self, df_limpio, df_enriquecimiento):
        result = transformar_datos(df_limpio, df_enriquecimiento)
        maria = result[result['email'] == 'maria@example.com'].iloc[0]
        assert maria['ciudad'] == 'Buenos Aires'
        assert maria['pais'] == 'Argentina'

    def test_categoria_nuevo_menos_de_365_dias(self, df_enriquecimiento):
        df = pd.DataFrame({
            'nombre': ['A'], 'email': ['a@b.com'],
            'fecha_registro': [date.today() - timedelta(days=100)],
        })
        result = transformar_datos(df, self._df_enrich_vacio())
        assert result.iloc[0]['categoria_usuario'] == 'NUEVO'

    def test_categoria_activo_entre_365_y_729_dias(self):
        df = pd.DataFrame({
            'nombre': ['A'], 'email': ['a@b.com'],
            'fecha_registro': [date.today() - timedelta(days=500)],
        })
        result = transformar_datos(df, pd.DataFrame(columns=['email', 'pais', 'ciudad']))
        assert result.iloc[0]['categoria_usuario'] == 'ACTIVO'

    def test_categoria_veterano_mas_de_730_dias(self):
        df = pd.DataFrame({
            'nombre': ['A'], 'email': ['a@b.com'],
            'fecha_registro': [date.today() - timedelta(days=800)],
        })
        result = transformar_datos(df, pd.DataFrame(columns=['email', 'pais', 'ciudad']))
        assert result.iloc[0]['categoria_usuario'] == 'VETERANO'

    def test_columna_categoria_usuario_siempre_presente(self, df_limpio):
        result = transformar_datos(df_limpio, self._df_enrich_vacio())
        assert 'categoria_usuario' in result.columns
        assert result['categoria_usuario'].notna().all()
