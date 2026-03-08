# ETL Pipeline — Carga de Usuarios

Pipeline ETL containerizado que extrae datos desde CSV y JSON, aplica reglas de calidad y transformaciones, y carga el resultado en PostgreSQL con soporte de upsert y trazabilidad completa.

---

## Arquitectura

```
datos_origen.csv  ──┐
                    ├──► Extracción ──► Calidad ──► Transformación ──► PostgreSQL
datos_enriquecimiento.json ─┘                                        ├── usuarios_verificados
                                                                     └── pipeline_logs
```

### Servicios Docker

| Servicio | Imagen | Descripción |
|---|---|---|
| `db` | `postgres:15-alpine` | Base de datos PostgreSQL |
| `etl_pipeline` | `python:3.11-slim` | Ejecutor del pipeline |

### Esquema de base de datos

**`usuarios_verificados`** — datos limpios y enriquecidos

| Columna | Tipo | Descripción |
|---|---|---|
| `id` | SERIAL PK | Identificador autoincremental |
| `nombre` | VARCHAR(100) | Nombre normalizado (title case) |
| `email` | VARCHAR(150) UNIQUE | Email en minúsculas (clave de upsert) |
| `fecha_registro` | DATE | Fecha validada de registro |
| `pais` | VARCHAR(100) | País del JSON de enriquecimiento |
| `ciudad` | VARCHAR(100) | Ciudad del JSON de enriquecimiento |
| `categoria_usuario` | VARCHAR(20) | NUEVO / ACTIVO / VETERANO |
| `fecha_carga` | TIMESTAMP | Fecha de primera inserción |

**`pipeline_logs`** — trazabilidad de cada ejecución

| Columna | Tipo | Descripción |
|---|---|---|
| `log_id` | SERIAL PK | Identificador del log |
| `nombre_pipeline` | VARCHAR(100) | Nombre del pipeline |
| `estado` | VARCHAR(20) | EXITO / ERROR |
| `filas_procesadas` | INT | Filas que pasaron validación |
| `filas_rechazadas` | INT | Filas descartadas |
| `mensaje_error` | TEXT | Detalle del error (si aplica) |
| `fecha_inicio` | TIMESTAMP | Inicio de la ejecución |
| `fecha_fin` | TIMESTAMP | Fin de la ejecución |

---

## Fuentes de datos

### `datos_origen.csv`
Archivo CSV con los usuarios a cargar. Columnas requeridas:

```
nombre,email,fecha_registro
Juan Perez,juan@example.com,2023-10-01
```

### `datos_enriquecimiento.json`
Archivo JSON con datos geográficos por email. Se hace un join left con el CSV:

```json
[
  {"email": "juan@example.com", "pais": "Mexico", "ciudad": "CDMX"}
]
```

> Los usuarios sin match en el JSON se cargan igualmente con `pais` y `ciudad` en NULL.

---

## Flujo del pipeline

### 1. Extracción
- Lee `datos_origen.csv` con pandas
- Lee `datos_enriquecimiento.json` y normaliza el email

### 2. Calidad de datos
Reglas aplicadas sobre el CSV (en orden):

| Regla | Acción |
|---|---|
| Emails duplicados | Conserva la primera ocurrencia |
| `nombre` o `email` nulos | Descarta la fila |
| Email con formato inválido | Descarta la fila |
| `fecha_registro` inválida | Descarta la fila |
| Normalización de `email` | Lowercase + strip |
| Normalización de `nombre` | Strip + title case |

### 3. Transformaciones
- **Join left** con el JSON sobre `email`
- **Title case** en `pais` y `ciudad`
- **Columna derivada `categoria_usuario`** según antigüedad del registro:

  | Días desde `fecha_registro` | Categoría |
  |---|---|
  | < 365 | `NUEVO` |
  | 365 – 729 | `ACTIVO` |
  | ≥ 730 | `VETERANO` |

### 4. Carga (upsert)
`INSERT ... ON CONFLICT (email) DO UPDATE` — si el email ya existe, actualiza `nombre`, `fecha_registro`, `pais`, `ciudad` y `categoria_usuario`. La `fecha_carga` original nunca se modifica.

### 5. Trazabilidad
Cada ejecución escribe una fila en `pipeline_logs` con estado, contadores y tiempos, independientemente de si el pipeline tuvo éxito o falló.

---

## Requisitos

- Docker y Docker Compose
- Python 3.11+ (solo para desarrollo/tests locales)

---

## Configuración

Copia `.env.example` a `.env` y completa los valores:

```bash
cp .env.example .env
```

```env
POSTGRES_USER=etl_user
POSTGRES_PASSWORD=secreto
POSTGRES_DB=etl_db
POSTGRES_PORT=5432
POSTGRES_HOST=db
```

> El pipeline usa `python-dotenv` (`load_dotenv()`) para leer el `.env` automáticamente. En Docker, las variables de entorno inyectadas por Compose tienen prioridad y no son sobreescritas.

---

## Ejecución con Docker

```bash
# Primera vez: construir imágenes e inicializar la DB
docker compose up --build

# Ejecuciones posteriores
docker compose up

# Ver logs del pipeline
docker logs python_etl_runner

# Ver logs de PostgreSQL
docker logs postgres_etl
```

> El servicio `etl_pipeline` espera a que `db` esté saludable (`healthcheck`) antes de ejecutarse.

---

## Ejecución local (sin Docker)

Gracias a `python-dotenv`, el pipeline puede ejecutarse directamente con Python apuntando a cualquier PostgreSQL accesible.

**1. Levanta solo la base de datos:**

```bash
docker compose up db -d
```

**2. Agrega las variables `DB_*` a tu `.env`:**

```env
DB_USER=etl_user
DB_PASS=secreto
DB_HOST=localhost
DB_PORT=5432
DB_NAME=etl_db
```

**3. Instala dependencias y ejecuta:**

```bash
pip install -r requirements.txt
python pipeline.py
```

> Las variables `DB_*` son las que lee el pipeline. Las variables `POSTGRES_*` del mismo `.env` son usadas exclusivamente por Docker Compose.

---

## Estructura del proyecto

```
pipeline_project/
├── pipeline.py                  # Lógica ETL principal
├── datos_origen.csv             # Fuente principal (CSV)
├── datos_enriquecimiento.json   # Fuente de enriquecimiento (JSON)
├── Dockerfile                   # Imagen del pipeline
├── docker-compose.yml           # Orquestación de servicios
├── init_db/
│   └── 01_init.sql              # Schema inicial de PostgreSQL
├── tests/
│   ├── conftest.py              # Fixtures compartidos
│   ├── test_unit.py             # Tests unitarios (sin DB)
│   └── test_integration.py     # Tests de integración (testcontainers)
├── requirements.txt             # Dependencias de producción
├── requirements-dev.txt         # Dependencias de desarrollo/tests
├── pytest.ini                   # Configuración de pytest
├── .env.example                 # Plantilla de variables de entorno
└── .gitignore
```

---

## Tests

### Instalación de dependencias de desarrollo

```bash
pip install -r requirements.txt -r requirements-dev.txt
```

### Ejecutar tests

```bash
# Solo unitarios (rápido, no requiere Docker)
pytest -m "not integration"

# Solo integración (requiere Docker en ejecución)
pytest -m integration

# Todos los tests con reporte de cobertura
pytest -v
```

### Cobertura de tests

| Módulo | Tests unitarios | Tests de integración |
|---|---|---|
| `extraer_datos` | columnas, filas | — |
| `extraer_enriquecimiento` | normalización email | — |
| `aplicar_calidad_datos` | duplicados, nulos, fechas, regex email, normalización, contadores | — |
| `transformar_datos` | join, NaN sin match, title case, 3 categorías | — |
| `cargar_datos` | — | insert, upsert, múltiples filas, inmutabilidad de `fecha_carga` |
| `registrar_log_db` | — | log éxito, log error, fechas, mensaje vacío |
| `ejecutar_pipeline` | — | filas válidas, log con contadores, enriquecimiento, idempotencia, error sin CSV |

---

## Dependencias

### Producción (`requirements.txt`)

| Paquete | Versión | Uso |
|---|---|---|
| `pandas` | 2.2.3 | Manipulación de datos |
| `SQLAlchemy` | 2.0.36 | ORM y conexión a PostgreSQL |
| `psycopg2-binary` | 2.9.11 | Driver PostgreSQL |
| `python-dotenv` | 1.0.1 | Carga de variables de entorno desde `.env` |

### Desarrollo (`requirements-dev.txt`)

| Paquete | Versión | Uso |
|---|---|---|
| `pytest` | 8.3.4 | Framework de tests |
| `testcontainers` | 4.8.1 | PostgreSQL efímero para integración |
