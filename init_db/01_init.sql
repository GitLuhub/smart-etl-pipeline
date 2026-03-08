-- Tabla destino para los datos limpios
CREATE TABLE IF NOT EXISTS usuarios_verificados (
    id SERIAL PRIMARY KEY,
    nombre VARCHAR(100) NOT NULL,
    email VARCHAR(150) UNIQUE NOT NULL,
    fecha_registro DATE,
    pais VARCHAR(100),
    ciudad VARCHAR(100),
    categoria_usuario VARCHAR(20),
    fecha_carga TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabla para la trazabilidad del pipeline
CREATE TABLE IF NOT EXISTS pipeline_logs (
    log_id SERIAL PRIMARY KEY,
    nombre_pipeline VARCHAR(100) NOT NULL,
    estado VARCHAR(20) NOT NULL,
    filas_procesadas INT DEFAULT 0,
    filas_rechazadas INT DEFAULT 0,
    mensaje_error TEXT,
    fecha_inicio TIMESTAMP NOT NULL,
    fecha_fin TIMESTAMP
);
