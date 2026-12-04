# Big Data — Comportamiento lector en Open Library

Proyecto final individual de Arquitectura de Big Data 2. Caso C: comportamiento lector.

## Pregunta de negocio

¿Cómo evoluciona la actividad lectora en Open Library a lo largo del tiempo, cuáles son las obras que generan mayor interés y cómo se distribuyen sus estados de lectura? El análisis está dirigido a responsables de plataformas de lectura digital.

## Fuente y arquitectura

Proyecto base: https://github.com/porrasgp/bigdata-openlibrary

Datos de Open Library (CC0 1.0): https://openlibrary.org/developers/dumps. Se utilizan únicamente los cinco CSV versionados en `muestra/csv/` (1.210.078 registros según la muestra del curso). Los eventos no identifican lectores únicos.

```text
muestra/csv/ -> Bronze -> Silver -> Gold -> HDFS
                                      |-> PostgreSQL -> SQL
```

PostgreSQL carga directamente los CSV Gold locales mediante COPY; HDFS almacena una copia del mismo snapshot. Fecha de publicación del snapshot del proyecto: 2026-12-02. El periodo observado de eventos de lectura es 2017-11-01 a 2026-10-31.

## Entorno probado

Ubuntu 26.04 LTS, Java 21, Hadoop 3.5.0, Python 3.14.4, PySpark 4.3.0, Psycopg 3.3.8 y PostgreSQL 16.2. La VM tiene 7,1 GiB de RAM. Se utiliza Python 3.12.16 de manera independiente para pgserver 0.1.4, debido a la incompatibilidad observada de su instalación con Python 3.14. El procedimiento no requiere sudo en la VM del curso. Se requiere Internet para descargar el repositorio y las dependencias faltantes.

## Reproducir desde cero

Clonar este repositorio y entrar en su carpeta:

```bash
git clone https://github.com/javmvilla/bigdata-openlibrary-proyecto-final.git
cd bigdata-openlibrary-proyecto-final
```

Ejecutar los bloques en orden desde la raíz del proyecto, en una misma sesión Bash. Se asume que Java, Python, Git y Hadoop están disponibles como en la VM del curso; `entorno.sh` también dispone de mecanismos de instalación para herramientas faltantes.

### 1. Preparar el entorno de Python

```bash
unset PYTHONPATH SPARK_HOME
source entorno.sh
ol_detectar_venv "pyspark, psycopg"
```

Se limpian las variables heredadas de la instalación previa de Spark para evitar conflictos con PySpark 4.3.0. Las dependencias principales están en `requirements.txt`.

### 2. Preparar PostgreSQL

```bash
ol_detectar_pg
```

Si el comando falla por falta de una distribución compatible de pgserver (como ocurrió con Python 3.14), ejecutar esta alternativa dentro de la sesión anterior:

```bash
python3 -m pip install uv
uv venv --python 3.12 ~/venv-pgtest
uv pip install --python ~/venv-pgtest/bin/python pgserver==0.1.4
ol_detectar_pg
```

La alternativa solo es necesaria si no se detectan binarios de PostgreSQL existentes. No hace falta activar el entorno secundario: el script detecta los binarios y configura las variables de conexión.

```bash
ol_asegurar_postgres
ol_asegurar_roles_pg
psql -c "SELECT version();"
ol_resumen_entorno
```

### 3. Ejecutar Medallion y la prueba propia

```bash
export OL_FECHA=2026-12-02
python3 etl/01_bronze.py
cat data/bronze/_MANIFEST.csv
sha256sum muestra/csv/*.csv data/bronze/*.csv
python3 etl/02_silver.py
python3 etl/prueba_estados.py
python3 etl/03_gold.py
```

Bronze conserva los CSV originales y genera `_MANIFEST.csv` con tamaños y SHA-256. Los hashes de los cinco CSV de origen deben coincidir con los de sus respectivas copias en Bronze; el manifiesto es un archivo adicional. Silver valida claves, valores y fechas, conserva la revisión más reciente de autores, obras y ediciones, y guarda los rechazos con motivo. No se deduplican eventos de lectura o valoración sin un identificador único. Gold genera dos dimensiones, dos tablas de hechos y un resumen anual de valoraciones.

Aporte propio: se restringe el dominio de `estado` a Already Read, Currently Reading, Stopped Reading y Want to Read, después de recortar espacios. Los estados desconocidos se rechazan con `estado_invalido` y los vacíos o nulos con `estado_vacio`. La regla se basa en las categorías observadas de la muestra; futuras categorías legítimas requerirían revisar el dominio. La prueba aislada utiliza ocho registros artificiales y debe aceptar cuatro y rechazar cuatro sin modificar los CSV originales.

### 4. Publicar y verificar HDFS

```bash
ol_detectar_hadoop
hdfs getconf -confKey fs.defaultFS
bash hdfs/cargar_gold.sh "$OL_FECHA" --verificar-hash
bash hdfs/reportar_hdfs.sh "/medallion/gold/fecha=$OL_FECHA"
```

La configuración debe apuntar a `hdfs://`, no a `file:///`. Si no es así, detenerse y revisar la configuración de Hadoop antes de continuar. El script prepara los servicios si es necesario. La ruta esperada es `/medallion/gold/fecha=2026-12-02/`. En la VM se verificaron los cinco tamaños y hashes, cinco bloques correctos y replicación 1. Los directorios físicos están en `/tmp`, por lo que puede ser necesario republicar Gold tras reiniciar la VM.

### 5. Cargar y verificar PostgreSQL

**Atención:** `--reiniciar` elimina y recrea el esquema `estrella`. Ejecutar únicamente en la base de datos de este proyecto.

```bash
python3 postgres/cargar_gold.py --reiniciar
psql -v ON_ERROR_STOP=1 -f sql/verificar.sql
psql -v ON_ERROR_STOP=1 -c "COMMENT ON SCHEMA estrella IS 'OL_FECHA=$OL_FECHA';"
```

Las PK identifican cada obra y fecha y el año de la tabla resumen. Las FK garantizan que los hechos referencien obras y fechas existentes. Los CHECK limitan las valoraciones a 1–5 y los componentes del calendario a sus rangos. Las tablas de hechos no tienen PK propia porque la muestra no identifica los eventos individualmente. No se modificó `sql/ddl.sql`.

Conteos esperados con la muestra original y la validación propia:

| Tabla | Filas |
|---|---:|
| dim_obra | 200 |
| dim_fecha | 3.287 |
| fact_valoracion | 47.443 |
| fact_lectura | 1.160.547 |
| resumen_valoraciones_anio | 9 |

Se esperan cero errores de integridad referencial y tres rechazos de ediciones por `titulo_vacio` en Silver.

### 6. Consultas y optimización

```bash
psql -P pager=off -v ON_ERROR_STOP=1 -f sql/consultas.sql
psql -P pager=off -v ON_ERROR_STOP=1 -f sql/consultas_propias.sql
psql -P pager=off -v ON_ERROR_STOP=1 -f sql/optimizacion.sql
```

`consultas_propias.sql` incluye distribución porcentual de estados, evolución anual con LAG, top 10 de intención de lectura, ranking anual con DENSE_RANK y top 10 de eventos de abandono. `optimizacion.sql` ejecuta los planes de Q3 y Q5 con y sin el índice `idx_lectura_estado` y restaura la configuración original con ROLLBACK. Se conservan los demás índices.

## Resultados principales

- Want to Read: 1.010.398 eventos (87,06%); Currently Reading: 79.888 (6,88%); Already Read: 69.953 (6,03%); Stopped Reading: 308 (0,03%).
- 2023 registra el máximo anual observado, con 305.912 eventos. Atomic Habits lidera la intención de lectura (58.343 eventos).
- Q3 mantiene Parallel Seq Scan; Q5 pasa de Parallel Seq Scan a Index Scan y reduce su tiempo observado de 47,612 a 0,769 ms. Una medición por condición; los tiempos pueden variar.

## Entregables y verificación

- `etl/02_silver.py`: regla de estados de lectura.
- `etl/prueba_estados.py`: prueba controlada.
- `sql/consultas_propias.sql`: cinco consultas analíticas.
- `sql/planes_lectura.sql` y `sql/optimizacion.sql`: experimento de índices.
- [Informe del caso C (PDF)](proyecto_final/Informe_Proyecto.pdf).

Los resultados descritos corresponden a la ejecución del 2 de diciembre de 2026. Para comprobar reproducibilidad, seguir el procedimiento anterior en una copia limpia del repositorio, verificando los conteos y la integridad. Los tiempos de ejecución pueden variar según el entorno y el orden de ejecución.

## Limitaciones y seguridad

La muestra contiene 200 obras; no representa necesariamente todo Open Library. Los años 2017 y 2026 son parciales. No se pueden inferir lectores únicos, conversiones individuales ni tasas reales de abandono. Gold no contiene dimensiones de autores, editoriales o temas. El entorno es de un solo nodo, con replicación 1. No publicar contraseñas, tokens ni datos generados de `data/`; conservar el `.gitignore` original. Mantener PostgreSQL de laboratorio accesible únicamente en el entorno local.
