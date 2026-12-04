from importlib import import_module
from unittest.mock import patch

m = import_module("02_silver")
spark = m.crear_sesion("prueba-estados")

estados = [
    "Already Read",
    "Currently Reading",
    "Stopped Reading",
    "Want to Read",
    "Unknown",
    "Invalid Status",
    "",
    None
]

filas = [
    ("/works/OL20965973W", None, e, "2025-05-06")
    for e in estados
]

df = spark.createDataFrame(
    filas,
    "obra_clave string, edicion_clave string, estado string, fecha string"
)

with patch.object(m, "leer_csv", return_value=df):
    validos, rechazos = m.limpiar_lectura(spark)

validos.show(truncate=False)
rechazos.select("estado", "motivo").show(truncate=False)

assert validos.count() == 4
assert rechazos.count() == 4

print("Prueba exitosa")
spark.stop()
