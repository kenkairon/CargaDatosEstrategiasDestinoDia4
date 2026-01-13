# Estrategias de Carga de Datos: Full Load vs Incremental Load
| Autor            | Fecha        | Día |
|------------------|--------------|----------|
| **Carlos Vásquez** |13 Enero 2026 | 4| 
## 📋 Descripción

Este proyecto implementa y compara diferentes estrategias de carga de datos utilizando Python, Pandas y SQLite. Se generan datos sintéticos de ventas para demostrar la diferencia entre carga completa (full load) y carga incremental, permitiendo analizar cuándo usar cada estrategia.

## 🎯 Objetivos

- Implementar carga completa de datos
- Implementar carga incremental de datos
- Comparar performance entre estrategias
- Entender casos de uso para cada enfoque

## 🔧 Requerimientos

### Librerías Python
```bash
pip install pandas numpy pyarrow sqlalchemy
```

### Versiones recomendadas
- Python >= 3.8
- pandas >= 1.3.0
- numpy >= 1.20.0
- pyarrow >= 6.0.0
- sqlalchemy >= 1.4.0

## 📁 Estructura del Proyecto

```
proyecto/
│
├── README.md
├── requirements.txt
└── estrategias_carga.py
```
## Imagen de la Carga 
![imagen1](imagen1.png)
![imagen2](imagen2.png)
![imagen3](imagen3.png)
![imagen4](imagen4.png)

## 🚀 Uso

### 1. Generar Datos de Ejemplo

```python
import pandas as pd
import numpy as np
from datetime import datetime

np.random.seed(42)
ventas = pd.DataFrame({
    'venta_id': range(1, 1001),
    'cliente_id': np.random.randint(1, 101, 1000),
    'producto_id': np.random.randint(1, 51, 1000),
    'cantidad': np.random.randint(1, 11, 1000),
    'precio_unitario': np.round(np.random.uniform(10, 500, 1000), 2),
    'fecha_venta': pd.date_range('2024-01-01', periods=1000, freq='1H'),
    'updated_at': datetime.now()
})

ventas['total'] = ventas['cantidad'] * ventas['precio_unitario']
```

### 2. Ejecutar Carga Completa

```python
registros_cargados = carga_completa_sqlite(ventas, 'ventas_completas')
print(f"Carga completa: {registros_cargados} registros")
```

### 3. Ejecutar Carga Incremental

```python
nuevos_cargados = carga_incremental(ventas, 'ventas_incremental.parquet', ultimo_id=500)
print(f"Registros nuevos agregados: {nuevos_cargados}")
```

### 4. Comparar Estrategias

```python
resultados = comparar_estrategias_carga()
```

## 📊 Estrategias de Carga

### Carga Completa (Full Load)

**Características:**
- Reemplaza todos los datos existentes
- Simple de implementar
- No requiere tracking de cambios
- Mayor uso de recursos

**Cuándo usar:**
- Datasets pequeños (<100K registros)
- Datos que cambian completamente
- Procesos batch nocturnos sin restricciones de tiempo
- Tablas de dimensiones pequeñas
- Cuando la integridad referencial es crítica
- Primera carga de datos (carga inicial)

**Ventajas:**
- ✅ Simplicidad de implementación
- ✅ Garantiza consistencia total
- ✅ No requiere lógica de merge
- ✅ Fácil de revertir (backup/restore)

**Desventajas:**
- ❌ Ineficiente para grandes volúmenes
- ❌ Mayor tiempo de ejecución
- ❌ Más consumo de recursos
- ❌ Posible downtime

### Carga Incremental (Incremental Load)

**Características:**
- Solo carga datos nuevos o modificados
- Requiere identificador de cambio (timestamp, ID)
- Más eficiente en recursos
- Mayor complejidad

**Cuándo usar:**
- Datasets grandes (>100K registros)
- Datos que cambian parcialmente
- Cargas frecuentes (horarias, en tiempo real)
- Tablas de hechos con millones de registros
- Cuando el downtime debe minimizarse
- Sistemas con ventanas de mantenimiento limitadas

**Ventajas:**
- ✅ Mayor eficiencia
- ✅ Menor tiempo de ejecución
- ✅ Menos consumo de recursos
- ✅ Permite near-real-time

**Desventajas:**
- ❌ Mayor complejidad
- ❌ Requiere tracking de cambios
- ❌ Posibles problemas de consistencia
- ❌ Necesita manejo de deletes

## 🎛️ Factores para Tamaño Óptimo de Batch

### 1. **Recursos del Sistema**
- **RAM disponible**: Batches más grandes requieren más memoria
- **CPU**: Paralelización vs overhead de múltiples batches
- **Red**: Latencia y ancho de banda disponible

### 2. **Características de los Datos**
- **Tamaño de registro**: Registros grandes → batches más pequeños
- **Volumen total**: Millones de registros necesitan batching eficiente
- **Frecuencia de cambios**: Alta frecuencia → batches más pequeños

### 3. **Restricciones del Destino**
- **Límites de transacción**: Bases de datos tienen max transaction size
- **Timeouts**: APIs y conexiones tienen límites de tiempo
- **Locks**: Evitar bloqueos prolongados en tablas

### 4. **Requisitos de Negocio**
- **SLA de disponibilidad**: ¿Cuánto downtime es aceptable?
- **Freshness de datos**: ¿Qué tan actualizados deben estar?
- **Ventanas de mantenimiento**: Tiempo disponible para ETL

### Recomendaciones de Tamaño

| Escenario | Tamaño de Batch | Razón |
|-----------|----------------|-------|
| Carga inicial masiva | 10,000 - 50,000 | Balance entre memoria y velocidad |
| ETL nocturno | 5,000 - 20,000 | Aprovecha recursos sin afectar usuarios |
| Near-real-time | 100 - 1,000 | Minimiza latencia |
| API rate-limited | 50 - 500 | Respeta límites del proveedor |
| Bases de datos OLTP | 1,000 - 5,000 | Minimiza impacto en transacciones |
| Data warehouse | 50,000 - 100,000 | Optimiza para carga bulk |

## 🔍 Verificación y Testing

### Preguntas Clave

**1. ¿En qué situaciones usarías cada estrategia?**

| Carga Completa | Carga Incremental |
|----------------|-------------------|
| Datos maestros pequeños | Logs de aplicación |
| Tablas de configuración | Transacciones diarias |
| Reportes mensuales | Sensores IoT |
| Snapshots históricos | Eventos de usuarios |

**2. ¿Qué factores influyen en el tamaño óptimo de batch?**

- Memoria RAM disponible
- Límites de la base de datos destino
- Tiempo de ventana de carga
- Complejidad de transformaciones
- Requisitos de rollback
- Paralelización disponible

## 📈 Mejores Prácticas

### Para Carga Completa
1. **Usar transacciones**: Garantizar atomicidad
2. **Backup previo**: Siempre antes de reemplazar
3. **Validación post-carga**: Verificar conteos y checksums
4. **Indexar después**: Crear índices tras la carga

### Para Carga Incremental
1. **Watermark confiable**: Timestamp o ID secuencial
2. **Manejo de duplicados**: Usar UPSERT/MERGE
3. **Logging detallado**: Trackear qué se cargó
4. **Reconciliación periódica**: Validar contra fuente

### Generales
1. **Monitoring**: Alertas sobre fallos y performance
2. **Retry logic**: Reintentos con backoff exponencial
3. **Idempotencia**: Mismo resultado si se ejecuta múltiples veces
4. **Documentación**: Registrar decisiones de diseño

## 🐛 Troubleshooting

### Error: "Database locked"
```python
# Solución: Aumentar timeout
conn = sqlite3.connect('database.db', timeout=30.0)
```

### Error: "Out of memory"
```python
# Solución: Reducir tamaño de batch o usar chunking
for chunk in pd.read_csv('large_file.csv', chunksize=10000):
    chunk.to_sql('tabla', conn, if_exists='append')
```

### Rendimiento lento
```python
# Solución: Desactivar índices durante carga masiva
conn.execute("DROP INDEX IF EXISTS idx_fecha")
# ... cargar datos ...
conn.execute("CREATE INDEX idx_fecha ON ventas(fecha_venta)")
```

## 📝 Notas

- Los datos generados son sintéticos para propósitos educativos
- SQLite en memoria (`:memory:`) no persiste tras cerrar conexión
- Para producción, considerar PostgreSQL, MySQL o sistemas cloud

## Test Ejercicio
![test](testquiz.png)

## 📄 Licencia

Este proyecto es de código abierto y está disponible bajo la Licencia MIT.