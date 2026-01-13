"""
Estrategias de Carga de Datos: Full Load vs Incremental Load
Autor: Data Engineering Practice
Fecha: 2024
Descripción: Implementación y comparación de diferentes estrategias de carga de datos
"""

import pandas as pd
import numpy as np
import sqlite3
import time
from datetime import datetime
import os


def generar_datos_ventas(num_registros=1000, seed=42):
    """
    Genera datos sintéticos de ventas para pruebas
    
    Args:
        num_registros (int): Número de registros a generar
        seed (int): Semilla para reproducibilidad
    
    Returns:
        pd.DataFrame: DataFrame con datos de ventas
    """
    np.random.seed(seed)
    
    ventas = pd.DataFrame({
        'venta_id': range(1, num_registros + 1),
        'cliente_id': np.random.randint(1, 101, num_registros),
        'producto_id': np.random.randint(1, 51, num_registros),
        'cantidad': np.random.randint(1, 11, num_registros),
        'precio_unitario': np.round(np.random.uniform(10, 500, num_registros), 2),
        'fecha_venta': pd.date_range('2024-01-01', periods=num_registros, freq='1H'),
        'updated_at': datetime.now()
    })
    
    ventas['total'] = ventas['cantidad'] * ventas['precio_unitario']
    
    print(f"✓ Generados {len(ventas)} registros de ventas")
    print("\nPrimeros registros:")
    print(ventas.head())
    print(f"\nEstadísticas básicas:")
    print(f"  - Total ventas: ${ventas['total'].sum():,.2f}")
    print(f"  - Promedio por venta: ${ventas['total'].mean():,.2f}")
    print(f"  - Clientes únicos: {ventas['cliente_id'].nunique()}")
    print(f"  - Productos únicos: {ventas['producto_id'].nunique()}")
    
    return ventas


def carga_completa_sqlite(df, tabla, db_path=':memory:'):
    """
    Implementa estrategia de carga completa (full load)
    
    Args:
        df (pd.DataFrame): DataFrame con los datos a cargar
        tabla (str): Nombre de la tabla destino
        db_path (str): Ruta de la base de datos SQLite
    
    Returns:
        int: Número de registros cargados
    """
    print(f"\n{'='*60}")
    print(f"CARGA COMPLETA - Tabla: {tabla}")
    print(f"{'='*60}")
    
    conn = sqlite3.connect(db_path)
    
    try:
        # Crear tabla
        conn.execute(f'''
            CREATE TABLE IF NOT EXISTS {tabla} (
                venta_id INTEGER PRIMARY KEY,
                cliente_id INTEGER,
                producto_id INTEGER,
                cantidad INTEGER,
                precio_unitario REAL,
                total REAL,
                fecha_venta TEXT,
                updated_at TEXT
            )
        ''')
        
        print(f"✓ Tabla '{tabla}' creada/verificada")
        
        # Insertar datos (reemplaza si existe)
        inicio = time.time()
        df.to_sql(tabla, conn, if_exists='replace', index=False)
        tiempo_carga = time.time() - inicio
        
        # Verificar
        cursor = conn.execute(f"SELECT COUNT(*) FROM {tabla}")
        count = cursor.fetchone()[0]
        
        print(f"✓ Datos cargados exitosamente")
        print(f"  - Registros cargados: {count:,}")
        print(f"  - Tiempo de carga: {tiempo_carga:.4f} segundos")
        print(f"  - Velocidad: {count/tiempo_carga:.2f} registros/segundo")
        
        # Estadísticas adicionales
        cursor = conn.execute(f"""
            SELECT 
                MIN(fecha_venta) as fecha_min,
                MAX(fecha_venta) as fecha_max,
                SUM(total) as total_ventas
            FROM {tabla}
        """)
        stats = cursor.fetchone()
        print(f"\nEstadísticas de la tabla:")
        print(f"  - Fecha inicio: {stats[0]}")
        print(f"  - Fecha fin: {stats[1]}")
        print(f"  - Total ventas: ${stats[2]:,.2f}")
        
        return count
        
    except Exception as e:
        print(f"✗ Error en carga completa: {e}")
        return 0
    finally:
        conn.close()


def carga_incremental(df, archivo_parquet, ultimo_id=0):
    """
    Implementa estrategia de carga incremental
    
    Args:
        df (pd.DataFrame): DataFrame con los datos
        archivo_parquet (str): Ruta del archivo parquet destino
        ultimo_id (int): ID del último registro cargado
    
    Returns:
        int: Número de registros nuevos cargados
    """
    print(f"\n{'='*60}")
    print(f"CARGA INCREMENTAL - Archivo: {archivo_parquet}")
    print(f"{'='*60}")
    print(f"Último ID procesado: {ultimo_id}")
    
    # Filtrar solo registros nuevos
    nuevos_registros = df[df['venta_id'] > ultimo_id]
    
    if len(nuevos_registros) > 0:
        try:
            inicio = time.time()
            
            # Verificar si existe archivo previo
            if os.path.exists(archivo_parquet):
                # Leer datos existentes
                datos_existentes = pd.read_parquet(archivo_parquet)
                print(f"✓ Archivo existente encontrado ({len(datos_existentes):,} registros)")
                
                # Combinar con nuevos datos
                datos_combinados = pd.concat([datos_existentes, nuevos_registros], ignore_index=True)
                
                # Eliminar duplicados por si acaso
                datos_combinados = datos_combinados.drop_duplicates(subset=['venta_id'], keep='last')
                
                # Guardar
                datos_combinados.to_parquet(
                    archivo_parquet,
                    engine='pyarrow',
                    index=False,
                    compression='snappy'
                )
                print(f"✓ Datos combinados con archivo existente")
            else:
                # Primera carga
                nuevos_registros.to_parquet(
                    archivo_parquet,
                    engine='pyarrow',
                    index=False,
                    compression='snappy'
                )
                print(f"✓ Archivo nuevo creado")
            
            tiempo_carga = time.time() - inicio
            
            print(f"✓ Carga incremental completada")
            print(f"  - Registros nuevos: {len(nuevos_registros):,}")
            print(f"  - Rango de IDs: {nuevos_registros['venta_id'].min()} - {nuevos_registros['venta_id'].max()}")
            print(f"  - Tiempo de carga: {tiempo_carga:.4f} segundos")
            print(f"  - Velocidad: {len(nuevos_registros)/tiempo_carga:.2f} registros/segundo")
            print(f"  - Tamaño archivo: {os.path.getsize(archivo_parquet) / 1024:.2f} KB")
            
            return len(nuevos_registros)
            
        except Exception as e:
            print(f"✗ Error en carga incremental: {e}")
            return 0
    else:
        print("ℹ No hay nuevos registros para cargar")
        return 0


def leer_parquet(archivo_parquet):
    """
    Lee y muestra el contenido de un archivo parquet
    
    Args:
        archivo_parquet (str): Ruta del archivo parquet
    
    Returns:
        pd.DataFrame: DataFrame con los datos leídos
    """
    print(f"\n{'='*60}")
    print(f"LECTURA DE ARCHIVO PARQUET")
    print(f"{'='*60}")
    
    if not os.path.exists(archivo_parquet):
        print(f"✗ El archivo '{archivo_parquet}' no existe")
        return None
    
    try:
        # Leer el archivo
        df = pd.read_parquet(archivo_parquet)
        
        print(f"✓ Archivo leído exitosamente: {archivo_parquet}")
        print(f"\nInformación del archivo:")
        print(f"  - Total de registros: {len(df):,}")
        print(f"  - Tamaño en disco: {os.path.getsize(archivo_parquet) / 1024:.2f} KB")
        print(f"  - Columnas: {list(df.columns)}")
        
        print(f"\nPrimeros registros:")
        print(df.head())
        
        print(f"\nÚltimos registros:")
        print(df.tail())
        
        print(f"\nEstadísticas:")
        print(f"  - ID mínimo: {df['venta_id'].min()}")
        print(f"  - ID máximo: {df['venta_id'].max()}")
        print(f"  - Total ventas: ${df['total'].sum():,.2f}")
        print(f"  - Promedio venta: ${df['total'].mean():,.2f}")
        print(f"  - Clientes únicos: {df['cliente_id'].nunique()}")
        print(f"  - Productos únicos: {df['producto_id'].nunique()}")
        
        print(f"\nInformación detallada del DataFrame:")
        df.info()
        
        return df
        
    except Exception as e:
        print(f"✗ Error al leer el archivo: {e}")
        return None


def comparar_estrategias_carga(ventas):
    """
    Compara el rendimiento de diferentes estrategias de carga
    
    Args:
        ventas (pd.DataFrame): DataFrame con datos de ventas
    
    Returns:
        dict: Resultados de la comparación
    """
    print(f"\n{'='*60}")
    print(f"COMPARACIÓN DE ESTRATEGIAS DE CARGA")
    print(f"{'='*60}")
    
    estrategias = {}
    
    # 1. Medir carga completa
    print("\n[1/3] Ejecutando carga completa...")
    start = time.time()
    registros_completos = carga_completa_sqlite(ventas, 'ventas_test')
    tiempo_completo = time.time() - start
    estrategias['completa'] = {
        'tiempo': tiempo_completo,
        'registros': registros_completos
    }
    
    # 2. Medir carga incremental (primera carga)
    print("\n[2/3] Ejecutando carga incremental (primera carga)...")
    archivo_inc = 'ventas_inc_test.parquet'
    if os.path.exists(archivo_inc):
        os.remove(archivo_inc)
    
    start = time.time()
    registros_inc_1 = carga_incremental(ventas.head(500), archivo_inc, ultimo_id=0)
    tiempo_inc_1 = time.time() - start
    
    # 3. Medir carga incremental (carga subsecuente)
    print("\n[3/3] Ejecutando carga incremental (carga subsecuente)...")
    start = time.time()
    registros_inc_2 = carga_incremental(ventas, archivo_inc, ultimo_id=500)
    tiempo_inc_2 = time.time() - start
    
    estrategias['incremental_inicial'] = {
        'tiempo': tiempo_inc_1,
        'registros': registros_inc_1
    }
    estrategias['incremental_subsecuente'] = {
        'tiempo': tiempo_inc_2,
        'registros': registros_inc_2
    }
    
    # Resultados
    print(f"\n{'='*60}")
    print(f"RESULTADOS DE LA COMPARACIÓN")
    print(f"{'='*60}")
    print(f"\n1. Carga Completa:")
    print(f"   - Tiempo: {estrategias['completa']['tiempo']:.4f} segundos")
    print(f"   - Registros: {estrategias['completa']['registros']:,}")
    print(f"   - Velocidad: {estrategias['completa']['registros']/estrategias['completa']['tiempo']:.2f} reg/seg")
    
    print(f"\n2. Carga Incremental (inicial):")
    print(f"   - Tiempo: {estrategias['incremental_inicial']['tiempo']:.4f} segundos")
    print(f"   - Registros: {estrategias['incremental_inicial']['registros']:,}")
    print(f"   - Velocidad: {estrategias['incremental_inicial']['registros']/estrategias['incremental_inicial']['tiempo']:.2f} reg/seg")
    
    print(f"\n3. Carga Incremental (subsecuente):")
    print(f"   - Tiempo: {estrategias['incremental_subsecuente']['tiempo']:.4f} segundos")
    print(f"   - Registros: {estrategias['incremental_subsecuente']['registros']:,}")
    if estrategias['incremental_subsecuente']['registros'] > 0:
        print(f"   - Velocidad: {estrategias['incremental_subsecuente']['registros']/estrategias['incremental_subsecuente']['tiempo']:.2f} reg/seg")
    
    # Comparación
    print(f"\n{'='*60}")
    print(f"ANÁLISIS COMPARATIVO")
    print(f"{'='*60}")
    
    mejora_porcentual = ((estrategias['completa']['tiempo'] - estrategias['incremental_subsecuente']['tiempo']) 
                         / estrategias['completa']['tiempo'] * 100)
    
    print(f"\nCarga Incremental vs Carga Completa:")
    print(f"  - Mejora en tiempo: {mejora_porcentual:.2f}%")
    print(f"  - Factor de velocidad: {estrategias['completa']['tiempo']/estrategias['incremental_subsecuente']['tiempo']:.2f}x más rápida")
    
    # Limpiar archivos de prueba
    if os.path.exists(archivo_inc):
        os.remove(archivo_inc)
        print(f"\n✓ Archivos de prueba limpiados")
    
    return estrategias


def demostrar_casos_uso():
    """
    Demuestra diferentes casos de uso para cada estrategia
    """
    print(f"\n{'='*60}")
    print(f"CASOS DE USO - GUÍA DE DECISIÓN")
    print(f"{'='*60}")
    
    casos = {
        "Carga Completa": [
            "✓ Tabla de dimensiones pequeña (<100K registros)",
            "✓ Datos que cambian completamente cada vez",
            "✓ Primera carga de datos históricos",
            "✓ Proceso batch nocturno sin restricciones",
            "✓ Cuando la integridad referencial es crítica",
            "✓ Snapshots mensuales o semanales"
        ],
        "Carga Incremental": [
            "✓ Tablas de hechos grandes (>100K registros)",
            "✓ Datos que cambian parcialmente",
            "✓ Cargas frecuentes (horarias, diarias)",
            "✓ Logs y eventos en tiempo real",
            "✓ Minimizar ventana de carga",
            "✓ Reducir uso de recursos"
        ]
    }
    
    for estrategia, items in casos.items():
        print(f"\n{estrategia}:")
        for item in items:
            print(f"  {item}")
    
    print(f"\n{'='*60}")
    print(f"FACTORES PARA TAMAÑO DE BATCH")
    print(f"{'='*60}")
    
    factores = {
        "Recursos del Sistema": [
            "• RAM disponible (más RAM = batches más grandes)",
            "• CPU y núcleos (paralelización)",
            "• Ancho de banda de red"
        ],
        "Características de Datos": [
            "• Tamaño promedio de registro",
            "• Volumen total de datos",
            "• Frecuencia de cambios"
        ],
        "Restricciones de Destino": [
            "• Límites de transacción de BD",
            "• Timeouts de conexión",
            "• Locks y bloqueos"
        ],
        "Requisitos de Negocio": [
            "• SLA de disponibilidad",
            "• Freshness requerido",
            "• Ventana de mantenimiento"
        ]
    }
    
    for categoria, items in factores.items():
        print(f"\n{categoria}:")
        for item in items:
            print(f"  {item}")
    
    print(f"\n{'='*60}")
    print(f"RECOMENDACIONES DE TAMAÑO DE BATCH")
    print(f"{'='*60}")
    
    recomendaciones = [
        ("Carga inicial masiva", "10,000 - 50,000 registros"),
        ("ETL nocturno", "5,000 - 20,000 registros"),
        ("Near-real-time", "100 - 1,000 registros"),
        ("API rate-limited", "50 - 500 registros"),
        ("OLTP database", "1,000 - 5,000 registros"),
        ("Data warehouse", "50,000 - 100,000 registros")
    ]
    
    print(f"\n{'Escenario':<25} {'Tamaño Recomendado':<30}")
    print(f"{'-'*60}")
    for escenario, tamano in recomendaciones:
        print(f"{escenario:<25} {tamano:<30}")


def main():
    """
    Función principal que ejecuta todos los ejemplos
    """
    print(f"\n{'#'*60}")
    print(f"# ESTRATEGIAS DE CARGA DE DATOS")
    print(f"# Full Load vs Incremental Load")
    print(f"{'#'*60}")
    
    # 1. Generar datos
    print("\n[PASO 1] Generando datos de ejemplo...")
    ventas = generar_datos_ventas(num_registros=1000, seed=42)
    
    # 2. Demostrar carga completa
    print("\n[PASO 2] Demostrando carga completa...")
    registros_cargados = carga_completa_sqlite(ventas, 'ventas_completas')
    
    # 3. Demostrar carga incremental
    print("\n[PASO 3] Demostrando carga incremental...")
    nuevos_cargados = carga_incremental(ventas, 'ventas_incremental.parquet', ultimo_id=500)
    
    # 4. Leer archivo parquet generado
    print("\n[PASO 4] Leyendo archivo parquet generado...")
    datos_leidos = leer_parquet('ventas_incremental.parquet')
    
    # 5. Comparar estrategias
    print("\n[PASO 5] Comparando estrategias...")
    resultados = comparar_estrategias_carga(ventas)
    
    # 6. Mostrar casos de uso
    print("\n[PASO 6] Casos de uso y recomendaciones...")
    demostrar_casos_uso()
    
    print(f"\n{'#'*60}")
    print(f"# EJECUCIÓN COMPLETADA")
    print(f"{'#'*60}")
    print(f"\n✓ Todos los ejemplos ejecutados exitosamente")
    print(f"✓ Revisa los resultados arriba para comparar estrategias")
    print(f"\nPara más información, consulta el README.md")


if __name__ == "__main__":
    main()