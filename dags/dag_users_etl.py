import os
import json
import time
import logging
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional

import requests
from sqlalchemy import create_engine, text
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.providers.postgres.hooks.postgres import PostgresHook
# Reutilizamos la lógica de enmascaramiento y fetch del DAG maestro
# Nota: `fetch_with_retry` se ha copiado directamente para evitar dependencias circulares
# o la necesidad de refactorizarla a un módulo compartido.
from scripts.masking_transform import load_masking_rules, apply_masking

@dag(
    dag_id='dag_users_etl_wap',
    start_date=datetime(2026, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['ETL', 'USERS', 'WAP'],
    default_args={
        'retries': 2,
        'retry_delay': timedelta(minutes=5),
    }
)
def users_etl_wap():
    # Configurar logging
    logger = logging.getLogger(__name__)

    # =============================================================================
    # CONFIGURACIÓN - Usar variables de entorno (NO hardcoding)
    # =============================================================================
    API_KEY = os.getenv('API_KEY')
    API_BASE_URL = os.getenv('API_BASE_URL', 'http://host.docker.internal:5000/api')

    DB_CONFIG = {
        'user': os.getenv('DB_USER', 'user_dbt'),
        'password': os.getenv('DB_PASS', 'password_dbt'),
        'host': os.getenv('DB_HOST', 'postgres_warehouse'),
        'port': os.getenv('DB_PORT', '5432'),
        'database': os.getenv('DB_NAME', 'db_warehouse')
    }

    # Conexión SQLAlchemy para operaciones directas
    DB_URI = (
        f"postgresql+psycopg2://{DB_CONFIG['user']}:{DB_CONFIG['password']}@"
        f"{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}"
    )

    # =============================================================================
    # FUNCIÓN DE EXTRACCIÓN RESILIENTE (con retry para errores 429/500)
    # Copiada del dag_maestro_etl.py
    # =============================================================================
    def fetch_with_retry(
        url: str,
        headers: Dict,
        params: Dict,
        max_retries: int = 5,
        base_delay: int = 2
    ) -> Optional[Dict]:
        """
        Realiza request a la API con backoff exponencial para manejar rate limits.

        Args:
            url: Endpoint de la API
            headers: Headers de la request (incluye API key)
            params: Parámetros de query (page, limit)
            max_retries: Número máximo de reintentos
            base_delay: Delay inicial en segundos para backoff

        Returns:
            Dict con la respuesta JSON o None si falla después de todos los intentos
        """
        @retry(
            stop=stop_after_attempt(max_retries),
            wait=wait_exponential(multiplier=base_delay, min=2, max=30),
            retry=retry_if_exception_type(requests.exceptions.RequestException),
            reraise=True
        )
        def _request():
            response = requests.get(url, headers=headers, params=params, timeout=30)

            # Manejar específicamente errores de la API simulada
            if response.status_code == 429:
                logger.warning(f"⚠️ Rate limit (429) - Reintentando en {base_delay}s...")
                raise requests.exceptions.RequestException("Rate limit exceeded")
            elif response.status_code == 500:
                logger.warning(f"⚠️ Server error (500) - Reintentando en {base_delay}s...")
                raise requests.exceptions.RequestException("Internal server error")
            elif response.status_code == 401:
                logger.error("❌ Error de autenticación (401) - No reintentar")
                response.raise_for_status()  # Esto lanzará la excepción y detendrá el retry
            elif response.status_code != 200:
                logger.error(f"❌ Error inesperado {response.status_code}: {response.text}")
                response.raise_for_status()

            return response.json()

        try:
            return _request()
        except Exception as e:
            logger.error(f"❌ Fallo después de {max_retries} intentos: {e}")
            return None
    
    @task(task_id='write_users_to_audit', retries=3, retry_delay=timedelta(seconds=30))
    def write_to_audit() -> Dict[str, int]:
        """
        Extrae datos de la API de usuarios y los carga en el esquema audit.raw_users.

        Returns:
            Dict con métricas de la extracción
        """
        logger.info("🚀 Iniciando fase WRITE: Extracción de API de usuarios")

        pg_hook = PostgresHook(postgres_conn_id='postgres_warehouse_conn')

        # Limpiar tabla de auditoría para esta ejecución
        pg_hook.run("TRUNCATE TABLE audit.raw_users;")
        logger.info("🗑️ Tabla audit.raw_users limpiada")

        # Configurar request
        url = f"{API_BASE_URL}/users"
        headers = {"x-api-key": API_KEY}

        # Variables de paginación
        page = 1
        total_pages = 1
        records_inserted = 0
        errors = 0

        # Loop de paginación con manejo de errores
        while page <= total_pages:
            logger.info(f"📄 Solicitando página {page}/{total_pages} de usuarios")

            params = {"page": page, "limit": 100}
            response_data = fetch_with_retry(url, headers, params)

            if response_data is None:
                errors += 1
                logger.warning(f"⚠️ Fallo al obtener página {page} de usuarios, continuando...")
                page += 1
                continue

            # Actualizar total de páginas desde metadatos
            meta = response_data.get('meta', {})
            total_pages = meta.get('total_pages', 1)

            # Procesar registros de la página
            for record in response_data.get('data', []):
                try:
                    # Insertar en PostgreSQL usando parámetros para evitar SQL injection
                    sql = """
                        INSERT INTO audit.raw_users
                        (user_id, first_name, last_name, email, ip_address, country, registration_date)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """
                    pg_hook.run(sql, parameters=(
                        record['user_id'],
                        record['first_name'],
                        record['last_name'],
                        record.get('email'),
                        record.get('ip_address'),
                        record.get('country'),
                        record.get('registration_date')
                    ))
                    records_inserted += 1

                except Exception as e:
                    errors += 1
                    logger.error(f"❌ Error insertando registro de usuario {record.get('user_id')}: {e}")

            page += 1

        # Log de resumen
        logger.info(f"✅ Fase WRITE completada para usuarios: {records_inserted} registros, {errors} errores")

        return {
            'records_inserted': records_inserted,
            'errors': errors,
            'pages_processed': page - 1
        }

    @task(task_id='monitor_users_freshness')
    def monitor_freshness() -> Dict[str, Any]:
        """Monitorea si los datos de usuarios llegaron a tiempo."""
        logger.info("Monitoreando frescura de datos de usuarios")
        engine = create_engine(DB_URI)

        with engine.connect() as conn:
            result = conn.execute(text("""
                SELECT MAX(ingested_at) as last_ingestion
                FROM audit.raw_users
                WHERE ingested_at >= NOW() - INTERVAL '24 hours'
            """))
            row = result.fetchone()
            last = row[0]

            if last:
                lag_h = (datetime.now() - last).total_seconds() / 3600
                status = 'FRESH' if lag_h < 2 else ('STALE' if lag_h < 6 else 'MISSING')
            else:
                lag_h = None
                status = 'MISSING'

            conn.execute(text("""
                INSERT INTO audit.data_freshness_monitor
                (table_name, expected_arrival_time, actual_arrival_time,
                freshness_lag, status, threshold_minutes)
                VALUES ('audit.raw_users', :expected, :actual, :lag, :status, 120)
            """), {
                'expected': datetime.now() - timedelta(hours=2),
                'actual': last,
                'lag': f'{lag_h} hours' if lag_h else None,
                'status': status
            })

            if status in ['STALE', 'MISSING']:
                logger.warning(f"ALERTA FRESCURA USUARIOS: {status} - {lag_h}h desde ultima ingesta")

            return {'status': status, 'lag_hours': lag_h}

    
    @task(task_id='audit_users_gx')
    def audit_with_gx(extract_metrics: Dict[str, int]) -> Dict[str, Any]:
        """
        Ejecuta validaciones GX para usuarios:
        1. Pre-check SQL: user_id no nulo.
        2. Suite CRITICO: Bloqueante.
        3. Suite ADVERTENCIA: Informativo.
        """
        logger.info("Iniciando fase AUDIT: Validacion GX para Usuarios")
        engine = create_engine(DB_URI)

        # Pre-check SQL rápido
        with engine.connect() as conn:
            result = conn.execute(text("""
                SELECT COUNT(CASE WHEN user_id IS NULL THEN 1 END) as null_users
                FROM audit.raw_users
            """))
            null_stats = result.fetchone()
            if null_stats.null_users > 0:
                raise AirflowFailException(f"CALIDAD CRITICA: {null_stats.null_users} usuarios sin user_id")

        # Suite CRITICO (bloqueante)
        critical = _execute_gx_suite(engine, "users_critical_suite", "audit.raw_users")
        if not critical['success']:
            # Extraer detalles de fallos para el error y el log
            failed_details = critical.get('failed_expectations', [])
            details_str = "\n".join(failed_details)
            
            logger.error(f"❌ Fallo crítico en auditoría de usuarios: {details_str}")
            with engine.begin() as conn:
                conn.execute(text("""
                    INSERT INTO audit.gx_validation_logs
                    (table_name, expectation_suite_name, total_records,
                    failed_records, success_rate, critical_failures, blocking_triggered)
                    VALUES ('audit.raw_users', 'users_critical_suite',
                            :total, :failed, :rate, :failures, TRUE)
                """), {
                    'total': critical['total_expectations'],
                    'failed': critical['failed_count'],
                    'rate': critical['success_rate'],
                    'failures': failed_details
                })
            raise AirflowFailException(f"Validaciones críticas de usuarios fallaron:\n{details_str}")

        # Suite ADVERTENCIA (no bloqueante)
        warning = _execute_gx_suite(engine, "users_warning_suite", "audit.raw_users")
        if not warning['success']:
            logger.warning(f"{warning['failed_count']} advertencias en usuarios (pipeline continua)")

        total = critical['total_expectations'] + warning['total_expectations']
        failed = critical['failed_count'] + warning['failed_count']
        rate = ((total - failed) / total * 100) if total > 0 else 0

        with engine.begin() as conn:
            conn.execute(text("""
                INSERT INTO audit.gx_validation_logs
                (table_name, expectation_suite_name, total_records,
                failed_records, success_rate, critical_failures)
                VALUES ('audit.raw_users', 'COMBINED_USERS_SUITE', :total, :failed, :rate, :failures)
            """), {
                'total': total, 'failed': failed, 'rate': rate,
                'failures': warning['failed_expectations'] if not warning['success'] else []
            })

        return {
            'audit_passed': True,
            'critical_success': critical['success'],
            'warning_success': warning['success'],
            'success_rate': rate
        }

    def _execute_gx_suite(engine, suite_name: str, table_name: str) -> Dict[str, Any]:
        """Ejecuta un suite GX desde archivo JSON."""
        import os, json, inspect, pandas as pd
        from great_expectations.dataset.pandas_dataset import PandasDataset

        paths = [
            f"/opt/airflow/gx/expectations/{suite_name}.json",
            f"gx/expectations/{suite_name}.json",
        ]
        suite_path = next((p for p in paths if os.path.exists(p)), None)
        if not suite_path:
            return {'success': False, 'total_expectations': 0, 'failed_count': 1, 
                    'failed_expectations': [f"Suite no encontrado: {suite_name}"]}

        with open(suite_path, 'r') as f:
            suite_dict = json.load(f)
        expectations = suite_dict.get('expectations', [])
        df = pd.read_sql(f"SELECT * FROM {table_name}", engine)

        if len(df) == 0 and "expect_table_row_count_to_be_between" in str(expectations):
            return {'success': False, 'total_expectations': len(expectations), 'passed_count': 0,
                    'failed_count': len(expectations), 'success_rate': 0, 'failed_expectations': ["Tabla vacía"]}

        validator = PandasDataset(df)
        failed, passed = [], []

        for exp in expectations:
            etype = exp.get('expectation_type')
            kwargs = exp.get('kwargs', {}) or {}
            desc = exp.get('meta', {}).get('description', etype)
            sev = exp.get('meta', {}).get('severity', 'INFO')
            try:
                method = getattr(validator, etype, None)
                if not method: raise AttributeError(f"No soportada: {etype}")
                sig = set(inspect.signature(method).parameters.keys())
                result = method(**{k: v for k, v in kwargs.items() if k in sig})
                if result.get('success'):
                    logger.info(f"  ✅ [{sev}] {desc}")
                    passed.append(etype)
                else:
                    uc = result.get('result', {}).get('unexpected_count', 0)
                    logger.warning(f"  ❌ [{sev}] {desc} ({uc} fallan)")
                    failed.append(f"[{sev}] {desc}: {uc} registros")
            except Exception as e:
                failed.append(f"{etype} (error: {str(e)})")

        return {
            'success': len(failed) == 0,
            'total_expectations': len(expectations),
            'passed_count': len(passed),
            'failed_count': len(failed),
            'success_rate': (len(passed) / len(expectations) * 100) if expectations else 0,
            'failed_expectations': failed
        }

    @task(task_id='publish_users_spark')
    def publish_with_spark(audit_result: Dict[str, Any]) -> Dict[str, Any]:
        """
        Usa Spark para transformar datos de usuarios, aplicar enmascaramiento de PII
        y cargarlos al esquema prod garantizando idempotencia.
        """
        if not audit_result or not audit_result.get('audit_passed'):
            logger.error("❌ Auditoría fallida o incompleta, abortando publicación de usuarios")
            return {'records_published': 0, 'reason': 'audit_failed'}

        logger.info("🚀 Iniciando fase PUBLISH para usuarios con Spark")

        try:
            from pyspark.sql import SparkSession
            from pyspark.sql.functions import col, lit, current_timestamp
        except ImportError:
            logger.error("❌ PySpark no está disponible en el entorno")
            raise

        spark = SparkSession.builder \
            .appName("ETL_Users_Publish") \
            .master("local[*]") \
            .config("spark.driver.extraClassPath", "/opt/spark-jars/postgresql-42.5.0.jar") \
            .config("spark.executor.extraClassPath", "/opt/spark-jars/postgresql-42.5.0.jar") \
            .getOrCreate()

        try:
            jdbc_properties = {
                "user": DB_CONFIG['user'],
                "password": DB_CONFIG['password'],
                "driver": "org.postgresql.Driver"
            }
            jdbc_url = f"jdbc:postgresql://{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}"

            # 1. Lectura de datos desde zona de auditoría
            df_audit = spark.read.jdbc(
                url=jdbc_url,
                table="audit.raw_users",
                properties=jdbc_properties
            )
            total_audit = df_audit.count()

            # 2. Limpieza y Calidad: Eliminar user_id nulos y completar emails faltantes
            df_clean = df_audit.filter(col("user_id").isNotNull()) \
                               .fillna({"email": "noemail@noemail.com"})

            # 3. Enriquecimiento: Solo processed_at (sin data_quality_score)
            df_enriched = df_clean.withColumn("processed_at", current_timestamp())

            # 4. Enmascaramiento PII
            logger.info("🔐 Aplicando enmascaramiento de email y hashing de IP...")
            rules = load_masking_rules("/opt/airflow/config/masking_rules.json")
            df_masked = apply_masking(df_enriched, rules)

            # 5. Idempotencia y Deduplicación
            # IMPORTANTE: Cambiamos a 'prod.raw_users' para seguir el patrón WAP
            # y evitar conflictos con la materialización de dbt.
            target_table = "prod.raw_users"

            try:
                # Intentamos leer registros existentes para evitar duplicados
                df_prod_existing = spark.read.jdbc(
                    url=jdbc_url,
                    table=target_table,
                    properties=jdbc_properties
                ).select("user_id")

                # Deduplicación interna (lote actual) y externa (vs histórico)
                df_to_publish = df_masked.dropDuplicates(["user_id"]).join(
                    df_prod_existing,
                    on="user_id",
                    how="left_anti"
                )
            except Exception:
                # Si la tabla no existe (primera ejecución), publicamos todos los únicos del lote
                logger.info(f"ℹ️ La tabla {target_table} no existe aún. Realizando carga inicial.")
                df_to_publish = df_masked.dropDuplicates(["user_id"])

            new_records = df_to_publish.count()

            # 6. Carga a Producción
            if new_records > 0:
                logger.info(f"📤 Publicando {new_records} nuevos usuarios en {target_table}")
                df_to_publish.write.jdbc(
                    url=jdbc_url,
                    table=target_table,
                    mode="append",
                    properties=jdbc_properties
                )
            else:
                logger.info("ℹ️ No se detectaron usuarios nuevos para publicar")

            return {
                'records_published': new_records,
                'total_processed': total_audit,
                'status': 'Success'
            }

        finally:
            spark.stop()
            logger.info("🛑 Sesión de Spark cerrada")

    @task(task_id='materialize_users_dbt')
    def materialize_with_dbt(publish_result: Dict[str, Any]) -> bool:
        """
        Ejecuta dbt run para materializar modelos analíticos de usuarios.
        Utiliza el selector 'tag:users' para ejecutar solo los modelos pertinentes.
        """
        import subprocess

        if not publish_result or publish_result.get('status') != 'Success':
            logger.error("❌ No se puede ejecutar dbt: la fase de publicación falló.")
            return False

        logger.info("🔄 Iniciando fase DBT: Materialización de modelos de Usuarios")

        dbt_dir = "/opt/airflow/dbt/proyecto_unl"
        profiles_dir = "/opt/airflow/dbt"

        # Ejecutamos específicamente los modelos marcados con el tag 'users'
        cmd = ["dbt", "run", "--profiles-dir", profiles_dir, "--target", "prod", "--select", "tag:users"]

        try:
            result = subprocess.run(
                cmd,
                cwd=dbt_dir,
                capture_output=True,
                text=True,
                timeout=300
            )

            if result.returncode != 0:
                logger.error("❌ Error ejecutando dbt run para usuarios:")
                logger.error(f"STDOUT: {result.stdout}")
                logger.error(f"STDERR: {result.stderr}")
                raise AirflowFailException(f"dbt run falló con código {result.returncode}")

            logger.info("✅ dbt run de usuarios completado exitosamente")
            logger.info(f"📄 Resumen dbt: {result.stdout[-300:]}")
            return True

        except Exception as e:
            logger.error(f"❌ Error inesperado en ejecución de dbt: {e}")
            raise

    @task(task_id='record_users_lineage', trigger_rule='all_done')
    def record_lineage(audit_result=None, publish_result=None, dbt_result=None):
        """Registra el linaje de la ejecucion actual para el flujo de usuarios."""
        import uuid
        from sqlalchemy import create_engine, text

        engine = create_engine(DB_URI)
        exec_id = str(uuid.uuid4())[:8]

        # Nodos específicos para el flujo de Usuarios
        nodes = [
            ('API Usuarios', 'source', None, None, 'Fuente externa de datos de usuarios'),
            ('audit.raw_users', 'table', 'audit', 'raw_users', 'Datos crudos de usuarios en zona de auditoria'),
            ('prod.raw_users', 'table', 'prod', 'raw_users', 'Datos de usuarios validados y enmascarados'),
            ('stg_users', 'model', 'staging', 'stg_users', 'Modelo dbt staging de usuarios'),
            ('dim_users', 'model', 'analytics', 'dim_users', 'Dimension final de usuarios con segmentacion RFM'),
        ]

        # Aristas (relaciones) que describen la transformación de usuarios
        edges = [
            ('API Usuarios', 'audit.raw_users', 'Extraccion con paginacion y retry'),
            ('audit.raw_users', 'prod.raw_users', 'Spark: Limpieza, enmascaramiento PII y deduplicacion'),
            ('prod.raw_users', 'stg_users', 'dbt: Estandarizacion de esquemas'),
            ('stg_users', 'dim_users', 'dbt: Calculo de metricas de comportamiento y RFM'),
        ]

        try:
            with engine.begin() as conn:
                for name, ntype, schema, table, desc in nodes:
                    nid = f"{schema}.{table}" if schema and table else name
                    conn.execute(text("""
                        INSERT INTO audit.data_lineage
                        (lineage_type, node_id, node_name, node_type, schema_name, table_name, description, dag_execution_id)
                        VALUES ('node', :nid, :name, :type, :schema, :table, :desc, :exec_id)
                    """), {'nid': nid, 'name': name, 'type': ntype, 'schema': schema, 'table': table, 'desc': desc, 'exec_id': exec_id})

                for src, tgt, transform in edges:
                    conn.execute(text("""
                        INSERT INTO audit.data_lineage
                        (lineage_type, source_id, target_id, transformation, dag_execution_id)
                        VALUES ('edge', :src, :tgt, :transform, :exec_id)
                    """), {'src': src, 'tgt': tgt, 'transform': transform, 'exec_id': exec_id})
            
            logger.info(f"✅ Linaje de usuarios registrado: ejecucion {exec_id}")
        except Exception as e:
            logger.error(f"⚠️ No se pudo registrar el linaje: {e}")

        return {'execution_id': exec_id}

    # Flujo
    metrics_result_users = write_to_audit()
    freshness = monitor_freshness()
    audit_result_users = audit_with_gx(metrics_result_users)
    publish_result_users = publish_with_spark(audit_result_users)
    dbt_result_users = materialize_with_dbt(publish_result_users)
    
    # Registro de linaje al final del flujo
    record_lineage(audit_result_users, publish_result_users, dbt_result_users)

dag_instance = users_etl_wap()