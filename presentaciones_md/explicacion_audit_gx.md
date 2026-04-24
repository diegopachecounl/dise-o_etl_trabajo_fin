# Análisis de la Tarea audit_with_gx()

En el marco del patrón **WAP (Write-Audit-Publish)**, la tarea `audit_with_gx()` actúa como el punto de control de calidad (Gatekeeper) antes de la publicación de datos en producción.

## Acciones que realiza la tarea
1. **Pre-check SQL**: Ejecuta consultas directas (SQLAlchemy) para detectar errores catastróficos de integridad (como nulos en llaves primarias) de forma rápida.
2. **Ejecución de Suites de GX**: Utiliza `PandasDataset` para evaluar los datos cargados en la zona de auditoría contra reglas definidas en archivos JSON.
3. **Evaluación de Severidad**: Determina si un fallo debe detener el pipeline o simplemente ser registrado como una alerta.
4. **Persistencia de Métricas**: Registra el `success_rate` y el detalle de las fallas en `audit.gx_validation_logs` para monitoreo histórico.

## Validaciones Críticas (Bloqueantes)
Estas validaciones están contenidas en la suite `transactions_critical_suite`. Si fallan, se lanza una `AirflowFailException` y el DAG se detiene:
- **Existencia de Datos**: Verifica que la tabla no esté vacía.
- **Integridad de Identidad**: Valida que `transaction_id` sea único y no nulo.
- **Integridad Referencial**: Valida que `user_id` no contenga nulos.
- **Consistencia de Dominios**: Asegura que `currency` sea solo USD, EUR o GBP, y que `status` sea COMPLETED, PENDING o FAILED.

## Validaciones de Advertencia (No Bloqueantes)
Contenidas en `transactions_warning_suite`. Si fallan, el pipeline continúa pero deja un registro del incidente:
- **Rangos de Monto**: Verifica que el campo `amount` esté entre 0.01 y 100,000 (usando un umbral de confianza `mostly`).
- **Formato de Identificadores**: Valida mediante expresiones regulares (regex) que los IDs cumplan con el estándar de un UUID.

---
*Documentación generada para el flujo DataOps del proyecto.*