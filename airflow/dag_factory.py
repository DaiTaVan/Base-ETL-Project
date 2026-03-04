"""
Airflow DAG Factory - tạo DAG từ ETL Pipeline config.
Hỗ trợ cả Airflow 2.x TaskFlow API và traditional operators.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Type

logger = logging.getLogger(__name__)


def make_default_args(
    owner: str = "etl-team",
    retries: int = 2,
    retry_delay_minutes: int = 5,
    email_on_failure: bool = False,
    email: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Helper tạo default_args chuẩn cho Airflow DAG."""
    return {
        "owner": owner,
        "depends_on_past": False,
        "retries": retries,
        "retry_delay": timedelta(minutes=retry_delay_minutes),
        "email_on_failure": email_on_failure,
        "email_on_retry": False,
        "email": email or [],
    }


def create_etl_dag(
    dag_id: str,
    pipeline_factory: Callable,
    schedule_interval: str = "@daily",
    start_date: Optional[datetime] = None,
    default_args: Optional[Dict] = None,
    tags: Optional[List[str]] = None,
    description: str = "",
    catchup: bool = False,
    max_active_runs: int = 1,
    params: Optional[Dict] = None,
):
    """
    Factory tạo một Airflow DAG đơn giản chạy ETL pipeline.

    Args:
        dag_id: ID DAG.
        pipeline_factory: Callable() trả về ETLPipeline instance.
        schedule_interval: Cron expression hoặc preset.
        start_date: Ngày bắt đầu. Mặc định hôm nay - 1 ngày.
        default_args: Airflow default_args.
        tags: Tags phân loại DAG.
        description: Mô tả DAG.
        catchup: Có chạy backfill không.
        max_active_runs: Số lượng run đồng thời tối đa.
        params: Params truyền vào ETLContext.

    Returns:
        airflow.DAG instance
    """
    from airflow import DAG
    from airflow.operators.python import PythonOperator

    if start_date is None:
        start_date = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=1)

    _default_args = make_default_args()
    if default_args:
        _default_args.update(default_args)

    def _run_pipeline(**context):
        from etl.base import ETLContext

        airflow_run_id = context.get("run_id", "unknown")
        execution_date = context.get("execution_date", datetime.utcnow())

        etl_context = ETLContext(
            run_id=airflow_run_id,
            pipeline_name=dag_id,
            execution_date=execution_date,
            params=params or {},
        )

        pipeline = pipeline_factory()
        results = pipeline.run(context=etl_context)

        # Log kết quả vào XCom
        summary = {
            step: {
                "success": r.success,
                "records_processed": r.records_processed,
                "duration_seconds": r.duration_seconds,
                "errors": r.errors,
            }
            for step, r in results.items()
        }

        logger.info(f"Pipeline results: {json.dumps(summary, indent=2)}")

        # Fail task nếu bất kỳ bước nào thất bại
        failed = [step for step, r in results.items() if not r.success]
        if failed:
            raise RuntimeError(f"ETL steps failed: {failed}")

        return summary

    with DAG(
        dag_id=dag_id,
        default_args=_default_args,
        description=description,
        schedule_interval=schedule_interval,
        start_date=start_date,
        catchup=catchup,
        max_active_runs=max_active_runs,
        tags=tags or ["etl"],
        params=params or {},
    ) as dag:
        run_etl = PythonOperator(
            task_id="run_etl_pipeline",
            python_callable=_run_pipeline,
        )

    return dag


def create_etl_dag_with_steps(
    dag_id: str,
    extractor_factory: Callable,
    transformer_factories: List[Callable],
    loader_factory: Callable,
    schedule_interval: str = "@daily",
    start_date: Optional[datetime] = None,
    default_args: Optional[Dict] = None,
    tags: Optional[List[str]] = None,
    catchup: bool = False,
):
    """
    Tạo DAG với mỗi bước E/T/L là một task riêng biệt.
    Dữ liệu truyền qua XCom (phù hợp với dataset nhỏ < 48KB).
    Với data lớn, nên dùng intermediate storage (S3/GCS/disk).

    Args:
        dag_id: ID DAG.
        extractor_factory: Callable() → BaseExtractor.
        transformer_factories: List of Callable() → BaseTransformer.
        loader_factory: Callable() → BaseLoader.
    """
    from airflow import DAG
    from airflow.operators.python import PythonOperator

    if start_date is None:
        start_date = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=1)

    _default_args = make_default_args()
    if default_args:
        _default_args.update(default_args)

    def _extract(**context):
        from etl.base import ETLContext
        etl_ctx = ETLContext(
            run_id=context["run_id"],
            pipeline_name=dag_id,
            execution_date=context["execution_date"],
        )
        extractor = extractor_factory()
        data = extractor.extract(etl_ctx)
        return data  # XCom push

    def _transform(transformer_idx: int, **context):
        from etl.base import ETLContext
        etl_ctx = ETLContext(
            run_id=context["run_id"],
            pipeline_name=dag_id,
            execution_date=context["execution_date"],
        )
        ti = context["ti"]
        if transformer_idx == 0:
            data = ti.xcom_pull(task_ids="extract")
        else:
            data = ti.xcom_pull(task_ids=f"transform_{transformer_idx - 1}")

        transformer = transformer_factories[transformer_idx]()
        result = transformer.transform(data, etl_ctx)
        return result

    def _load(**context):
        from etl.base import ETLContext
        etl_ctx = ETLContext(
            run_id=context["run_id"],
            pipeline_name=dag_id,
            execution_date=context["execution_date"],
        )
        ti = context["ti"]
        last_transform_idx = len(transformer_factories) - 1
        if transformer_factories:
            data = ti.xcom_pull(task_ids=f"transform_{last_transform_idx}")
        else:
            data = ti.xcom_pull(task_ids="extract")

        loader = loader_factory()
        return loader.load(data, etl_ctx)

    with DAG(
        dag_id=dag_id,
        default_args=_default_args,
        schedule_interval=schedule_interval,
        start_date=start_date,
        catchup=catchup,
        tags=tags or ["etl"],
    ) as dag:
        extract_task = PythonOperator(
            task_id="extract",
            python_callable=_extract,
        )

        transform_tasks = []
        for i in range(len(transformer_factories)):
            t_task = PythonOperator(
                task_id=f"transform_{i}",
                python_callable=_transform,
                op_kwargs={"transformer_idx": i},
            )
            transform_tasks.append(t_task)

        load_task = PythonOperator(
            task_id="load",
            python_callable=_load,
        )

        # Wire dependencies: extract → transform_0 → transform_1 → ... → load
        if transform_tasks:
            extract_task >> transform_tasks[0]
            for i in range(len(transform_tasks) - 1):
                transform_tasks[i] >> transform_tasks[i + 1]
            transform_tasks[-1] >> load_task
        else:
            extract_task >> load_task

    return dag
