"""
ETL Base Classes
Định nghĩa các lớp cơ sở cho toàn bộ pipeline ETL.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional
import logging
import time

logger = logging.getLogger(__name__)


@dataclass
class ETLContext:
    """Context chứa metadata và cấu hình cho một ETL run."""
    run_id: str
    pipeline_name: str
    execution_date: datetime = field(default_factory=datetime.utcnow)
    params: Dict[str, Any] = field(default_factory=dict)
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class ETLResult:
    """Kết quả trả về sau mỗi bước ETL."""
    success: bool
    records_processed: int = 0
    records_failed: int = 0
    duration_seconds: float = 0.0
    errors: List[str] = field(default_factory=list)
    metadata: Dict[str, Any] = field(default_factory=dict)

    @property
    def total_records(self) -> int:
        return self.records_processed + self.records_failed


class BaseExtractor(ABC):
    """
    Lớp cơ sở cho tất cả Extractors.
    Chịu trách nhiệm lấy dữ liệu từ nguồn (DB, API, file...).
    """

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.logger = logging.getLogger(self.__class__.__name__)

    @abstractmethod
    def extract(self, context: ETLContext) -> Any:
        """
        Thực hiện việc lấy dữ liệu từ nguồn.
        Returns: raw data (DataFrame, list of dicts, generator, ...)
        """
        pass

    def validate_config(self) -> bool:
        """Validate cấu hình trước khi chạy. Override nếu cần."""
        return True

    def run(self, context: ETLContext) -> ETLResult:
        """Wrapper chạy extract với logging và error handling."""
        start = time.time()
        self.logger.info(f"[{context.run_id}] Starting extraction: {self.__class__.__name__}")
        try:
            if not self.validate_config():
                raise ValueError("Invalid extractor configuration")
            data = self.extract(context)
            duration = time.time() - start
            count = len(data) if hasattr(data, '__len__') else -1
            self.logger.info(f"[{context.run_id}] Extraction complete. Records: {count}, Duration: {duration:.2f}s")
            return ETLResult(success=True, records_processed=max(count, 0), duration_seconds=duration)
        except Exception as e:
            duration = time.time() - start
            self.logger.error(f"[{context.run_id}] Extraction failed: {e}", exc_info=True)
            return ETLResult(success=False, errors=[str(e)], duration_seconds=duration)


class BaseTransformer(ABC):
    """
    Lớp cơ sở cho tất cả Transformers.
    Chịu trách nhiệm làm sạch, chuẩn hoá, biến đổi dữ liệu.
    """

    def __init__(self, config: Dict[str, Any] = None):
        self.config = config or {}
        self.logger = logging.getLogger(self.__class__.__name__)

    @abstractmethod
    def transform(self, data: Any, context: ETLContext) -> Any:
        """
        Biến đổi dữ liệu đầu vào.
        Returns: transformed data
        """
        pass

    def run(self, data: Any, context: ETLContext) -> ETLResult:
        """Wrapper chạy transform với logging và error handling."""
        start = time.time()
        self.logger.info(f"[{context.run_id}] Starting transformation: {self.__class__.__name__}")
        try:
            result_data = self.transform(data, context)
            duration = time.time() - start
            count = len(result_data) if hasattr(result_data, '__len__') else -1
            self.logger.info(f"[{context.run_id}] Transformation complete. Records: {count}, Duration: {duration:.2f}s")
            return ETLResult(success=True, records_processed=max(count, 0), duration_seconds=duration,
                             metadata={"transformed_data": result_data})
        except Exception as e:
            duration = time.time() - start
            self.logger.error(f"[{context.run_id}] Transformation failed: {e}", exc_info=True)
            return ETLResult(success=False, errors=[str(e)], duration_seconds=duration)


class BaseLoader(ABC):
    """
    Lớp cơ sở cho tất cả Loaders.
    Chịu trách nhiệm ghi dữ liệu đã xử lý vào đích (DB, file, API...).
    """

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.logger = logging.getLogger(self.__class__.__name__)

    @abstractmethod
    def load(self, data: Any, context: ETLContext) -> int:
        """
        Ghi dữ liệu vào đích.
        Returns: số bản ghi đã ghi thành công
        """
        pass

    def pre_load(self, context: ETLContext):
        """Hook chạy trước khi load. Override nếu cần (ví dụ: truncate table)."""
        pass

    def post_load(self, context: ETLContext):
        """Hook chạy sau khi load. Override nếu cần (ví dụ: refresh view)."""
        pass

    def run(self, data: Any, context: ETLContext) -> ETLResult:
        """Wrapper chạy load với logging và error handling."""
        start = time.time()
        self.logger.info(f"[{context.run_id}] Starting load: {self.__class__.__name__}")
        try:
            self.pre_load(context)
            records_written = self.load(data, context)
            self.post_load(context)
            duration = time.time() - start
            self.logger.info(f"[{context.run_id}] Load complete. Records written: {records_written}, Duration: {duration:.2f}s")
            return ETLResult(success=True, records_processed=records_written, duration_seconds=duration)
        except Exception as e:
            duration = time.time() - start
            self.logger.error(f"[{context.run_id}] Load failed: {e}", exc_info=True)
            return ETLResult(success=False, errors=[str(e)], duration_seconds=duration)


class ETLPipeline:
    """
    Orchestrator chạy toàn bộ pipeline ETL: Extract → Transform → Load.
    Hỗ trợ nhiều transformers xếp chuỗi (chain).
    """

    def __init__(
        self,
        extractor: BaseExtractor,
        transformers: List[BaseTransformer],
        loader: BaseLoader,
        name: str = "etl_pipeline",
    ):
        self.extractor = extractor
        self.transformers = transformers
        self.loader = loader
        self.name = name
        self.logger = logging.getLogger(self.__class__.__name__)

    def run(self, context: Optional[ETLContext] = None) -> Dict[str, ETLResult]:
        """
        Chạy toàn bộ pipeline ETL.
        Returns: dict kết quả từng bước
        """
        if context is None:
            context = ETLContext(
                run_id=f"{self.name}_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}",
                pipeline_name=self.name,
            )

        self.logger.info(f"=== Pipeline [{self.name}] started. Run ID: {context.run_id} ===")
        results = {}

        # EXTRACT
        extract_result = self.extractor.run(context)
        results["extract"] = extract_result
        if not extract_result.success:
            self.logger.error("Pipeline aborted at EXTRACT step.")
            return results

        data = self.extractor.extract(context)

        # TRANSFORM (chain)
        for i, transformer in enumerate(self.transformers):
            key = f"transform_{i}_{transformer.__class__.__name__}"
            t_result = transformer.run(data, context)
            results[key] = t_result
            if not t_result.success:
                self.logger.error(f"Pipeline aborted at TRANSFORM step: {key}")
                return results
            data = t_result.metadata.get("transformed_data", data)

        # LOAD
        load_result = self.loader.run(data, context)
        results["load"] = load_result

        total_duration = sum(r.duration_seconds for r in results.values())
        self.logger.info(f"=== Pipeline [{self.name}] finished. Total duration: {total_duration:.2f}s ===")
        return results
