"""
Các Transformer cụ thể: làm sạch dữ liệu, đổi kiểu, lọc, mapping field.
"""

import re
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

from etl.base import BaseTransformer, ETLContext


# ─────────────────────────────────────────────
# Clean & Normalize Transformer
# ─────────────────────────────────────────────
class CleanTransformer(BaseTransformer):
    """
    Làm sạch dữ liệu cơ bản.

    Config:
        strip_strings (bool): Trim khoảng trắng string. Mặc định True.
        lowercase_keys (bool): Lowercase tên cột. Mặc định False.
        remove_empty_rows (bool): Xoá bản ghi toàn giá trị None/empty. Mặc định True.
        fill_null (dict): Giá trị mặc định cho từng field. Ví dụ: {"status": "unknown"}
        drop_fields (list): Danh sách field cần bỏ.
    """

    def transform(self, data: List[Dict], context: ETLContext) -> List[Dict]:
        strip = self.config.get("strip_strings", True)
        lower_keys = self.config.get("lowercase_keys", False)
        remove_empty = self.config.get("remove_empty_rows", True)
        fill_null = self.config.get("fill_null", {})
        drop_fields = set(self.config.get("drop_fields", []))

        results = []
        for row in data:
            # Lowercase keys
            if lower_keys:
                row = {k.lower(): v for k, v in row.items()}

            # Drop fields
            if drop_fields:
                row = {k: v for k, v in row.items() if k not in drop_fields}

            # Strip strings
            if strip:
                row = {k: v.strip() if isinstance(v, str) else v for k, v in row.items()}

            # Fill null
            for field, default in fill_null.items():
                if field not in row or row[field] is None or row[field] == "":
                    row[field] = default

            # Remove empty rows
            if remove_empty:
                values = [v for v in row.values() if v is not None and v != ""]
                if not values:
                    continue

            results.append(row)

        self.logger.info(f"CleanTransformer: {len(data)} → {len(results)} records")
        return results


# ─────────────────────────────────────────────
# Field Mapping Transformer
# ─────────────────────────────────────────────
class FieldMappingTransformer(BaseTransformer):
    """
    Đổi tên field và chọn field cần thiết.

    Config:
        mapping (dict): {"old_name": "new_name", ...}
        keep_unmapped (bool): Giữ lại field không có trong mapping. Mặc định False.
    """

    def transform(self, data: List[Dict], context: ETLContext) -> List[Dict]:
        mapping: Dict[str, str] = self.config.get("mapping", {})
        keep_unmapped: bool = self.config.get("keep_unmapped", False)

        results = []
        for row in data:
            new_row = {}
            for old_key, value in row.items():
                if old_key in mapping:
                    new_row[mapping[old_key]] = value
                elif keep_unmapped:
                    new_row[old_key] = value
            results.append(new_row)

        return results


# ─────────────────────────────────────────────
# Type Cast Transformer
# ─────────────────────────────────────────────
class TypeCastTransformer(BaseTransformer):
    """
    Chuyển đổi kiểu dữ liệu cho từng field.

    Config:
        casts (dict): {"field_name": "int" | "float" | "str" | "bool" | "date:FORMAT" | "datetime:FORMAT"}
        on_error (str): "skip" | "null" | "raise". Mặc định "null".

    Ví dụ:
        casts:
            age: int
            salary: float
            active: bool
            created_at: datetime:%Y-%m-%d
    """

    _CAST_MAP = {
        "int": int,
        "float": float,
        "str": str,
        "bool": lambda v: v if isinstance(v, bool) else str(v).lower() in ("1", "true", "yes"),
    }

    def _cast_value(self, value: Any, cast_type: str) -> Any:
        if value is None or value == "":
            return None

        if cast_type.startswith("datetime:"):
            fmt = cast_type.split(":", 1)[1]
            return datetime.strptime(str(value), fmt)
        elif cast_type.startswith("date:"):
            fmt = cast_type.split(":", 1)[1]
            return datetime.strptime(str(value), fmt).date()

        caster = self._CAST_MAP.get(cast_type)
        if not caster:
            raise ValueError(f"Unknown cast type: {cast_type}")
        return caster(value)

    def transform(self, data: List[Dict], context: ETLContext) -> List[Dict]:
        casts: Dict[str, str] = self.config.get("casts", {})
        on_error: str = self.config.get("on_error", "null")

        results = []
        errors = 0
        for row in data:
            new_row = dict(row)
            for field, cast_type in casts.items():
                if field not in new_row:
                    continue
                try:
                    new_row[field] = self._cast_value(new_row[field], cast_type)
                except (ValueError, TypeError) as e:
                    errors += 1
                    if on_error == "raise":
                        raise
                    elif on_error == "null":
                        new_row[field] = None
                        self.logger.warning(f"Cast error on field '{field}': {e} → set null")
                    # "skip": giữ nguyên giá trị cũ

            results.append(new_row)

        if errors:
            self.logger.warning(f"TypeCastTransformer: {errors} cast errors encountered")
        return results


# ─────────────────────────────────────────────
# Filter Transformer
# ─────────────────────────────────────────────
class FilterTransformer(BaseTransformer):
    """
    Lọc bản ghi theo điều kiện.

    Config:
        conditions (list): Danh sách điều kiện (AND).
            Mỗi điều kiện là dict: {"field": "age", "op": "gt", "value": 18}
        Các operator hỗ trợ:
            eq, ne, gt, gte, lt, lte, in, not_in, contains, not_null, is_null, regex
    """

    def _check(self, row_val: Any, op: str, target: Any) -> bool:
        if op == "eq":       return row_val == target
        if op == "ne":       return row_val != target
        if op == "gt":       return row_val > target
        if op == "gte":      return row_val >= target
        if op == "lt":       return row_val < target
        if op == "lte":      return row_val <= target
        if op == "in":       return row_val in target
        if op == "not_in":   return row_val not in target
        if op == "contains": return target in str(row_val)
        if op == "not_null": return row_val is not None and row_val != ""
        if op == "is_null":  return row_val is None or row_val == ""
        if op == "regex":    return bool(re.search(target, str(row_val)))
        raise ValueError(f"Unknown operator: {op}")

    def transform(self, data: List[Dict], context: ETLContext) -> List[Dict]:
        conditions = self.config.get("conditions", [])
        if not conditions:
            return data

        results = []
        for row in data:
            if all(
                self._check(row.get(cond["field"]), cond["op"], cond.get("value"))
                for cond in conditions
            ):
                results.append(row)

        self.logger.info(f"FilterTransformer: {len(data)} → {len(results)} records")
        return results


# ─────────────────────────────────────────────
# Custom Function Transformer
# ─────────────────────────────────────────────
class FunctionTransformer(BaseTransformer):
    """
    Áp dụng hàm Python tuỳ chỉnh lên từng bản ghi.

    Khởi tạo với transform_fn: Callable nhận (row, context) trả về row mới hoặc None (để skip).
    """

    def __init__(self, transform_fn: Callable[[Dict, ETLContext], Optional[Dict]], config: Dict = None):
        super().__init__(config or {})
        self.transform_fn = transform_fn

    def transform(self, data: List[Dict], context: ETLContext) -> List[Dict]:
        results = []
        for row in data:
            result = self.transform_fn(row, context)
            if result is not None:
                results.append(result)
        self.logger.info(f"FunctionTransformer: {len(data)} → {len(results)} records")
        return results


# ─────────────────────────────────────────────
# Add Metadata Transformer
# ─────────────────────────────────────────────
class MetadataTransformer(BaseTransformer):
    """
    Thêm metadata vào mỗi bản ghi (ingested_at, pipeline_name, run_id...).

    Config:
        add_ingested_at (bool): Thêm timestamp. Mặc định True.
        add_run_id (bool): Thêm run_id. Mặc định True.
        add_pipeline_name (bool): Thêm tên pipeline. Mặc định True.
        extra_fields (dict): Các field cố định thêm vào mỗi row.
    """

    def transform(self, data: List[Dict], context: ETLContext) -> List[Dict]:
        now = datetime.utcnow().isoformat()
        results = []
        for row in data:
            new_row = dict(row)
            if self.config.get("add_ingested_at", True):
                new_row["_ingested_at"] = now
            if self.config.get("add_run_id", True):
                new_row["_run_id"] = context.run_id
            if self.config.get("add_pipeline_name", True):
                new_row["_pipeline"] = context.pipeline_name
            for k, v in self.config.get("extra_fields", {}).items():
                new_row[k] = v
            results.append(new_row)
        return results
