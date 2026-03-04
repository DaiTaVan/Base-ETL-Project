"""
Unit tests cho ETL framework.
Chạy: pytest tests/ -v
"""

import json
import os
import tempfile
import unittest
from datetime import datetime
from unittest.mock import MagicMock, patch

import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from etl.base import ETLContext, ETLPipeline, ETLResult
from etl.transformers.transformers import (
    CleanTransformer,
    FieldMappingTransformer,
    FilterTransformer,
    FunctionTransformer,
    MetadataTransformer,
    TypeCastTransformer,
)
from etl.extractors.extractors import CSVExtractor, JSONExtractor
from etl.loaders.loaders import CSVLoader, ConsoleLoader, JSONLoader


def make_context(name="test_pipeline") -> ETLContext:
    return ETLContext(
        run_id=f"test_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}",
        pipeline_name=name,
    )


# ─────────────────────────────────────────────
# Transformer Tests
# ─────────────────────────────────────────────

class TestCleanTransformer(unittest.TestCase):

    def setUp(self):
        self.ctx = make_context()

    def test_strip_strings(self):
        data = [{"name": "  Alice  ", "city": " NY "}]
        t = CleanTransformer({"strip_strings": True})
        result = t.transform(data, self.ctx)
        self.assertEqual(result[0]["name"], "Alice")
        self.assertEqual(result[0]["city"], "NY")

    def test_lowercase_keys(self):
        data = [{"Name": "Bob", "AGE": 30}]
        t = CleanTransformer({"lowercase_keys": True})
        result = t.transform(data, self.ctx)
        self.assertIn("name", result[0])
        self.assertIn("age", result[0])

    def test_remove_empty_rows(self):
        data = [{"name": "Alice"}, {"name": None, "age": None}]
        t = CleanTransformer({"remove_empty_rows": True})
        result = t.transform(data, self.ctx)
        self.assertEqual(len(result), 1)

    def test_fill_null(self):
        data = [{"name": "Alice", "status": ""}]
        t = CleanTransformer({"fill_null": {"status": "active"}})
        result = t.transform(data, self.ctx)
        self.assertEqual(result[0]["status"], "active")

    def test_drop_fields(self):
        data = [{"name": "Alice", "secret": "hidden"}]
        t = CleanTransformer({"drop_fields": ["secret"]})
        result = t.transform(data, self.ctx)
        self.assertNotIn("secret", result[0])


class TestFieldMappingTransformer(unittest.TestCase):

    def setUp(self):
        self.ctx = make_context()

    def test_mapping(self):
        data = [{"first_name": "Alice", "user_age": 25}]
        t = FieldMappingTransformer({"mapping": {"first_name": "name", "user_age": "age"}, "keep_unmapped": False})
        result = t.transform(data, self.ctx)
        self.assertIn("name", result[0])
        self.assertIn("age", result[0])
        self.assertNotIn("first_name", result[0])

    def test_keep_unmapped(self):
        data = [{"name": "Alice", "extra": "value"}]
        t = FieldMappingTransformer({"mapping": {"name": "full_name"}, "keep_unmapped": True})
        result = t.transform(data, self.ctx)
        self.assertIn("extra", result[0])


class TestTypeCastTransformer(unittest.TestCase):

    def setUp(self):
        self.ctx = make_context()

    def test_cast_int(self):
        data = [{"age": "25"}]
        t = TypeCastTransformer({"casts": {"age": "int"}})
        result = t.transform(data, self.ctx)
        self.assertIsInstance(result[0]["age"], int)
        self.assertEqual(result[0]["age"], 25)

    def test_cast_float(self):
        data = [{"price": "19.99"}]
        t = TypeCastTransformer({"casts": {"price": "float"}})
        result = t.transform(data, self.ctx)
        self.assertAlmostEqual(result[0]["price"], 19.99)

    def test_cast_bool(self):
        data = [{"active": "true"}, {"active": "false"}, {"active": "1"}]
        t = TypeCastTransformer({"casts": {"active": "bool"}})
        result = t.transform(data, self.ctx)
        self.assertTrue(result[0]["active"])
        self.assertFalse(result[1]["active"])
        self.assertTrue(result[2]["active"])

    def test_cast_error_null(self):
        data = [{"age": "not_a_number"}]
        t = TypeCastTransformer({"casts": {"age": "int"}, "on_error": "null"})
        result = t.transform(data, self.ctx)
        self.assertIsNone(result[0]["age"])

    def test_cast_datetime(self):
        data = [{"created_at": "2024-01-15"}]
        t = TypeCastTransformer({"casts": {"created_at": "datetime:%Y-%m-%d"}})
        result = t.transform(data, self.ctx)
        self.assertIsInstance(result[0]["created_at"], datetime)


class TestFilterTransformer(unittest.TestCase):

    def setUp(self):
        self.ctx = make_context()
        self.data = [
            {"name": "Alice", "age": 25, "status": "active"},
            {"name": "Bob", "age": 16, "status": "active"},
            {"name": "Charlie", "age": 30, "status": "inactive"},
        ]

    def test_filter_gt(self):
        t = FilterTransformer({"conditions": [{"field": "age", "op": "gte", "value": 18}]})
        result = t.transform(self.data, self.ctx)
        self.assertEqual(len(result), 2)

    def test_filter_eq(self):
        t = FilterTransformer({"conditions": [{"field": "status", "op": "eq", "value": "active"}]})
        result = t.transform(self.data, self.ctx)
        self.assertEqual(len(result), 2)

    def test_filter_multi_conditions(self):
        t = FilterTransformer({"conditions": [
            {"field": "age", "op": "gte", "value": 18},
            {"field": "status", "op": "eq", "value": "active"},
        ]})
        result = t.transform(self.data, self.ctx)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["name"], "Alice")

    def test_filter_in(self):
        t = FilterTransformer({"conditions": [{"field": "name", "op": "in", "value": ["Alice", "Bob"]}]})
        result = t.transform(self.data, self.ctx)
        self.assertEqual(len(result), 2)


class TestMetadataTransformer(unittest.TestCase):

    def setUp(self):
        self.ctx = make_context("test_meta")

    def test_adds_metadata(self):
        data = [{"name": "Alice"}]
        t = MetadataTransformer({"add_ingested_at": True, "add_run_id": True, "add_pipeline_name": True})
        result = t.transform(data, self.ctx)
        self.assertIn("_ingested_at", result[0])
        self.assertIn("_run_id", result[0])
        self.assertIn("_pipeline", result[0])

    def test_extra_fields(self):
        data = [{"name": "Alice"}]
        t = MetadataTransformer({"extra_fields": {"source": "test_source"}})
        result = t.transform(data, self.ctx)
        self.assertEqual(result[0]["source"], "test_source")


# ─────────────────────────────────────────────
# Extractor Tests
# ─────────────────────────────────────────────

class TestCSVExtractor(unittest.TestCase):

    def test_extract_csv(self):
        ctx = make_context()
        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False) as f:
            f.write("name,age,city\nAlice,25,NY\nBob,30,LA\n")
            f.flush()
            extractor = CSVExtractor({"file_path": f.name})
            data = extractor.extract(ctx)

        self.assertEqual(len(data), 2)
        self.assertEqual(data[0]["name"], "Alice")
        self.assertEqual(data[1]["age"], "30")
        os.unlink(f.name)


class TestJSONExtractor(unittest.TestCase):

    def test_extract_json(self):
        ctx = make_context()
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            json.dump([{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}], f)
            f.flush()
            extractor = JSONExtractor({"file_path": f.name})
            data = extractor.extract(ctx)

        self.assertEqual(len(data), 2)
        os.unlink(f.name)

    def test_extract_jsonl(self):
        ctx = make_context()
        with tempfile.NamedTemporaryFile(mode="w", suffix=".jsonl", delete=False) as f:
            f.write('{"id": 1}\n{"id": 2}\n')
            f.flush()
            extractor = JSONExtractor({"file_path": f.name, "jsonl": True})
            data = extractor.extract(ctx)

        self.assertEqual(len(data), 2)
        os.unlink(f.name)


# ─────────────────────────────────────────────
# Loader Tests
# ─────────────────────────────────────────────

class TestCSVLoader(unittest.TestCase):

    def test_write_csv(self):
        ctx = make_context()
        with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as f:
            output_path = f.name

        data = [{"name": "Alice", "age": 25}, {"name": "Bob", "age": 30}]
        loader = CSVLoader({"output_path": output_path})
        count = loader.load(data, ctx)

        self.assertEqual(count, 2)

        import csv
        with open(output_path) as f:
            reader = list(csv.DictReader(f))
        self.assertEqual(len(reader), 2)
        self.assertEqual(reader[0]["name"], "Alice")

        os.unlink(output_path)


# ─────────────────────────────────────────────
# Full Pipeline Test
# ─────────────────────────────────────────────

class TestETLPipeline(unittest.TestCase):

    def test_full_pipeline(self):
        """Test chạy toàn bộ pipeline end-to-end."""
        import csv as csv_module

        ctx = make_context("full_test")

        # Tạo CSV đầu vào tạm
        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False) as in_f:
            writer = csv_module.writer(in_f)
            writer.writerow(["name", "age", "status"])
            writer.writerow(["  Alice  ", "25", "active"])
            writer.writerow(["Bob", "15", "active"])
            writer.writerow(["Charlie", "35", "inactive"])
            in_path = in_f.name

        with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as out_f:
            out_path = out_f.name

        try:
            from etl.extractors.extractors import CSVExtractor
            from etl.loaders.loaders import CSVLoader

            pipeline = ETLPipeline(
                name="full_test",
                extractor=CSVExtractor({"file_path": in_path}),
                transformers=[
                    CleanTransformer({"strip_strings": True}),
                    TypeCastTransformer({"casts": {"age": "int"}, "on_error": "null"}),
                    FilterTransformer({"conditions": [{"field": "age", "op": "gte", "value": 18}]}),
                ],
                loader=CSVLoader({"output_path": out_path}),
            )
            results = pipeline.run(context=ctx)

            self.assertTrue(results["load"].success)
            self.assertEqual(results["load"].records_processed, 2)  # Alice + Charlie (age >= 18)

        finally:
            os.unlink(in_path)
            os.unlink(out_path)


if __name__ == "__main__":
    unittest.main(verbosity=2)
