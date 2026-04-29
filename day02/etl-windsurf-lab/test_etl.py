import unittest
import json
import os
import shutil
from pathlib import Path
from etl import transform_and_aggregate, validate_record, load_config

class TestETLPipeline(unittest.TestCase):
    def setUp(self):
        self.valid_regions = ["US", "EU", "APAC"]
        self.test_data = [
            {"order_id": 1, "customer_id": 101, "amount": 200, "region": "US"},
            {"order_id": 2, "customer_id": 102, "amount": None, "region": "EU"},
            {"order_id": 3, "customer_id": 103, "amount": 150, "region": "APAC"},
        ]

    def test_validation_positive(self):
        seen_ids = set()
        record = self.test_data[0]
        result = validate_record(record, self.valid_regions, seen_ids)
        self.assertEqual(result, record)
        self.assertIn(1, seen_ids)

    def test_validation_negative_amount(self):
        seen_ids = set()
        record = {"order_id": 4, "customer_id": 104, "amount": -50, "region": "US"}
        result = validate_record(record, self.valid_regions, seen_ids)
        self.assertIsNone(result)

    def test_validation_duplicate_id(self):
        seen_ids = {1}
        record = {"order_id": 1, "customer_id": 105, "amount": 100, "region": "US"}
        result = validate_record(record, self.valid_regions, seen_ids)
        self.assertIsNone(result)

    def test_transformation(self):
        def generator():
            for r in self.test_data:
                yield r
        
        aggregates = transform_and_aggregate(generator(), self.valid_regions)
        self.assertEqual(aggregates["US"], 200.0)
        self.assertEqual(aggregates["EU"], 0.0)
        self.assertEqual(aggregates["APAC"], 150.0)

    def test_config_loading(self):
        # Create a temp config
        temp_config = {"etl": {"input_file": "test.json"}}
        with open("temp_config.json", "w") as f:
            json.dump(temp_config, f)
        
        cfg = load_config("temp_config.json")
        self.assertEqual(cfg["etl"]["input_file"], "test.json")
        self.assertEqual(cfg["etl"]["chunk_size"], 10000) # Default kept
        
        os.remove("temp_config.json")

if __name__ == "__main__":
    unittest.main()
