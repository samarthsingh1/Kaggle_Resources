import tempfile
import unittest
from datetime import date

from create_sample_csv import *
from sales_analyzer import *

class TestSalesAnalyzer(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        create_sample_csv(force=True)
        cls.records= SalesDataLoader(CSV_FILE_NAME).load(strict=True)
        cls.analyzer=SalesAnalyzer(cls.records)

    def test_loader_returns_records(self):
        self.assertIsInstance(self.records,list)
        self.assertGreater(len(self.records),0)
        self.assertIsInstance(self.records[0],SaleRecord)

    def test_total_sales_by_regions(self):
        result=self.analyzer.getTotalSalesByRegion()
        self.assertIsInstance(result,dict)
        self.assertGreater(len(result),0)
        self.assertTrue(all(v>=0 for v in result.values() ))

    def test_top_salespersons(self):
        top=self.analyzer.getTopSalespersons(3)
        self.assertEqual(len(top),3)
        self.assertGreaterEqual(top[0][1],top[-1][1])

    def test_sales_by_date_range_with_filter(self):
        records=self.analyzer.getSalesByDateRange(
            date(2024,1,1),date(2024,1,31),region='East',category='electronics'
        )

        self.assertTrue(all(r.region == 'East' for r in records))
        self.assertTrue(all(r.productCategory == 'electronics' for r in records))
        self.assertTrue(all(date(2024,1,1)<=r.date<=r.date(2024,1,31)) for r in records)




if __name__=='__main__':
    unittest.main()