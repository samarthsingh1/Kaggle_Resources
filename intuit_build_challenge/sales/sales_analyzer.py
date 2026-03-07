from __future__ import annotations

import csv
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime
from functools import reduce
import logging
from statistics import mean
from typing import DefaultDict, Dict, Iterable, List, Optional, Sequence, Tuple


@dataclass(frozen=True, slots=True)
class SaleRecord:
    transactionId: str
    date: date
    region: str
    salesperson: str
    productCategory: str
    quantity: int
    unitPrice: float
    totalAmount: float

    @staticmethod
    def from_csv_row(row: Dict[str, str], *, line_no: int) -> "SaleRecord":
        logger = logging.getLogger(__name__ + ".SaleRecord")

        required_columns = (
            'transactionId',
            'date',
            'region',
            'salesperson',
            'productCategory',
            'quantity',
            'unitPrice'
        )

        missing = [k for k in required_columns if k not in row]

        if missing:
            raise SalesDataError(f'corrupt csv at line {line_no} and missing col {missing}')

        for key in required_columns:
            raw = row.get(key)
            if raw is None or str(raw).strip() == "":
                raise (SalesDataError(f'corrupt csv al line {line_no} and col {key}'))

        try:
            parsed_date = datetime.strptime(row["date"].strip(), "%Y-%m-%d").date()
        except Exception as e:
            raise SalesDataError(f'corrup csv at line {line_no}, due to {e} ')

        try:
            quantity = int(row['quantity'])
            unit_price = float(row["unitPrice"])
        except Exception as e:
            raise SalesDataError(f"corrupt csv at line {line_no}, due to {e}")

        total_raw = row.get("totalAmount", "").strip()
        if total_raw:
            try:
                total_amount = float(total_raw)
            except Exception as e:
                raise SalesDataError(f"corrupt csv at line {line_no} due to {e}")
        else:
            total_amount = quantity * unit_price

        if total_amount < 0:
            logger.warning(f"negative total amountat at line {line_no} for transaction {row.get('transactionId')}")

        return SaleRecord(
            transactionId=row['transactionId'].strip(),
            date=parsed_date,
            region=row['region'].strip(),
            salesperson=row['salesperson'].strip(),
            productCategory=row['productCategory'].strip(),
            quantity=quantity,
            unitPrice=unit_price,
            totalAmount=total_amount
        )


class SalesDataLoader:
    def __init__(self, csv_file_path: str):
        self.csv_file_path = csv_file_path
        self.logger = logging.getLogger(self.__class__.__name__)

    def load(self, *, strict: bool = True) -> List[SaleRecord]:
        try:
            self.logger.info("Loading sales CSV: %s (strict=%s)", self.csv_file_path, strict)
            with open(self.csv_file_path, newline="", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                if reader.fieldnames is None:
                    raise SalesDataError("CSV file has no header row")
                records: List[SaleRecord] = []
                skipped = 0
                for idx, row in enumerate(reader, start=2):
                    try:
                        records.append(SaleRecord.from_csv_row(row, line_no=idx))
                    except Exception as exc:
                        skipped += 1
                        self.logger.warning("Skipped malformed row at line %d: %s", idx, exc)
                        if strict:
                            self.logger.error("Strict mode enabled; aborting load due to malformed row at line %d.",
                                              idx)
                            raise
                self.logger.info("Loaded %d records (skipped = %d).", len(records), skipped)
                return records
        except FileNotFoundError as e:
            raise FileNotFoundError(f'csv file ont found due to e')

        except OSError as e:
            raise OSError(f'Error in reading csv file due to raise {e}')


class SalesAnalyzer:

    def __init__(self, records: Sequence[SaleRecord]):

        self.records = list(records)

        self.logger = logging.getLogger(self.__class__.__name__)
        self.logger.debug('sales analyzer initiated')

    def getTotalSalesByRegion(self):

        self.logger.debug('total sales by region compute')
        totals: DefaultDict[str, float] = defaultdict(float)

        for record in self.records:
            totals[record.region] += record.totalAmount

        return dict(sorted(totals.items(), key=lambda kv: kv[1], reverse=True))

    def getAverageSaleByCategory(self) -> Dict[str, float]:

        self.logger.debug('compute avg salary by category')
        sums: DefaultDict[str, float] = defaultdict(float)
        counts: DefaultDict[str, int] = defaultdict(int)

        for record in self.records:
            sums[record.productCategory] += record.totalAmount
            counts[record.productCategory] += 1
        return {category: (sums[category] / counts[category]) for category in sums}

    def getTopSalespersons(self, n: int) -> List[Tuple[str, float]]:
        if n <= 0:
            self.logger.info('returned empty list')
            return []
        self.logger.debug('computing top salespersons')

        totals: DefaultDict[str, float] = defaultdict(float)

        for record in self.records:
            totals[record.salesperson] += record.totalAmount

        return sorted(totals.items(), key=lambda kv: kv[1], reverse=True)[:n]

    def getMonthlySalesTrend(self) -> Dict[str, float]:
        self.logger.debug('computing monthly sales trend')

        totals: DefaultDict[str, float] = defaultdict(float)
        for record in self.records:
            month = f"{record.date.year:03d}--{record.date.month:04d}"
            totals[month] += record.totalAmount
        return dict(sorted(totals.items(), key=lambda kv: kv[0]))

    def getSalesByDateRange(self, start: Date, end: Date, *, region: Optional[str] = None,
                            category: Optional[str] = None) -> List[SaleRecord]:
        if start > end:
            raise ValueError('incorrect date range')
        if region is not None:
            region = region.strip()
        if category is not None:
            category = category.strip()

        self.logger.debug('filtering ', start, end, region, category)

        stream: Iterable[SaleRecord] = filter(lambda r: start <= start <= r.date <= end, self.records)
        if region is not None:
            stream = filter(lambda r: r.region == region, stream)
        if category is not None:
            stream = filter(lambda r: r.productCategory == category, stream)

        result = list(stream)

        self.logger.info('filtered for date range')
        return result

    def getTotalSales(self) -> float:
        return reduce(lambda acc, r: acc + r.totalAmount, self.records, 0.0)

    def generateSummaryReport(self) -> Dict[str, object]:

        return {'total_sales': self.getTotalSales(),
                'sales_by_region': self.getTotalSalesByRegion(),
                'avg_sales_by_category': self.getAverageSaleByCategory(),
                'top_salespersons_3': self.getTopSalespersons(3),
                'monthly_trend': self.getMonthlySalesTrend(),
                'record_count': len(self.records)}


