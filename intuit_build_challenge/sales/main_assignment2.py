import logging
from datetime import date

from create_sample_csv import *
from sales_analyzer import *



def main() -> int:
    logging.basicConfig(level=logging.INFO,format="%(asctime)s | %(name)s | %(message)s")

    create_sample_csv(force=True)

    try:
        records= SalesDataLoader(CSV_FILE_NAME).load(strict=True)
    except:
        return 1

    analyzer=SalesAnalyzer(records)

    print('total sales by region',analyzer.getTotalSalesByRegion())
    print('avg sales by category',analyzer.getAverageSaleByCategory())
    print('top salespersons',analyzer.getTopSalespersons(3))
    print('monthly sales trend',analyzer.getMonthlySalesTrend())

    filtered= analyzer.getSalesByDateRange(date(2024,1,1),date(2024,1,31),region='east',category='electronics')
    print('summary report', analyzer.generateSummaryReport())
    return 0

if __name__=="__main__":
    raise SystemExit(main())