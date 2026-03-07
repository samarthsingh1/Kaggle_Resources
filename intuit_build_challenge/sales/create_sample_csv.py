import os
import logging
HEADER='transactionId,date,region,salesperson,productCategory,quantity,unitPrice,totalAmount'

ROWS=[
    ('A','2024-01-05','East','Ann','electronics','1','10.00','10.00'),
    ('B','2024-01-06','East','Ben','electronics','2','5.00','10.00'),
    ('C','2024-01-07','West','Ben','games','3','2.00','6.00'),
    ('D','2024-01-08','East','Sam','electronics','2','20.00','20.00'),
    ('E','2024-01-09','North','Ann','games','1','10.00','10.00')
]

CSV_CONTENT= HEADER + "\n" + '\n'.join(','.join(row) for row in ROWS) +'\n'

CSV_FILE_NAME='data/sales_data.csv'

EXPECTED_HEADER=CSV_CONTENT.splitlines()[0].strip()

def create_sample_csv(*,force: bool =False) -> None:
    logger=logging.getLogger(__name__)
    folder=os.path.dirname(CSV_FILE_NAME)

    if not os.path.exists(folder):
        os.makedirs(folder,exist_ok=True)

    needs_write=force or (not os.path.exists(CSV_FILE_NAME))

    if not needs_write:
        try:
            with open(CSV_FILE_NAME,'r',encoding='utf-8') as f:
                first_line= f.readline().strip()

            if first_line != EXPECTED_HEADER:
                logger.INFO('unexpected schema')

                needs_write=True

        except OSError:
            needs_write=True

    if needs_write:
        try:
            with open(CSV_FILE_NAME,'w',encoding='utf-8',newline='') as f:
                f.write(CSV_CONTENT)
        except OSError as e:
            raise OSError(f'failed due to  {e}')
    else:
        print('file already exists')


if __name__=='__main__':
    create_sample_csv()