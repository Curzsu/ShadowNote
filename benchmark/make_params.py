from pathlib import Path
import csv
import random


def write_params(target):
    pages = [page for page in range(1, 51) for _ in range(1600 if page <= 10 else 100)]
    random.Random(20261126).shuffle(pages)
    with target.open('w', newline='', encoding='utf-8') as output:
        writer = csv.writer(output, lineterminator='\n')
        writer.writerow(('page', 'size'))
        writer.writerows((page, 20) for page in pages)


if __name__ == '__main__':
    write_params(Path(__file__).with_name('feed_params.csv'))
