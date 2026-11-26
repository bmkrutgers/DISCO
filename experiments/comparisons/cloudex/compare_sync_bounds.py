"""Count confirmed and uncertain receiver skew in each repeat of a campaign."""
import argparse
import csv
from pathlib import Path
import sys


def summarize(path, limit):
    within = crossing = over = no_bound = 0
    with path.open(newline='') as source:
        for row in csv.DictReader(source):
            if row['status'] != 'bounded':
                no_bound += 1
            elif float(row['gap_high_ms']) <= limit:
                within += 1
            elif float(row['gap_low_ms']) > limit:
                over += 1
            else:
                crossing += 1
    return within, crossing, over, no_bound


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('campaigns', type=Path, nargs='+')
    parser.add_argument('--sync-ms', type=float, default=1)
    args = parser.parse_args()
    writer = csv.writer(sys.stdout, lineterminator='\n')
    writer.writerow(('campaign','repeat','sync_ms','offered','confirmed_within',
                     'interval_crosses_threshold','confirmed_over','without_bound'))
    for folder in args.campaigns:
        files = sorted(folder.glob('rep-*/disco/application-access.csv'))
        if not files:
            parser.error(f'No DISCO callback measurements in {folder}')
        for path in files:
            counts = summarize(path, args.sync_ms)
            writer.writerow((folder.name,path.parent.parent.name,args.sync_ms,sum(counts),*counts))


if __name__ == '__main__':
    main()
