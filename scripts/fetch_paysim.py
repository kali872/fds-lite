"""Download the public PaySim distribution from its Kaggle endpoint, not a mirror."""
import csv
from pathlib import Path
import shutil
from urllib.request import urlopen
import zipfile

ROOT = Path(__file__).resolve().parents[1]
URL = 'https://www.kaggle.com/api/v1/datasets/download/ealaxi/paysim1'


def main():
    data = ROOT/'data'
    data.mkdir(exist_ok=True)
    archive = data/'paysim.zip'
    if not archive.exists():
        partial = data/'paysim.zip.part'
        try:
            with urlopen(URL, timeout=60) as source, partial.open('wb') as target:
                downloaded = 0
                while chunk := source.read(1024*1024):
                    downloaded += len(chunk)
                    if downloaded > 2_000_000_000:
                        raise ValueError('Unexpectedly large dataset archive')
                    target.write(chunk)
            if not zipfile.is_zipfile(partial):
                raise ValueError('Kaggle did not return a ZIP; download through the dataset page instead')
            partial.rename(archive)
        finally:
            partial.unlink(missing_ok=True)
    with zipfile.ZipFile(archive) as z:
        candidates = [member for member in z.infolist() if member.filename.lower().endswith('.csv')]
        if len(candidates) != 1 or candidates[0].file_size > 2_000_000_000:
            raise ValueError('Unexpected archive contents; inspect manually')
        out = data/'PaySim.csv'
        if not out.exists() or out.stat().st_size != candidates[0].file_size:
            # A fixed output path prevents ZIP path traversal; do not extractall.
            partial_csv = data/'PaySim.csv.part'
            try:
                with z.open(candidates[0]) as source, partial_csv.open('wb') as target:
                    shutil.copyfileobj(source, target)
                partial_csv.replace(out)
            finally:
                partial_csv.unlink(missing_ok=True)
    with out.open(newline='') as f:
        fields = set(csv.DictReader(f).fieldnames or [])
    if not {'step', 'type', 'amount', 'nameOrig', 'nameDest', 'oldbalanceOrg', 'isFraud'} <= fields:
        raise ValueError('Downloaded CSV schema mismatch')
    print(f'PaySim CSV ready: {out}; data excluded from Git')


if __name__ == '__main__':
    main()
