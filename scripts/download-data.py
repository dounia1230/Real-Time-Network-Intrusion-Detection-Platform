"""Download only the ten official CSE-CIC-IDS2018 CSVs, with size/SHA256 manifest.

Source: https://www.unb.ca/cic/datasets/ids-2018.html
Public S3, unsigned HTTPS; no AWS account required. Existing complete files stay.
"""
import argparse
import hashlib
import json
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path


BUCKET = 'https://cse-cic-ids2018.s3.ca-central-1.amazonaws.com/'
PREFIX = 'Processed Traffic Data for ML Algorithms/'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=Path('data'))
    parser.add_argument('--list-only', action='store_true')
    args = parser.parse_args()
    listing = BUCKET + '?' + urllib.parse.urlencode({'list-type':2,'prefix':PREFIX})
    with urllib.request.urlopen(listing, timeout=60) as response:
        root = ET.fromstring(response.read())
    ns = {'s':'http://s3.amazonaws.com/doc/2006-03-01/'}
    items = [(item.findtext('s:Key', namespaces=ns), int(item.findtext('s:Size', namespaces=ns)))
             for item in root.findall('s:Contents', ns)]
    items = [(key,size) for key,size in items if key.endswith('.csv')]
    if len(items) != 10 or root.findtext('s:IsTruncated', namespaces=ns) != 'false':
        raise RuntimeError('Official listing changed; inspect it before downloading')
    args.output.mkdir(parents=True, exist_ok=True)
    manifest = []
    for key, size in items:
        target = args.output / Path(key).name
        url = BUCKET + urllib.parse.quote(key)
        print(json.dumps({'file':target.name,'bytes':size,'existing':target.exists()}), flush=True)
        if args.list_only:
            continue
        if not target.exists() or target.stat().st_size != size:
            temporary = target.with_suffix('.csv.part')
            with urllib.request.urlopen(url, timeout=120) as response, temporary.open('wb') as output:
                while chunk := response.read(4 * 1024 * 1024):
                    output.write(chunk)
            if temporary.stat().st_size != size:
                raise RuntimeError(f'Incomplete download: {target.name}')
            temporary.replace(target)
        digest = hashlib.sha256()
        with target.open('rb') as source:
            while chunk := source.read(4 * 1024 * 1024):
                digest.update(chunk)
        manifest.append({'file':target.name,'bytes':size,'sha256':digest.hexdigest(),'source':url})
    if not args.list_only:
        (args.output / 'download-manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')


if __name__ == '__main__':
    main()
