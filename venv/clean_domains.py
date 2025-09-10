from urllib.parse import urlparse
from pathlib import Path

def clean_domains(in_path: Path, out_path: Path) -> int:
    seen = set()
    cleaned = []
    with in_path.open('r', encoding='utf-8', errors='ignore') as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            token = line.split(',')[-1].strip()
            url = token
            if '://' not in url:
                url_for_parse = 'http://' + url
            else:
                url_for_parse = url
            p = urlparse(url_for_parse)
            host = p.netloc or p.path
            host = host.strip().lower()
            if host.startswith('www.'):
                host = host[4:]
            host = host.split('/')[0].strip('.')
            
            if '.' not in host:
                continue
            if host not in seen:
                seen.add(host)
                cleaned.append(host)
    with out_path.open('w', encoding='utf-8') as f:
        for d in cleaned:
            f.write(d + '\n')
    return len(cleaned)

if __name__ == '__main__':
    in_file = Path('venv') / 'domains.csv'
    out_file = in_file
    n = clean_domains(in_file, out_file)
    print(f'Wrote {n} domains to {out_file}')
