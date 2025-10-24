from typing import List, Tuple, Dict
from collections import defaultdict
from datetime import datetime
import re


LOG_PATTERN = r'(\S+) - - \[(.*?)\] "(\S+) (\S+) (\S+)" (\d+) (\d+)'

def parse_log_line(log_line: str) -> Dict:
    match = re.match(LOG_PATTERN, log_line)
    if match:
        return {
            'ip': match.group(1),
            'timestamp': match.group(2),
            'method': match.group(3),
            'url': match.group(4),
            'protocol': match.group(5),
            'status': match.group(6),
            'size': match.group(7)
        }
    return {}


def map_urls(log_line: str) -> Tuple[str, int]:
    parsed = parse_log_line(log_line)
    if parsed and 'url' in parsed:
        return (parsed['url'], 1)
    return ('', 1)


def reduce_urls(url: str, counts: List[int]) -> Tuple[str, int]:
    return (url, sum(counts))


def map_status(log_line: str) -> Tuple[str, int]:
    parsed = parse_log_line(log_line)
    if parsed and 'status' in parsed:
        return (parsed['status'], 1)
    return ('', 1)


def map_ips(log_line: str) -> Tuple[str, int]:
    parsed = parse_log_line(log_line)
    if parsed and 'ip' in parsed:
        return (parsed['ip'], 1)
    return ('', 1)


def map_hour(log_line: str) -> Tuple[int, int]:
    parsed = parse_log_line(log_line)
    if parsed and 'timestamp' in parsed:
        try:
            timestamp_str = parsed['timestamp']
            timestamp_str = timestamp_str.split(' ')[0]
            dt = datetime.strptime(timestamp_str, '%d/%b/%Y:%H:%M:%S')
            return (dt.hour, 1)
        except ValueError:
            return (0, 1)
    return (0, 1)


def mapreduce_generic(data: List[str], 
                     map_func, 
                     reduce_func=None) -> List[Tuple]:
    mapped = [map_func(item) for item in data]

    shuffled = defaultdict(list)
    for key, value in mapped:
        shuffled[key].append(value)

    if reduce_func:
        results = [reduce_func(key, values) for key, values in shuffled.items()]
    else:
        results = [(key, sum(values)) for key, values in shuffled.items()]

    return sorted(results, key=lambda x: x[1], reverse=True)


if __name__ == "__main__":
    logs = [
        '192.168.1.100 - - [01/Jan/2025:08:30:45 +0000] "GET /index.html HTTP/1.1" 200 1234',
        '192.168.1.101 - - [01/Jan/2025:08:31:12 +0000] "GET /about.html HTTP/1.1" 200 2345',
        '192.168.1.100 - - [01/Jan/2025:08:32:33 +0000] "GET /index.html HTTP/1.1" 200 1234',
        '192.168.1.102 - - [01/Jan/2025:09:15:21 +0000] "POST /api/data HTTP/1.1" 201 567',
        '192.168.1.100 - - [01/Jan/2025:09:20:45 +0000] "GET /contact.html HTTP/1.1" 404 0',
        '192.168.1.103 - - [01/Jan/2025:10:05:33 +0000] "GET /index.html HTTP/1.1" 200 1234',
        '192.168.1.101 - - [01/Jan/2025:10:30:12 +0000] "GET /api/users HTTP/1.1" 500 0',
        '192.168.1.104 - - [01/Jan/2025:14:45:21 +0000] "GET /index.html HTTP/1.1" 200 1234',
        '192.168.1.100 - - [01/Jan/2025:14:50:33 +0000] "GET /products.html HTTP/1.1" 200 3456',
        '192.168.1.105 - - [01/Jan/2025:15:20:45 +0000] "GET /index.html HTTP/1.1" 200 1234',
    ]

    print("EXERCICIO 2: ANALISE DE LOGS DE SERVIDOR WEB")
    print("=" * 80)

    print("TOP 5 URLs MAIS ACESSADAS:")
    print("-" * 80)
    url_results = mapreduce_generic(logs, map_urls)
    for i, (url, count) in enumerate(url_results[:5], 1):
        print(f"{i}. {url:30s} : {count:3d} acessos")

    print("DISTRIBUICAO DE CODIGOS HTTP:")
    print("-" * 80)
    status_results = mapreduce_generic(logs, map_status)
    for status, count in status_results:
        status_desc = {
            '200': 'OK',
            '201': 'Created',
            '404': 'Not Found',
            '500': 'Internal Server Error'
        }.get(status, 'Unknown')
        print(f"HTTP {status} ({status_desc:20s}) : {count:3d} requisicoes")

    print("TOP 5 IPs COM MAIS REQUISICOES:")
    print("-" * 80)
    ip_results = mapreduce_generic(logs, map_ips)
    for i, (ip, count) in enumerate(ip_results[:5], 1):
        print(f"{i}. {ip:20s} : {count:3d} requisicoes")

    print("DISTRIBUICAO DE ACESSOS POR HORA:")
    print("-" * 80)
    hour_results = mapreduce_generic(logs, map_hour)
    for hour, count in sorted(hour_results, key=lambda x: x[0]):
        bar = "*" * count
        print(f"{hour:02d}:00 | {bar} ({count})")
