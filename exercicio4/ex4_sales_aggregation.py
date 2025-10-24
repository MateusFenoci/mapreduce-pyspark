from typing import List, Tuple, Dict
from collections import defaultdict
from datetime import datetime
from dataclasses import dataclass


@dataclass
class Transaction:
    transaction_id: str
    product_id: str
    product_name: str
    category: str
    quantity: int
    price: float
    seller_id: str
    region: str
    timestamp: str

    @property
    def total_value(self) -> float:
        return self.quantity * self.price

    @property
    def datetime(self) -> datetime:
        return datetime.strptime(self.timestamp, "%Y-%m-%d %H:%M:%S")


def map_sales_by_product(transaction: Transaction) -> Tuple[str, float]:
    return (transaction.product_id, transaction.total_value)


def reduce_sales_by_product(product_id: str, values: List[float]) -> Tuple[str, Dict]:
    total_revenue = sum(values)
    num_transactions = len(values)
    
    return (product_id, {
        'total_revenue': total_revenue,
        'num_transactions': num_transactions,
        'avg_transaction_value': total_revenue / num_transactions if num_transactions > 0 else 0
    })


def map_sales_by_category(transaction: Transaction) -> Tuple[str, Dict]:
    return (transaction.category, {
        'revenue': transaction.total_value,
        'quantity': transaction.quantity
    })


def reduce_sales_by_category(category: str, values: List[Dict]) -> Tuple[str, Dict]:
    total_revenue = sum(v['revenue'] for v in values)
    total_quantity = sum(v['quantity'] for v in values)
    num_transactions = len(values)
    
    return (category, {
        'total_revenue': total_revenue,
        'total_quantity': total_quantity,
        'num_transactions': num_transactions,
        'avg_transaction_value': total_revenue / num_transactions if num_transactions > 0 else 0
    })


def map_sales_by_region(transaction: Transaction) -> Tuple[str, float]:
    return (transaction.region, transaction.total_value)


def map_seller_performance(transaction: Transaction) -> Tuple[str, Dict]:
    return (transaction.seller_id, {
        'revenue': transaction.total_value,
        'quantity': transaction.quantity,
        'num_sales': 1
    })


def reduce_seller_performance(seller_id: str, 
                             performances: List[Dict]) -> Tuple[str, Dict]:
    total_revenue = sum(p['revenue'] for p in performances)
    total_quantity = sum(p['quantity'] for p in performances)
    total_sales = sum(p['num_sales'] for p in performances)
    
    return (seller_id, {
        'total_revenue': total_revenue,
        'total_quantity': total_quantity,
        'total_sales': total_sales,
        'avg_sale_value': total_revenue / total_sales if total_sales > 0 else 0
    })


def map_sales_by_hour(transaction: Transaction) -> Tuple[int, float]:
    hour = transaction.datetime.hour
    return (hour, transaction.total_value)


def map_sales_by_weekday(transaction: Transaction) -> Tuple[str, float]:
    weekday_names = ['Segunda', 'Terça', 'Quarta', 'Quinta', 'Sexta', 'Sábado', 'Domingo']
    weekday = weekday_names[transaction.datetime.weekday()]
    return (weekday, transaction.total_value)


def map_sales_by_month(transaction: Transaction) -> Tuple[str, float]:
    year_month = transaction.datetime.strftime("%Y-%m")
    return (year_month, transaction.total_value)


def mapreduce_with_combiner(data: List, 
                           map_func, 
                           reduce_func=None,
                           combiner_func=None) -> List[Tuple]:
    mapped = [map_func(item) for item in data]

    if combiner_func:
        local_grouped = defaultdict(list)
        for key, value in mapped:
            local_grouped[key].append(value)

        mapped = []
        for key, values in local_grouped.items():
            mapped.append(combiner_func(key, values))

    shuffled = defaultdict(list)
    for key, value in mapped:
        shuffled[key].append(value)

    if reduce_func:
        results = [reduce_func(key, values) for key, values in shuffled.items()]
    else:
        results = [(key, sum(values)) for key, values in shuffled.items()]

    return sorted(results, key=lambda x: x[1] if isinstance(x[1], (int, float)) else 0, 
                 reverse=True)


def mapreduce_simple(data: List, 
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

    return sorted(results, key=lambda x: x[1] if isinstance(x, tuple) and len(x) > 1 and isinstance(x[1], (int, float)) else 0, 
                 reverse=True)


if __name__ == "__main__":
    transactions = [
        Transaction("T001", "P001", "Notebook Dell", "Eletrônicos", 1, 3500.00, 
                   "S001", "Sudeste", "2025-01-15 10:30:00"),
        Transaction("T002", "P002", "Mouse Logitech", "Eletrônicos", 2, 150.00, 
                   "S002", "Sul", "2025-01-15 11:45:00"),
        Transaction("T003", "P001", "Notebook Dell", "Eletrônicos", 1, 3500.00, 
                   "S001", "Nordeste", "2025-01-15 14:20:00"),
        Transaction("T004", "P003", "Livro Python", "Livros", 3, 80.00, 
                   "S003", "Sudeste", "2025-01-15 15:30:00"),
        Transaction("T005", "P004", "Cadeira Gamer", "Móveis", 1, 1200.00, 
                   "S002", "Sul", "2025-01-16 09:15:00"),
        Transaction("T006", "P002", "Mouse Logitech", "Eletrônicos", 5, 150.00, 
                   "S001", "Centro-Oeste", "2025-01-16 10:30:00"),
        Transaction("T007", "P005", "Mesa Office", "Móveis", 1, 800.00, 
                   "S004", "Nordeste", "2025-01-16 13:45:00"),
        Transaction("T008", "P001", "Notebook Dell", "Eletrônicos", 2, 3500.00, 
                   "S001", "Sudeste", "2025-01-16 16:20:00"),
        Transaction("T009", "P003", "Livro Python", "Livros", 1, 80.00, 
                   "S003", "Norte", "2025-01-17 11:30:00"),
        Transaction("T010", "P006", "Teclado Mecânico", "Eletrônicos", 3, 450.00, 
                   "S002", "Sul", "2025-01-17 14:15:00"),
    ]

    print("EXERCICIO 4: AGREGACAO DE VENDAS COM MAPREDUCE")
    print("=" * 80)
    print(f"\nTotal de transacoes: {len(transactions)}")
    print(f"Valor total: R$ {sum(t.total_value for t in transactions):,.2f}")

    print("\nTOP 5 PRODUTOS POR RECEITA:")
    print("-" * 80)
    product_results = mapreduce_simple(transactions, map_sales_by_product, reduce_sales_by_product)
    for i, (product_id, data) in enumerate(product_results[:5], 1):
        print(f"{i}. {product_id:10s} : R$ {data['total_revenue']:8,.2f} ({data['num_transactions']} transacoes)")

    print("\nVENDAS POR CATEGORIA:")
    print("-" * 80)
    category_results = mapreduce_simple(transactions, map_sales_by_category, reduce_sales_by_category)
    for category, data in category_results:
        print(f"{category:15s} : R$ {data['total_revenue']:8,.2f} ({data['num_transactions']} transacoes, {data['total_quantity']} itens)")

    print("\nVENDAS POR REGIAO:")
    print("-" * 80)
    region_results = mapreduce_simple(transactions, map_sales_by_region)
    for region, total_value in region_results:
        print(f"{region:15s} : R$ {total_value:8,.2f}")

    print("\nTOP VENDEDORES:")
    print("-" * 80)
    seller_results = mapreduce_simple(transactions, map_seller_performance, reduce_seller_performance)
    for seller_id, data in seller_results:
        print(f"{seller_id:10s} : R$ {data['total_revenue']:8,.2f} ({data['total_sales']} vendas, R$ {data['avg_sale_value']:.2f} media)")

    print("\nVENDAS POR HORA DO DIA:")
    print("-" * 80)
    hour_results = mapreduce_simple(transactions, map_sales_by_hour)
    for hour, total_value in sorted(hour_results, key=lambda x: x[0]):
        bar = "*" * int(total_value / 1000)
        print(f"{hour:02d}:00 | {bar} R$ {total_value:,.2f}")

    print("\nVENDAS POR DIA DA SEMANA:")
    print("-" * 80)
    weekday_results = mapreduce_simple(transactions, map_sales_by_weekday)
    for weekday, total_value in weekday_results:
        bar = "*" * int(total_value / 1000)
        print(f"{weekday:10s} | {bar} R$ {total_value:,.2f}")

    print("\nVENDAS POR MES:")
    print("-" * 80)
    month_results = mapreduce_simple(transactions, map_sales_by_month)
    for month, total_value in month_results:
        print(f"{month:10s} : R$ {total_value:8,.2f}")