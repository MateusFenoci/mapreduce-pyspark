from typing import List, Tuple, Dict
from collections import defaultdict
import re


def map_function(document: str) -> List[Tuple[str, int]]:
    cleaned_text = re.sub(r'[^\w\s]', '', document.lower())
    words = [word for word in cleaned_text.split() if word.strip()]
    return [(word, 1) for word in words]


def shuffle_and_sort(mapped_values: List[Tuple[str, int]]) -> Dict[str, List[int]]:
    grouped = defaultdict(list)
    for key, value in mapped_values:
        grouped[key].append(value)
    return dict(grouped)


def reduce_function(key: str, values: List[int]) -> Tuple[str, int]:
    total_count = sum(values)
    return (key, total_count)


def mapreduce(documents: List[str]) -> List[Tuple[str, int]]:
    all_mapped = []
    for document in documents:
        mapped_doc = map_function(document)
        all_mapped.extend(mapped_doc)
    
    shuffled = shuffle_and_sort(all_mapped)
    
    results = []
    for key, values in shuffled.items():
        result = reduce_function(key, values)
        results.append(result)
    
    results.sort(key=lambda x: x[1], reverse=True)
    return results

if __name__ == "__main__":
    documents = [
        "Big Data is the future of technology",
        "Data Science uses Big Data analytics",
        "The future is Data driven and Big",
        "Big Data Analytics is important for business",
        "Machine Learning needs Big Data"
    ]

    print("EXERCICIO 1: WORDCOUNT COM MAPREDUCE")
    print("=" * 60)

    results = mapreduce(documents)

    print(f"Total de palavras unicas: {len(results)}")
    print("Top 15 palavras mais frequentes:")
    print("-" * 60)

    for i, (word, count) in enumerate(results[:15], 1):
        print(f"{i:2d}. {word:20s}: {count:3d}")
