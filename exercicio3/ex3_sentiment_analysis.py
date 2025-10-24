from typing import List, Tuple, Dict
from collections import defaultdict
import re


POSITIVE_WORDS = {
    'excelente', 'ótimo', 'bom', 'maravilhoso', 'perfeito', 'adorei',
    'incrível', 'fantástico', 'recomendo', 'qualidade', 'satisfeito',
    'feliz', 'melhor', 'super', 'top', 'amei'
}

NEGATIVE_WORDS = {
    'ruim', 'péssimo', 'horrível', 'terrível', 'decepcionante', 'odiei',
    'defeito', 'problema', 'insatisfeito', 'pior', 'lixo', 'péssima',
    'nunca', 'não recomendo', 'arrependido', 'fraude'
}

class Review:
    def __init__(self, product_id: str, rating: int, text: str):
        self.product_id = product_id
        self.rating = rating
        self.text = text.lower()

    def __repr__(self):
        return f"Review(product={self.product_id}, rating={self.rating})"


def calculate_sentiment_score(text: str) -> float:
    words = re.findall(r'\b\w+\b', text.lower())
    
    if not words:
        return 0.0
    
    positive_count = sum(1 for word in words if word in POSITIVE_WORDS)
    negative_count = sum(1 for word in words if word in NEGATIVE_WORDS)
    
    total_words = len(words)
    score = (positive_count - negative_count) / total_words
    
    return score


def classify_sentiment(score: float) -> str:
    if score > 0.1:
        return 'positivo'
    elif score < -0.1:
        return 'negativo'
    else:
        return 'neutro'


def map_sentiment(review: Review) -> Tuple[str, int]:
    score = calculate_sentiment_score(review.text)
    sentiment = classify_sentiment(score)
    return (sentiment, 1)


def analyze_by_sentiment(reviews: List[Review]) -> Dict[str, int]:
    mapped = [map_sentiment(review) for review in reviews]
    
    grouped = defaultdict(list)
    for sentiment, count in mapped:
        grouped[sentiment].append(count)
    
    result = {}
    for sentiment, counts in grouped.items():
        result[sentiment] = sum(counts)
    
    return result


def map_product_sentiment(review: Review) -> Tuple[str, Tuple[str, int]]:
    score = calculate_sentiment_score(review.text)
    sentiment = classify_sentiment(score)
    return (review.product_id, (sentiment, 1))


def reduce_product_sentiment(product_id: str, 
                            sentiments: List[Tuple[str, int]]) -> Dict:
    sentiment_counts = defaultdict(int)
    for sentiment, count in sentiments:
        sentiment_counts[sentiment] += count
    
    total_reviews = sum(sentiment_counts.values())
    
    result = {
        'product_id': product_id,
        'total_reviews': total_reviews,
        'positivo': sentiment_counts['positivo'],
        'negativo': sentiment_counts['negativo'],
        'neutro': sentiment_counts['neutro'],
        'percent_positive': (sentiment_counts['positivo'] / total_reviews) * 100 if total_reviews > 0 else 0
    }
    
    return result


def map_words_by_sentiment(review: Review) -> List[Tuple[Tuple[str, str], int]]:
    score = calculate_sentiment_score(review.text)
    sentiment = classify_sentiment(score)
    
    words = re.findall(r'\b\w+\b', review.text.lower())
    return [((sentiment, word), 1) for word in words if len(word) > 2]


def compare_rating_sentiment(review: Review) -> Tuple[str, Dict]:
    score = calculate_sentiment_score(review.text)
    sentiment = classify_sentiment(score)
    
    if (review.rating >= 4 and sentiment == 'positivo') or \
       (review.rating <= 2 and sentiment == 'negativo') or \
       (review.rating == 3 and sentiment == 'neutro'):
        match_status = 'match'
    else:
        match_status = 'mismatch'
    
    details = {
        'product_id': review.product_id,
        'rating': review.rating,
        'sentiment': sentiment,
        'score': score,
        'text': review.text[:50] + '...' if len(review.text) > 50 else review.text
    }
    
    return (match_status, details)


def mapreduce_generic(data: List, 
                     map_func, 
                     reduce_func=None) -> List[Tuple]:
    mapped = []
    for item in data:
        result = map_func(item)
        if isinstance(result, list):
            mapped.extend(result)
        else:
            mapped.append(result)

    shuffled = defaultdict(list)
    for key, value in mapped:
        shuffled[key].append(value)

    if reduce_func:
        results = [reduce_func(key, values) for key, values in shuffled.items()]
    else:
        results = [(key, sum(values)) for key, values in shuffled.items()]

    if results and isinstance(results[0], dict):
        return results
    return sorted(results, key=lambda x: x[1] if isinstance(x, tuple) and len(x) > 1 and isinstance(x[1], (int, float)) else 0, reverse=True)


if __name__ == "__main__":
    reviews = [
        Review("PROD001", 5, "Produto excelente! Qualidade maravilhosa, super recomendo!"),
        Review("PROD001", 5, "Adorei! Melhor compra que já fiz. Perfeito!"),
        Review("PROD001", 4, "Muito bom, atendeu minhas expectativas"),
        Review("PROD002", 1, "Péssimo produto, qualidade horrível. Não recomendo!"),
        Review("PROD002", 2, "Decepcionante. Muitos defeitos e problemas."),
        Review("PROD002", 5, "Apesar dos reviews ruins, achei ótimo!"),
        Review("PROD003", 3, "Produto normal, nada de especial"),
        Review("PROD003", 3, "Nem bom nem ruim, mediano"),
        Review("PROD004", 5, "Incrível! Fantástico! Top demais!"),
        Review("PROD004", 1, "Pior compra da minha vida. Horrível!")
    ]

    print("EXERCICIO 3: ANALISE DE SENTIMENTOS EM REVIEWS")
    print("=" * 80)

    print("DISTRIBUICAO GERAL DE SENTIMENTOS:")
    print("-" * 80)
    sentiment_dist = analyze_by_sentiment(reviews)
    total = sum(sentiment_dist.values())
    for sentiment, count in sorted(sentiment_dist.items()):
        pct = (count / total) * 100
        bar = "*" * int(pct / 5)
        print(f"{sentiment.capitalize():15s} : {count:2d} ({pct:5.1f}%) {bar}")

    print("ANALISE POR PRODUTO:")
    print("-" * 80)
    product_results = mapreduce_generic(reviews, map_product_sentiment, reduce_product_sentiment)
    for product_data in product_results:
        print(f"Produto {product_data['product_id']}:")
        print(f"  Total reviews: {product_data['total_reviews']}")
        print(f"  Positivos: {product_data['positivo']} ({product_data['percent_positive']:.1f}%)")
        print(f"  Negativos: {product_data['negativo']}")
        print(f"  Neutros: {product_data['neutro']}")
        print()

    print("TOP PALAVRAS POR SENTIMENTO:")
    print("-" * 80)
    word_results = mapreduce_generic(reviews, map_words_by_sentiment)
    
    sentiment_words = defaultdict(list)
    for (sentiment, word), count in word_results:
        sentiment_words[sentiment].append((word, count))
    
    for sentiment in ['positivo', 'negativo', 'neutro']:
        if sentiment in sentiment_words:
            print(f"\n{sentiment.upper()}:")
            words = sorted(sentiment_words[sentiment], key=lambda x: x[1], reverse=True)[:5]
            for word, count in words:
                print(f"  {word}: {count}")

    print("ANALISE DE CONCORDANCIA (Rating vs Sentimento):")
    print("-" * 80)
    
    matches = 0
    mismatches = 0
    mismatch_examples = []
    
    for review in reviews:
        match_status, details = compare_rating_sentiment(review)
        if match_status == 'match':
            matches += 1
        else:
            mismatches += 1
            mismatch_examples.append(details)
    
    total_comparisons = matches + mismatches
    match_rate = (matches / total_comparisons) * 100 if total_comparisons > 0 else 0
    
    print(f"Taxa de concordancia: {match_rate:.1f}%")
    print(f"Matches: {matches}")
    print(f"Mismatches: {mismatches}")
    
    print("\nExemplos de mismatches:")
    for details in mismatch_examples[:3]:
        print(f"  Rating {details['rating']} vs Sentimento {details['sentiment']}: {details['text']}")