"""Small multinomial Naive Bayes router. Only tools produce customer-facing text."""
import math
import re
from collections import Counter

from tracking import classify


def locate(data):
    point = data["location"]
    if not point:
        return "There is no live rider location available."
    return (f"Rider last seen at {point['lat']:.5f}, {point['lng']:.5f}. "
            f"Estimated arrival in {math.ceil(data['eta_seconds']/60)} minutes.")


def explain(data):
    return classify(data)[1]


def words(text):
    return re.findall("[a-z]+", text.lower())


TRAINING = {
    locate: "where is my order where is the rider track delivery location status eta when arrival",
    explain: "why is my order late why delayed delay reason taking so long slow overdue waiting",
}
COUNTS = {tool: Counter(words(text)) for tool, text in TRAINING.items()}
VOCAB = set().union(*COUNTS.values())


def ask(question, data):
    terms = [word for word in words(question) if word in VOCAB]

    def score(tool):
        counts = COUNTS[tool]
        return sum(math.log((counts[word]+1)/(counts.total()+len(VOCAB))) for word in terms)

    tool = max(COUNTS, key=score)
    return {"answer": f"Order status is {data['status']}. {tool(data)}",
            "tool": tool.__name__, "delay_reason": classify(data)[0], "order": data}
