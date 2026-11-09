"""Score a single review with VADER and map the score to a sentiment class."""

from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

_analyzer = SentimentIntensityAnalyzer()


def score(text: str) -> float:
    """Return the VADER compound score in [-1, 1]."""
    return _analyzer.polarity_scores(text)["compound"]


def label(compound: float) -> str:
    """Map a compound score to 'negative', 'neutral' or 'positive'."""
    if compound <= -0.05:
        return "negative"
    if compound >= 0.05:
        return "positive"
    return "neutral"
