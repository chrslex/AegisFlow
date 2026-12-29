from app.config import Settings
from app.embeddings import Embedder, GeminiEmbedder, MockEmbedder


def build_embedder(settings: Settings) -> Embedder:
    if settings.llm_provider == "gemini":
        if not settings.gemini_api_key:
            raise ValueError("GEMINI_API_KEY is required when LLM_PROVIDER=gemini")
        return GeminiEmbedder(settings.gemini_api_key, settings.gemini_base_url, settings.gemini_embedding_model)
    return MockEmbedder()
