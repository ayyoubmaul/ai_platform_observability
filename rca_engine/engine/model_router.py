MODEL_MAP = {
    "manager": "qwen/qwen3-32b",
    "data-agent": "qwen/qwen3-32b",
    "infra-agent": "qwen/qwen3-32b",
    "summarizer": "qwen/qwen3-32b",
}


def get_model(agent):
    return MODEL_MAP.get(agent, "qwen/qwen3-32b")
