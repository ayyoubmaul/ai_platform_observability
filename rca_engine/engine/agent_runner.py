from pathlib import Path
from openai import OpenAI
from .model_router import get_model
from .tool_executor import build_skills_block
import os

client = OpenAI(
    base_url="https://api.groq.com/openai/v1",
    api_key=os.getenv("GROQ_API_KEY"),
)


def load_md(path):
    candidate_paths = [
        Path(path),
        Path(path.replace("rca_engine/agents/", "agents/")),
    ]

    for candidate in candidate_paths:
        if candidate.exists():
            return candidate.read_text()

    raise FileNotFoundError(f"Agent prompt file not found. Tried: {candidate_paths}")


def run_agent(agent, context):

    prompt = load_md(f"rca_engine/agents/{agent}.md")
    skills_block = build_skills_block(context)

    if skills_block:
        prompt = (
            f"{prompt}\n\n"
            "Use the following skills when they are relevant to the evidence. "
            "Do not invent facts not present in the context or logs.\n\n"
            f"{skills_block}"
        )

    model = get_model(agent)

    response = client.chat.completions.create(
        model=model,
        messages=[
            {"role": "system", "content": prompt},
            {"role": "user", "content": str(context)},
        ],
    )

    return response.choices[0].message.content
