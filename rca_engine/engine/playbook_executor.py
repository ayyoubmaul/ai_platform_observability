import json
from .agent_runner import run_agent


SUPPORTED_AGENTS = {"data-agent", "infra-agent"}


def select_agent(decision_text):
    if not decision_text:
        return "infra-agent"

    try:
        payload = json.loads(decision_text)
        selected = payload.get("selected_agent")
        if selected in SUPPORTED_AGENTS:
            return selected
    except Exception:
        pass

    lowered = decision_text.lower()
    if "data-agent" in lowered or "data agent" in lowered:
        return "data-agent"
    if "infra-agent" in lowered or "infra agent" in lowered:
        return "infra-agent"

    return "infra-agent"


def run_playbook(playbook, context):

    decision = run_agent("manager", context)

    agent = select_agent(decision)

    result = run_agent(agent, context)

    return result
