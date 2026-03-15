from pathlib import Path


SKILL_FILES = {
    "airflow": "skills/analyzing-airflow-log.md",
    "python": "skills/debugging-python-stacktrace.md",
    "sql": "skills/debugging-sql.md",
    "kubernetes": "skills/debugging-kubernetes.md",
}


def load_skill_file(path):
    file_path = Path(path)
    if not file_path.exists():
        return None

    content = file_path.read_text().strip()
    if not content:
        return None

    return content


def select_skills(context):
    text = str(context).lower()

    selected = set()

    if any(token in text for token in ["airflow", "dag", "taskinstance", "log_url"]):
        selected.add("airflow")
    if any(
        token in text
        for token in ["traceback", "exception", "importerror", "stacktrace"]
    ):
        selected.add("python")
    if any(
        token in text for token in ["sql", "query", "database", "postgres", "mysql"]
    ):
        selected.add("sql")
    if any(
        token in text
        for token in ["k8s", "kubernetes", "pod", "oomkilled", "container"]
    ):
        selected.add("kubernetes")

    if not selected:
        selected.update(["airflow", "python"])

    return sorted(selected)


def build_skills_block(context):
    chosen = select_skills(context)

    blocks = []
    for name in chosen:
        content = load_skill_file(SKILL_FILES[name])
        if content:
            blocks.append(f"### Skill: {name}\n{content}")

    if not blocks:
        return ""

    return "\n\n".join(blocks)
