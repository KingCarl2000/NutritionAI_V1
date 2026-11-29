import os
from typing import List
from setuptools import find_packages, setup


def get_requirements(file_path: str) -> List[str]:
    """Đọc danh sách thư viện hợp lệ từ file requirements."""
    requirement_lst: List[str] = []
    if not os.path.exists(file_path):
        print(f"Requirement file not found at: {file_path}")
        return requirement_lst
    with open(file_path, "r", encoding="utf-8") as file:
        for line in file:
            requirement = line.strip()
            # Bỏ qua dòng trống, comment và các cờ pip (-e ., -r, v.v.)
            if requirement and not requirement.startswith("#") and not requirement.startswith("-"):
                requirement_lst.append(requirement)
    return requirement_lst


base_reqs = get_requirements("requirements/base.txt")
ml_reqs = get_requirements("requirements/ml.txt")
llm_reqs = get_requirements("requirements/llm.txt")

extras = {}
if ml_reqs:
    extras["ml"] = ml_reqs
if llm_reqs:
    extras["llm"] = llm_reqs
if ml_reqs or llm_reqs:
    # Loại bỏ trùng lặp nếu ml.txt và llm.txt có thư viện chung
    extras["all"] = list(dict.fromkeys(ml_reqs + llm_reqs))

setup(
    packages=find_packages(
        where=".",
        include=["src", "src.*"],
        exclude=[
            "tests*",
            "notebooks*",
            "docs*",
            "infra*",
            "Artifacts*",
            "mlruns*",
        ],
    ),
    install_requires=base_reqs,
    extras_require=extras,
)