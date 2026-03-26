from setuptools import setup, find_packages

setup(
    name="dab_project",
    version="0.1.0",
    description="Databricks Asset Bundles for ETL",
    packages=find_packages(where="./src"),
    package_dir={"": "src"},
    install_requires=["setuptools"],
    entry_points={"packages": ["main=dab_project.main:main"]},
)
