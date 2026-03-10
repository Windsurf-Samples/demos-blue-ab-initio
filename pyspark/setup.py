"""Setup script for GMRD PySpark ETL platform."""

from setuptools import setup, find_packages

setup(
    name="gmrd-pyspark-etl",
    version="1.0.0",
    description="GMRD Ab Initio to PySpark ETL migration",
    author="GMRD Data Engineering",
    packages=find_packages(exclude=["tests"]),
    python_requires=">=3.9",
    install_requires=[
        "pyspark>=3.4.0,<4.0.0",
        "pyyaml>=6.0",
        "jaydebeapi>=1.2.3",
        "JPype1>=1.4.0",
    ],
    extras_require={
        "airflow": ["apache-airflow>=2.7.0"],
        "dev": [
            "pytest>=7.0.0",
            "pytest-spark>=0.6.0",
            "ruff>=0.1.0",
            "mypy>=1.0.0",
        ],
    },
)
