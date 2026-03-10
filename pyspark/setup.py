from setuptools import setup, find_packages

setup(
    name="gmrd-pyspark",
    version="0.1.0",
    description="GMRD Ab Initio to PySpark migration - Phase 1",
    packages=find_packages(),
    python_requires=">=3.9",
    install_requires=[
        "pyspark>=3.4.0",
        "pyyaml>=6.0",
    ],
    extras_require={
        "test": [
            "pytest>=7.0",
            "chispa>=0.9.2",
        ],
    },
)
