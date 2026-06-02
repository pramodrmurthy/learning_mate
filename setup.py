"""Setup script for Pipeline Framework."""

from setuptools import setup, find_packages

setup(
    name="pipeline-framework",
    version="1.0.0",
    description="A declarative framework for building LLM-based content generation pipelines",
    author="Content Tools Engineering",
    packages=find_packages(),
    python_requires=">=3.11",
    install_requires=[
        "jsonschema>=4.0.0",
        "pandas>=1.3.0",
    ],
    entry_points={
        "console_scripts": [
            "pipeline-framework=pipeline_framework.__main__:main",
        ],
    },
    classifiers=[
        "Development Status :: 3 - Alpha",
        "Intended Audience :: Developers",
        "Programming Language :: Python :: 3.11",
    ],
)
