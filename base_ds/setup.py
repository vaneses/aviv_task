from setuptools import setup, find_packages
from pathlib import Path

this_directory = Path(__file__).parent
requirements_file = this_directory / "connections" / "requirements.txt"

install_requires = [line.replace('==', '>=') for line in requirements_file.read_text().splitlines()]

setup(
    name="connections",
    version="1.10.0",
    packages=find_packages(where="."),
    package_dir={"": "."},
    install_requires=install_requires,
    package_data={
        "connections": ["*.yml", "*.crt", "*.ipynb"],
    },
    include_package_data=True
)