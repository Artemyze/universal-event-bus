from setuptools import setup, find_packages

setup(
    name="event-bus",
    version="1.0.0",
    packages=find_packages(),
    package_dir={"": "."},
    py_modules=["bus", "factory"],
    python_requires=">=3.8",
)