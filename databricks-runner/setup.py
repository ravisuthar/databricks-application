import setuptools

setuptools.setup(
    name="dbx",
    version="1.0.0",
    packages=setuptools.find_packages(exclude=["tests", "integration_tests"]),
    include_package_data=True,
    author="test",
    author_email="test@gmail.com",
    description="Databricks framework",
    entry_points={
        "console_scripts": [
            "dbx_file_upload=dbx.dbx_file_upload:start",
            "dbx_run_jar=dbx.dbx_run_jar:start"
        ]
    },
)
