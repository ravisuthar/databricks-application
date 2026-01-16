#!/bin/ksh

set -e

source ./build-venv.sh

echo "Installing setup.py"
pip install . --use-pep517

echo "generate Train metadata"
source $HOME/venv/bin/activate
pip install venv-pack2 ms-generate-train-metadata
generate-train-metadata
venv-pack -o ../install/common/venv
deactivate

# Include the etc directory and its subfolders in the build package
echo "Including etc directory in the build package"
cp -r ./etc ../install/common/
