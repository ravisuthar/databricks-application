#!/bin/ksh

set -e

#module load python/core/3.10.11
#module load mmssddeeartifactory-eng-tools/prod

echo "creating directory: ../install/common"
mkdir -p ../install/common
export HOME=/var/tmp/${USER}

echo "setting up user"
unset http_proxy https_proxy
export PIP_CONFIG_FILE=$HOME/pip.conf
setup_user -cli pypi

echo "creating a venv"
rm -rf $HOME/venv
python -m venv $HOME/venv
source $HOME/venv/bin/activate

echo "installing pip upgrade"
pip install --upgrade pip

echo "installing dependencies"
pip install -v pip -r requirements.txt --use-pep517
