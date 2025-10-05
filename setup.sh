#!/bin/bash
#remove existing venv
rm -rf .venv

#create virtual environmment 
uv venv .venv

#activate 
source .venv/bin/activate

#install requirements.txt 
uv pip install -r requirements.txt

