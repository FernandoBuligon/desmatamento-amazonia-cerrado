"""Executa o roteiro e grava resultado separado em reports."""
import nbformat
from nbclient import NotebookClient
from .utils import ROOT

def main():
    notebook=nbformat.read(ROOT/'notebooks/01_analise_exploratoria.ipynb',as_version=4)
    nbformat.validate(notebook)
    NotebookClient(notebook,timeout=120,kernel_name='python3',resources={'metadata':{'path':str(ROOT)}}).execute()
    nbformat.write(notebook,ROOT/'reports/notebook_executado.ipynb')
if __name__=='__main__': main()
