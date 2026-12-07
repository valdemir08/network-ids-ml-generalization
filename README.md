# Avaliação da Generalização Cross-Dataset em Sistemas de Detecção de Intrusão em Rede

Este repositório reúne o código e os resultados do PCC que compara cinco algoritmos supervisionados na detecção de intrusão em redes. Os experimentos utilizam CICIDS2017, UNSW-NB15 e IoT-23 nos cenários *intra-dataset*, *cross-dataset* e de treinamento com datasets combinados.

## Estrutura do projeto

- [`src/`](src/) reúne as configurações dos datasets, as funções de extração e rotulagem dos fluxos e as etapas de preparação dos dados.
- [`scripts/run_dataset_pipeline.py`](scripts/run_dataset_pipeline.py) executa a preparação dos rótulos, a extração dos fluxos dos arquivos PCAP, a associação com os rótulos e a consolidação dos dados por dataset.
- [`notebooks/`](notebooks/) reúne a análise dos dados, o treinamento, a avaliação e a geração de tabelas e figuras.
- [`results/`](results/) reúne os resultados da busca de hiperparâmetros, das avaliações finais, dos testes estatísticos e da análise dos resultados.
- [`requirements.txt`](requirements.txt) registra as dependências do projeto.

## Notebooks

| Notebook | Função |
| --- | --- |
| [`00_split.ipynb`](notebooks/00_split.ipynb) | Divide as amostras em partições de treinamento e teste. |
| [`01_overview.ipynb`](notebooks/01_overview.ipynb) | Apresenta uma visão geral dos dados e verifica registros duplicados. |
| [`02_feature_dispersion.ipynb`](notebooks/02_feature_dispersion.ipynb) | Calcula estatísticas descritivas e medidas de dispersão dos atributos. |
| [`03_feature_distribution.ipynb`](notebooks/03_feature_distribution.ipynb) | Examina as distribuições dos atributos e identifica valores constantes ou pouco frequentes. |
| [`05_feature_correlation_heatmap.ipynb`](notebooks/05_feature_correlation_heatmap.ipynb) | Analisa as correlações entre os atributos e gera mapas de calor. |
| [`06_tests.ipynb`](notebooks/06_tests.ipynb) | Usa regressão logística para explorar conjuntos de atributos. |
| [`07_model_training.ipynb`](notebooks/07_model_training.ipynb) | Realiza a busca de hiperparâmetros e treina os modelos nas seis origens de treinamento. |
| [`09_model_evaluation.ipynb`](notebooks/09_model_evaluation.ipynb) | Avalia os modelos nas partições de teste e salva as métricas e matrizes de confusão. |
| [`10_results_analysis.ipynb`](notebooks/10_results_analysis.ipynb) | Consolida os resultados dos experimentos em tabelas e gráficos. |
| [`12_friedman_test.ipynb`](notebooks/12_friedman_test.ipynb) | Compara os modelos nas partições de treinamento das bases individuais com os testes de Friedman e Nemenyi. |
| [`14_svm_investigation.ipynb`](notebooks/14_svm_investigation.ipynb) | Explora os erros do SVM linear e de outros modelos treinados no UNSW-NB15. |
| [`15_feature_distribution_boxplots.ipynb`](notebooks/15_feature_distribution_boxplots.ipynb) | Gera boxplots dos atributos de fluxo por dataset e classe. |
| [`samples.ipynb`](notebooks/samples.ipynb) | Consulta exemplos de valores dos atributos nos datasets. |

## Dados e modelos

Os datasets processados e os modelos treinados estão disponíveis na [versão `pcc-v1.0`](https://github.com/valdemir08/network-ids-ml-generalization/releases/tag/pcc-v1.0). O [README dos artefatos](README_artefatos.md) descreve o conteúdo dos arquivos e o ambiente usado nos experimentos.
