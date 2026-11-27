# Lakehouse de maintenance d’un réseau d’eau

Prototype Data & IA exécuté dans **Databricks Free Edition**. Le pipeline transforme des relevés de pression et des procédures de maintenance en deux produits de données : des indicateurs SQL par secteur et un corpus documentaire approuvé pour un assistant RAG.

**[Lire le rapport de démonstration (PDF)](docs/rapport-lakehouse-reseau-eau-jems.pdf)** · [Reproduire le projet](#reproduire-la-démonstration) · [Intégration Azure cible](#intégration-azure-data-factory-à-valider)

- **Delta Lake.** Le rejeu du lot `02` conserve **9 lignes Bronze, 5 relevés Silver et 1 rejet**. Les **11 contrôles** du notebook de vérification sont passés.
- **Lakeflow Jobs.** Le job Serverless `reseau-eau-etl` a terminé avec le statut **Succeeded** en **1 min 12 s** lors de la démonstration du 27 novembre 2026.
- **RAG.** GPT OSS 120B a répondu avec la procédure **`PROC-PRESSION@2`**. Le test sur une consigne archivée a déclenché l’abstention prévue.

Les données, le réseau et le seuil de pression sont fictifs. Ce projet indépendant s’inspire de deux références publiques de JEMS pour la télémétrie et l’interrogation d’un corpus documentaire. [Société du Canal de Provence](https://www.jems-group.com/fr/cas-client/creer-de-nouveaux-services-data-pour-moderniser-lacheminement-de-leau/) · [Artelia](https://www.jems-group.com/fr/cas-client/capitaliser-sur-un-patrimoine-documentaire-massif-grace-a-lia-generative/)

## Architecture

```mermaid
flowchart LR
    src["Relevés CSV et procédures JSONL"] --> bronze["Bronze Delta · fichiers et lignes source"]
    bronze --> silver["Silver Delta · contrôle et fusion par identifiant"]
    silver --> reject["Quarantaine et motif"]
    silver --> kpi["Gold · indicateurs SQL"]
    silver --> corpus["Gold · passages approuvés et versionnés"]
    corpus --> rag["Recherche puis LLM avec citations"]
    silver --> metrics["Compteurs par exécution"]
```

## Résultats observés dans Databricks

| Exécution | Lignes Bronze | Relevés Silver | Rejets cumulés |
| --- | ---: | ---: | ---: |
| Lot 01 | 4 | 4 | 0 |
| Premier passage du lot 02 | 9 | 5 | 1 |
| Rejeu du lot 02 | 9 | 5 | 1 |

Le `MERGE` Delta applique la correction de `R002` à **2,2 bar** et conserve `R003` à **3,8 bar** quand une version plus ancienne arrive. Les deux lignes sources de `R005` donnent une seule mesure Silver. `R006` est isolé avec le motif `PRESSURE_OUT_OF_RANGE`. Le calcul SQL Gold trouve **deux relevés** sous le seuil fictif de 2,5 bar dans **S03** et **zéro dans S07**.

![Contrôles Databricks réussis sur les tables Bronze, Silver, Gold et la quarantaine](docs/verification-delta.png)

**Exemple RAG.** Pour une baisse de pression sous 2,5 bar dans S03, le modèle recommande de vérifier l’heure et l’identifiant du capteur, puis de comparer la mesure au capteur voisin avant d’ouvrir un ticket. Il cite `PROC-PRESSION@2`, section « Vérification d’une anomalie ». La question sur le code `CARNET-ORANGE`, présent dans une procédure archivée, a renvoyé `mode: abstention` et une liste de sources vide.

## Reproduire la démonstration

1. Ouvrir un [workspace Databricks Free Edition](https://www.databricks.com/learn/free-edition). Dans le catalogue de ton workspace, créer un volume `reseau_eau` dans le schéma `default`. Par exemple, exécuter `CREATE VOLUME IF NOT EXISTS <catalogue>.default.reseau_eau` dans un notebook SQL en remplaçant `<catalogue>` par le nom réel.
2. Déposer les trois fichiers de `data/` et `tests/expected_pipeline.json` dans le volume. Importer les fichiers `.py` de `notebooks/` en tant que notebooks source. Exécuter la première cellule de `00_verifier_entrees`, saisir le chemin `/Volumes/<catalogue>/default/reseau_eau`, puis exécuter la seconde cellule. Elle doit afficher 4, 5 et 6 lignes dans les trois fichiers d’entrée.
3. Ouvrir `01_pipeline_delta`, exécuter sa première cellule, puis renseigner `input_root`, `target_catalog` et `target_schema`. Passer `batch_id` à `01`, `02`, puis `02` de nouveau. Pour chaque passage, exécuter les cellules 2 à 5 dans l’ordre.
4. Lancer `03_verifier_demo` avec les mêmes paramètres de volume et de tables. Ce notebook vérifie le contenu Silver, les compteurs des deux exécutions du lot `02`, la quarantaine, les indicateurs et la version de procédure publiée.
5. Dans `02_assistant`, saisir le même `target_catalog` et `target_schema`. Renseigner `model_endpoint` avec le nom d’un endpoint de chat accessible depuis le workspace. Le run documenté utilise `system.ai.gpt-oss-120b`. Poser les deux questions de la démonstration. Le paramètre vide active le mode `recherche`, qui affiche les passages retrouvés.
6. Dans **Jobs & Pipelines**, créer un job avec une tâche **Notebook** Serverless pointant vers `01_pipeline_delta`. Fixer **Max concurrent runs** à `1`. Renseigner les quatre paramètres dans la tâche et lancer le lot `02`. [La configuration du job est aussi disponible sous forme de bundle](databricks.yml).

L’édition gratuite applique des quotas et la disponibilité des modèles dépend du workspace. La génération peut aussi être testée localement via Ollama. Renseigner `export_path` avec un fichier `.json` dans un volume, télécharger l’export puis lancer la commande suivante avec un modèle déjà installé. Voir les [limites Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) et la [documentation Ollama](https://docs.ollama.com/windows).

```sh
python notebooks/02_assistant.py gold_corpus.json "Que faire après trois relevés manquants pour un capteur silencieux ?" --ollama-model qwen2.5:1.5b
```

## Contrôles et suivi des exécutions

Un couple `batch_id` et `source_row_id` identifie une ligne Bronze. Un lot déjà chargé doit rester identique au rejeu. Silver conserve la version la plus récente par `reading_id`. Un même horodatage déjà conservé est stable au rejeu. Les procédures sont rafraîchies en entier, à raison d’une section par version dans ce jeu. Le corpus publie la dernière version de chaque procédure uniquement si elle est approuvée.

Les tests Python couvrent la recherche, l’abstention et le contrôle des citations avec des réponses simulées. GitHub Actions est configuré pour exécuter les mêmes tests que cette commande. Le notebook `03_verifier_demo` contrôle les tables Delta réelles dans le workspace. Les [six questions de validation](tests/questions_rag.json) documentent les sources et comportements attendus.

```sh
python -B -m unittest discover -s tests -v
```

Chaque exécution réussie écrit dans `water_run_log` les compteurs d’entrée, de rejet, de déduplication et l’état des tables après traitement. Lakeflow conserve le statut et la durée du job. Les durées du rapport ont été mesurées sur le jeu de démonstration. Un test sur un jeu plus volumineux permettrait de mesurer le débit et d’examiner le coût des `MERGE` et des comptages avec le profil de requête.

## Intégration Azure Data Factory à valider

Le modèle [WaterLakehouse](azure/adf/pipeline/WaterLakehouse.json) copie le CSV du lot et le JSONL vers un dossier de dépôt ADLS Gen2. Une activité Databricks Notebook transmet au même ETL le lot, le chemin d’entrée et le catalogue et schéma cibles. Il utilise le [dataset binaire paramétré](azure/adf/dataset/BinaryAdlsFile.json).

Dans un abonnement Azure autorisé, créer la Data Factory, un compte ADLS Gen2 et un workspace Azure Databricks. Raccorder le dataset à un linked service `ADLS_Gen2` et le notebook à un linked service `Azure_Databricks`. Configurer l’accès via identité managée selon l’environnement, autoriser la lecture du dossier de dépôt depuis Unity Catalog et importer le notebook dans le workspace Azure. Le paramètre `input_root` doit désigner ce dossier, via un volume ou un emplacement ADLS autorisé. Importer le pipeline et le dataset dans le dépôt ADF selon sa structure, renseigner les paramètres, puis lancer un run manuel depuis ADF Studio. Les ressources et l’exécution Azure sont facturées selon l’abonnement. [Documentation de l’activité Notebook](https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-notebook) · [Tarification ADF](https://azure.microsoft.com/en-us/pricing/details/data-factory/data-pipeline/)
