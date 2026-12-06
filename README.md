# DLP PII Platform : Détection et protection des données personnelles dans les logs

Projet ENSIASD (Big Data Avancé) : architecture **DLP & Data Lineage** basée sur **Elasticsearch**, avec traitement **Spark** (batch + streaming) et analyse de graphe **GraphX**.

**Auteurs :** Najat Aderdour & Wijdane Abouzaid
**Établissement :** ENSIASD Taroudant, filière AI & Data Engineering

---

## Objectif

Détecter, masquer et tracer les données personnelles (PII) présentes dans des logs applicatifs, en suivant une architecture en couches **Bronze → Silver → Gold** :

| Couche | Rôle |
|--------|------|
| **Bronze** | Ingestion brute des logs (Logstash → Elasticsearch) |
| **Silver** | Nettoyage, détection et masquage des PII |
| **Gold** | Agrégations et indicateurs prêts pour l'analyse (Kibana) |

---

## Architecture

- **Elasticsearch** : cluster de 2 nœuds (`elk-01`, `elk-02`) + **Kibana**
- **Logstash** : pipelines `dlp-bronze.conf` et `silver_gold.conf`
- **Spark Batch** : transformations Silver/Gold et analyses
- **Spark Structured Streaming** : traitement des logs en flux
- **GraphX (Scala)** : analyse du lineage / relations entre entités
- **Docker Compose** : déploiement de chaque nœud

---

## Structure du dépôt

```
.
├── Code_Source/
│   ├── Data_Generation/     # prepare_dataset.py, stream_generator.py (données synthétiques)
│   ├── Elasticsearch/       # mappings et scripts (apply_mapping.ps1, apply_silver_gold.ps1)
│   ├── GraphX/              # graph.scala
│   ├── Logstash/            # dlp-bronze.conf, silver_gold.conf
│   ├── Spark_Batch/         # silver_gold.py, batch_analyses.py
│   └── Spark_Streaming/     # stream_app.py
├── Configurations/
│   ├── node-1/              # docker-compose.yml + .env.example
│   └── node-2/              # docker-compose.yml + .env.example
├── Rapport/                 # Rapport final (PDF)
└── Datasets/                # NON versionné (régénéré par les scripts)
```

> Les dossiers `Datasets/` et `Video/` ne sont pas versionnés (trop lourds). Les données sont **synthétiques** et se régénèrent avec les scripts de `Code_Source/Data_Generation/`.

---

## Prérequis

- Docker Desktop (backend WSL2 sous Windows)
- Python 3.x
- Apache Spark
- Scala (pour GraphX)

---

## Installation et lancement

### 1. Cloner le dépôt

```bash
git clone https://github.com/wijdaneabou/dlp-pii-platform.git
cd dlp-pii-platform
```

### 2. Configurer les variables d'environnement

Dans `Configurations/node-1/` et `Configurations/node-2/`, copier `.env.example` en `.env` et renseigner les valeurs (IP des nœuds, mots de passe, version de la stack).

### 3. Démarrer le cluster Elasticsearch

Sur chaque machine, depuis son dossier de configuration :

```bash
docker compose up -d
```

### 4. Appliquer les mappings Elasticsearch

```powershell
.\Code_Source\Elasticsearch\apply_mapping.ps1
.\Code_Source\Elasticsearch\apply_silver_gold.ps1
```

### 5. Générer les données

```bash
python Code_Source/Data_Generation/prepare_dataset.py
python Code_Source/Data_Generation/stream_generator.py
```

### 6. Lancer les traitements

```bash
# Batch
spark-submit Code_Source/Spark_Batch/silver_gold.py
spark-submit Code_Source/Spark_Batch/batch_analyses.py

# Streaming
spark-submit Code_Source/Spark_Streaming/stream_app.py
```

> Adapter les commandes (master, packages, chemins) à votre environnement.

---

## Livrables

- 📄 **Rapport :** [`Rapport/Rapport_Final_ADERDOUR_ABOUZAID.pdf`](Rapport/Rapport_Final_ADERDOUR_ABOUZAID.pdf)
- 🎥 **Vidéo de démonstration :** *(ajouter le lien Drive / YouTube ici)*

---

## Technologies

`Elasticsearch` · `Kibana` · `Logstash` · `Apache Spark` · `Spark Structured Streaming` · `GraphX` · `Scala` · `Python` · `Docker`
