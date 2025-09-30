# 🚀 Time-Aware Feature Engineering for Recommendation Systems

[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/RaymondB05/pysark_challenge_jupyter_demo/blob/main/Time_Aware_Feature_Engineering.ipynb)
[![Binder](https://mybinder.org/badge_logo.svg)](https://mybinder.org/v2/gh/RaymondB05/pysark_challenge_jupyter_demo/HEAD?filepath=Time_Aware_Feature_Engineering.ipynb)

## 🎯 Exécution en Ligne - Cliquez pour démarrer !

### ⚡ **Option 1: Google Colab (Recommandé pour PySpark)**
Cliquez sur le badge **"Open in Colab"** ci-dessus pour ouvrir le notebook directement dans Google Colab avec :
- ✅ PySpark pré-configuré automatiquement
- ✅ 12GB RAM gratuits 
- ✅ GPU/TPU disponibles si nécessaire
- ✅ Sauvegarde automatique dans Google Drive

### 🌐 **Option 2: Binder (Gratuit, sans inscription)**
Cliquez sur le badge **"launch binder"** pour un environnement Jupyter complet avec :
- ✅ Toutes les dépendances pré-installées
- ✅ Aucune inscription requise
- ✅ Interface Jupyter classique
- ⚠️ Limité en ressources (2GB RAM)

### 📊 **Option 3: Kaggle Notebooks**
1. Allez sur [kaggle.com/code](https://www.kaggle.com/code)
2. Uploadez le fichier `Time_Aware_Feature_Engineering.ipynb`
3. PySpark est déjà disponible sur Kaggle !

---

## 📋 **Contenu du Challenge**

Pipeline complet de **feature engineering temporel** pour systèmes de recommandation utilisant **PySpark** :

### 🏗️ **Features Implémentées :**
1. **⏰ Agrégats Temporels** - Interactions 7j/30j par utilisateur/produit
2. **📅 Scores de Récence** - Pondération exponentielle + jours depuis interaction  
3. **📊 Features Rolling** - Moyennes mobiles 3/5 périodes + volatilité
4. **🔗 Sessionisation** - Détection sessions (seuil 30min d'inactivité)
5. **🔢 Features Séquentielles** - Rangs interactions + gaps temporels
6. **📈 Visualisations** - Tendances temporelles et distributions

### 📊 **Résultats :**
- **30+ features** temporelles générées automatiquement
- **Dataset ML-ready** avec toutes les transformations
- **Pipeline scalable** optimisé pour la production
- **Documentation complète** avec insights business

## 📂 **Dataset Utilisé**

### 🛒 **Amazon Product Reviews Dataset**
Le pipeline a été testé et optimisé avec un dataset Amazon contenant :
- **📦 Produits** : Électronique, accessoires, câbles USB
- **👥 Multi-utilisateurs** : Format complexe avec plusieurs reviewers par produit
- **⭐ Ratings** : Échelle 1-5 avec décimales (ex: 4.2, 3.8)
- **📊 Volume** : ~1500 lignes originales → 10,000+ après explosion
- **🔧 Format spécialisé** : IDs alphanumériques Amazon (ex: AG3D6O4STAQKAY...)

### 🎯 **Transformation Pipeline**
```
📥 Input:  amazon.csv (1,465 lignes, multi-users par ligne)
🔄 Process: Explosion + Feature Engineering + Sampling
📤 Output: ml_ready_dataset (3,000 lignes × 31 features)
```

## 🚫 **Fichiers Exclus du Repository**

Pour des raisons de **confidentialité et taille**, les fichiers suivants sont exclus via `.gitignore` :

### 📊 **Données (`.gitignore`)**
```bash
# Datasets originaux et transformés
data/                          # Dossier contenant amazon.csv
*.csv                         # Tous les fichiers CSV de données  
*.parquet                     # Formats Parquet optimisés
ml_ready_dataset/             # Dataset final format Parquet
ml_ready_dataset_backup.csv   # Dataset final format CSV
output/                       # Résultats d'exécutions

# Cache et temporaires PySpark  
spark-warehouse/              # Entrepôt Spark local
metastore_db/                 # Base de métadonnées Derby
*.log                         # Logs d'exécution
_temporary/                   # Fichiers temporaires Spark
```

### 💡 **Pourquoi cette exclusion ?**
- **🔒 Confidentialité** : Pas de données sensibles sur GitHub
- **💾 Taille** : Datasets peuvent être lourds (plusieurs GB) 
- **🚀 Performance** : Repository léger = clonage rapide
- **🔄 Reproductibilité** : Le code génère les datasets automatiquement

### 📋 **Structure du Projet**
```
Challenge_pyspark/
├── 📄 main.py                    # Pipeline principal PySpark
├── 📊 requirements.txt           # Dépendances Python
├── 📚 README.md                  # Cette documentation
├── 📖 CSV_INPUT_GUIDE.md         # Guide d'utilisation CSV
├── 🚫 .gitignore                 # Exclusions (données)
├── 📁 data/                      # [EXCLU] Datasets source
├── 📁 ml_ready_dataset/          # [EXCLU] Dataset final Parquet
└── 📄 ml_ready_dataset_backup.csv # [EXCLU] Dataset final CSV
```

---

## 🛠️ **Installation Locale (optionnel)**

Si vous préférez l'exécuter localement :

```bash
# Cloner le repository
git clone https://github.com/RaymondB05/pysark_challenge_jupyter_demo.git
cd pysark_challenge_jupyter_demo

# Installer les dépendances
pip install -r requirements.txt

# Lancer Jupyter
jupyter notebook Time_Aware_Feature_Engineering.ipynb
```

---

## 🎯 **Démo Rapide - 2 minutes**

1. **Cliquez sur le badge Google Colab** ☝️
2. **Exécutez toutes les cellules** : `Runtime → Run all`
3. **Observez** la génération automatique des features temporelles
4. **Explorez** les visualisations interactives en fin de notebook

**C'est parti ! 🚀**