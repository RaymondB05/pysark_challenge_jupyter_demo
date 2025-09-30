# Time-Aware Feature Engineering for Recommendation Systems - Online Demo

[![Binder](https://mybinder.org/badge_logo.svg)](https://mybinder.org/v2/gh/RaymondB05/pysark_challenge_jupyter_demo/HEAD?filepath=Time_Aware_Feature_Engineering.ipynb)
[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/RaymondB05/pysark_challenge_jupyter_demo/blob/main/Time_Aware_Feature_Engineering.ipynb)

## 🎯 Live Demo Options

### Option 1: Binder (Recommandé)
- Cliquez sur le badge Binder ci-dessus
- Le notebook s'ouvrira dans un environnement Jupyter interactif
- Toutes les dépendances sont pré-installées
- Gratuit et ne nécessite aucune inscription

### Option 2: Google Colab
- Cliquez sur le badge "Open in Colab"
- Le notebook s'ouvrira dans Google Colab
- Nécessite un compte Google gratuit
- Plus de ressources disponibles

### Option 3: Kaggle Notebooks
- Allez sur https://www.kaggle.com/code
- Uploadez le fichier `.ipynb`
- PySpark est pré-installé sur Kaggle

## 📋 Contenu du Notebook

Ce notebook implémente un pipeline complet de feature engineering temporel pour les systèmes de recommandation avec PySpark :

1. **🏗️ Setup & Initialisation** - Configuration Spark optimisée
2. **📊 Création Dataset** - Données d'interactions user-produit réalistes  
3. **⏰ Features Temporelles** - Agrégats 7j/30j par utilisateur et produit
4. **📅 Scores de Récence** - Pondération exponentielle et jours depuis interaction
5. **📈 Features Rolling** - Moyennes mobiles et tendances utilisateur
6. **🔗 Sessionisation** - Détection sessions avec seuil 30 minutes
7. **🔢 Features Séquentielles** - Rangs interactions et gaps temporels
8. **📊 Analyse & Visualisations** - Tendances temporelles et distributions
9. **🤔 Réflexion** - Défis techniques et optimisations performance

## 🚀 Fonctionnalités

- ✅ Pipeline PySpark complet avec 25+ features engineered
- ✅ Dataset ML-ready avec toutes les features temporelles
- ✅ Visualisations interactives des patterns temporels
- ✅ Documentation complète avec insights business
- ✅ Code optimisé pour performance et scalabilité

## 💡 Comment Utiliser

1. **Binder/Colab** : Cliquez sur un badge et exécutez les cellules
2. **Local** : Téléchargez le repo et lancez `jupyter notebook`
3. **Kaggle** : Importez le notebook dans un nouveau Kaggle Kernel

## 📈 Résultats

Le pipeline génère un dataset final avec :
- **30+ colonnes** de features temporelles
- **Sessions détectées** avec patterns d'usage
- **Trends utilisateurs** avec moyennes mobiles
- **Scores de récence** pour recommandations personnalisées

Parfait pour entraîner des modèles de recommandation avancés !