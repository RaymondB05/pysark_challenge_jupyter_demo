# 📂 Guide d'Utilisation avec Dataset CSV

## 🎯 Format CSV Requis

Le script peut maintenant lire des fichiers CSV d'interactions utilisateur-produit. Voici le format attendu :

### 📋 Colonnes Obligatoires

| Colonne | Type | Description | Exemple |
|---------|------|-------------|---------|
| `user_id` | Entier | Identifiant unique de l'utilisateur | 1, 2, 3... |
| `product_id` | Entier | Identifiant unique du produit | 101, 102, 103... |
| `rating` | Décimal | Note donnée (généralement 1-5) | 4.5, 3.0, 5.0... |
| `timestamp` | DateTime | Horodatage de l'interaction | 2025-09-01 14:30:00 |

### 📝 Exemple de fichier CSV

```csv
user_id,product_id,rating,timestamp
1,101,5.0,2025-09-01 09:00:00
1,102,4.0,2025-09-01 09:05:00
2,101,3.5,2025-09-01 10:15:00
2,103,5.0,2025-09-01 10:20:00
```

## 🔧 Configuration du Script

### 📁 Placement du Fichier CSV

1. **Option 1: Dossier `data/`** (recommandé)
   ```
   Challenge_pyspark/
   ├── data/
   │   └── interactions.csv
   ├── main.py
   └── ...
   ```

2. **Option 2: Chemin personnalisé**
   - Modifiez la variable `CSV_FILE_PATH` dans `main.py`

### ⚙️ Paramètres Configurables

Dans le fichier `main.py`, vous pouvez ajuster ces variables :

```python
# Configuration du fichier CSV
CSV_FILE_PATH = "data/interactions.csv"     # Chemin vers votre fichier
USER_COLUMN = "user_id"                     # Nom de colonne utilisateur
PRODUCT_COLUMN = "product_id"               # Nom de colonne produit  
RATING_COLUMN = "rating"                    # Nom de colonne rating
TIMESTAMP_COLUMN = "timestamp"              # Nom de colonne timestamp
```

### 📊 Formats de Timestamp Supportés

Le script détecte automatiquement ces formats :

- `YYYY-MM-DD HH:MM:SS` (recommandé)
- `YYYY-MM-DD HH:MM:SS.SSS`
- `MM/DD/YYYY HH:MM:SS`
- `DD/MM/YYYY HH:MM:SS`
- `YYYY-MM-DD`

## 🚀 Utilisation

### 1️⃣ **Avec votre propre fichier CSV**

```bash
# 1. Placez votre fichier CSV dans le dossier data/
mkdir data
cp votre_dataset.csv data/interactions.csv

# 2. Exécutez le script
python main.py
```

### 2️⃣ **Sans fichier CSV (génération automatique)**

```bash
# Le script créera automatiquement un dataset d'exemple
python main.py
```

### 3️⃣ **Avec des colonnes personnalisées**

Modifiez ces lignes dans `main.py` :

```python
CSV_FILE_PATH = "mon_dossier/mes_interactions.csv"
USER_COLUMN = "user_identifier"
PRODUCT_COLUMN = "item_id" 
RATING_COLUMN = "score"
TIMESTAMP_COLUMN = "interaction_time"
```

## 🧹 Nettoyage Automatique des Données

Le script effectue automatiquement :

✅ **Suppression des lignes nulles**
✅ **Validation des types de données**
✅ **Filtrage des valeurs aberrantes**
✅ **Conversion des timestamps**
✅ **Standardisation des colonnes**

### 📊 Validations Appliquées

- `user_id` et `product_id` > 0
- `rating` entre 1 et 5
- `timestamp` valide et non-null
- Suppression des doublons exacts

## 📈 Datasets Recommandés

### 🎬 **MovieLens**
- Format : userId, movieId, rating, timestamp
- Taille : 100k à 25M interactions
- URL : https://grouplens.org/datasets/movielens/

### 🛒 **Amazon Product Reviews**
- Format : user, item, rating, timestamp
- Taille : Variable selon catégorie
- Source : Kaggle, AWS Open Data

### 🎵 **Last.fm**
- Format : user, artist, plays, timestamp
- Adaptation nécessaire pour les ratings
- Source : Kaggle

## ❌ Problèmes Courants

### **Fichier non trouvé**
```
❌ Fichier non trouvé: data/interactions.csv
💡 Génération d'un dataset d'exemple...
```
**Solution** : Créez le dossier `data/` et placez votre fichier CSV

### **Colonnes manquantes**
```
❌ Colonnes manquantes: ['user_id', 'product_id']
```
**Solution** : Vérifiez les noms de colonnes et ajustez les variables de configuration

### **Erreurs de parsing timestamp**
```
⚠️ Erreur de conversion de type
```
**Solution** : Vérifiez le format de vos timestamps ou convertissez-les au format `YYYY-MM-DD HH:MM:SS`

### **Dataset trop petit**
```
⚠️ Dataset final: 10 interactions
```
**Solution** : Utilisez un dataset plus volumineux (minimum 1000+ interactions recommandé)

## 📊 Sortie Attendue

Après exécution, vous obtiendrez :

```
output/
├── ml_ready_dataset.parquet/          # Dataset complet optimisé
├── ml_ready_dataset_sample/           # Échantillon CSV (100 lignes)
└── dataset_statistics/                # Statistiques descriptives
```

## 🎯 Prochaines Étapes

1. **Préparez votre fichier CSV** au format requis
2. **Ajustez la configuration** si nécessaire
3. **Exécutez le script** : `python main.py`
4. **Vérifiez les résultats** dans le dossier `output/`
5. **Utilisez le dataset ML-ready** pour vos modèles !

---

💡 **Conseil** : Commencez avec un petit échantillon de vos données (1000-10000 lignes) pour tester, puis utilisez le dataset complet.