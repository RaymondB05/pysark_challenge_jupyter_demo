from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import TimestampType
from datetime import datetime, timedelta

# -------------------------------
# Configuration pour Dataset Amazon
# -------------------------------
print("\n📊 Chargement du dataset CSV...")

# Configuration optimisée pour le dataset Amazon
CSV_FILE_PATH = "data/amazon.csv"        # Votre fichier Amazon CSV
USER_COLUMN = "user_id"                  # Colonne utilisateur dans Amazon CSV
PRODUCT_COLUMN = "product_id"            # Colonne produit dans Amazon CSV
RATING_COLUMN = "rating"                 # Colonne rating dans Amazon CSV
TIMESTAMP_COLUMN = None                  # Pas de timestamp - sera généré automatiquement

# Options spécialisées pour dataset Amazon (ajustez selon vos besoins) :
SAMPLE_SIZE = 3000                       # Limiter pour test initial - changez à None pour tout
MIN_USER_INTERACTIONS = 1                # Filtrer utilisateurs (1 = garder tous)
MIN_PRODUCT_INTERACTIONS = 1             # Filtrer produits (1 = garder tous)  
RATING_FILTER_MIN = 0.0                  # Rating minimum accepté (0 pour Amazon)
RATING_FILTER_MAX = 5.0                  # Rating maximum accepté
EXPLODE_MULTI_USERS = True               # Exploser les lignes multi-utilisateurs Amazon
REMOVE_INVALID_RATINGS = True            # Supprimer ratings non-numériques

print("🔧 Configuration optimisée pour Amazon dataset:")
print(f"   📊 Échantillonnage: {'Complet' if SAMPLE_SIZE is None else f'{SAMPLE_SIZE} lignes'}")
print(f"   👥 Seuil utilisateur: min {MIN_USER_INTERACTIONS} interactions") 
print(f"   📦 Seuil produit: min {MIN_PRODUCT_INTERACTIONS} interactions")
print(f"   ⭐ Plage ratings: {RATING_FILTER_MIN} - {RATING_FILTER_MAX}")
print(f"   🔧 Multi-utilisateurs: {'Activé' if EXPLODE_MULTI_USERS else 'Désactivé'}")
print(f"   🧹 Nettoyage ratings: {'Activé' if REMOVE_INVALID_RATINGS else 'Désactivé'}")

print("📋 Structure détectée du dataset Amazon:")
print("   - user_id: Identifiants des utilisateurs")
print("   - product_id: Identifiants des produits") 
print("   - rating: Notes des produits (format décimal)")
print("   - product_name: Noms des produits")
print("   - review_content: Contenu des avis")
print("   ⚠️  Pas de timestamp détecté - génération automatique")

# -------------------------------
# 1. Initialize Spark Session
# -------------------------------
import os
import sys

# Fix pour Windows - pointer vers le bon Python
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = SparkSession.builder \
    .appName("TimeFeatureChallenge") \
    .config("spark.sql.shuffle.partitions", "8") \
    .config("spark.driver.memory", "2g") \
    .config("spark.executor.memory", "2g") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

print("🚀 Spark Session initialisé avec succès!")

# -------------------------------
# 2. CSV Dataset Loading and Validation
# -------------------------------
def load_and_validate_csv_dataset(csv_file_path="data/interactions.csv", 
                                 user_col="user_id", 
                                 product_col="product_id", 
                                 rating_col="rating", 
                                 timestamp_col=None):
    """
    Charge et valide un dataset CSV d'interactions utilisateur-produit
    
    Format CSV attendu:
    - user_id: Identifiant utilisateur (entier)
    - product_id: Identifiant produit (entier) 
    - rating: Note donnée (1-5 ou similaire)
    - timestamp: Horodatage au format YYYY-MM-DD HH:MM:SS ou similaire
    """
    import os
    
    print(f"\n� Chargement du dataset CSV: {csv_file_path}")
    
    # Vérifier si le fichier existe
    if not os.path.exists(csv_file_path):
        print(f"❌ Fichier non trouvé: {csv_file_path}")
        print("\n� Génération d'un dataset d'exemple...")
        
        # Créer un dataset d'exemple si le fichier n'existe pas
        create_sample_csv(csv_file_path)
        print(f"✅ Dataset d'exemple créé: {csv_file_path}")
    
    try:
        # Charger le CSV avec PySpark
        df = spark.read.option("header", "true")\
                      .option("inferSchema", "true")\
                      .csv(csv_file_path)
        
        print(f"📊 Dataset chargé: {df.count()} lignes")
        
        # Valider les colonnes requises
        required_columns = [user_col, product_col, rating_col]
        if timestamp_col:
            required_columns.append(timestamp_col)
        
        available_columns = df.columns
        
        print(f"📋 Colonnes disponibles: {available_columns}")
        print(f"📋 Colonnes requises: {required_columns}")
        
        missing_columns = [col for col in required_columns if col not in available_columns]
        if missing_columns:
            raise ValueError(f"Colonnes manquantes: {missing_columns}")
        
        # Renommer seulement si nécessaire
        if user_col != "user_id":
            df = df.withColumnRenamed(user_col, "user_id")
        if product_col != "product_id":
            df = df.withColumnRenamed(product_col, "product_id") 
        if rating_col != "rating":
            df = df.withColumnRenamed(rating_col, "rating")
        
        # Traitement spécialisé pour format Amazon APRÈS le renommage
        if EXPLODE_MULTI_USERS:
            df = explode_amazon_format(df)

        
        if timestamp_col and timestamp_col != "timestamp":
            df = df.withColumnRenamed(timestamp_col, "timestamp")
        else:
            # Générer des timestamps synthétiques si pas de colonne timestamp
            print("⚠️ Pas de colonne timestamp - génération de timestamps synthétiques...")
            from pyspark.sql.functions import row_number, rand
            from pyspark.sql.window import Window
            from datetime import datetime, timedelta
            
            # Créer une fenêtre pour numéroter les lignes
            window = Window.orderBy(rand())
            df = df.withColumn("row_num", row_number().over(window))
            
            # Base date (il y a 30 jours)
            base_timestamp = datetime.now() - timedelta(days=30)
            base_timestamp_str = base_timestamp.strftime('%Y-%m-%d %H:%M:%S')
            
            # Générer des timestamps en ajoutant des minutes basées sur le numéro de ligne
            base_timestamp_unix = F.unix_timestamp(F.lit(base_timestamp_str))
            df = df.withColumn("timestamp", 
                             F.from_unixtime(base_timestamp_unix + F.col("row_num") * 300))  # 300 sec = 5 min
            df = df.drop("row_num")
            
            # Convertir en timestamp
            df = df.withColumn("timestamp", F.col("timestamp").cast(TimestampType()))
        
        # Debug avant sélection
        print(f"🔍 Colonnes disponibles avant sélection: {df.columns}")
        sample_before_select = df.select("user_id", "product_id", "rating").limit(3).collect()
        print(f"🔍 Échantillon avant sélection:")
        for i, row in enumerate(sample_before_select):
            print(f"   Ligne {i}: user_id={row.user_id}, product_id={row.product_id}, rating={row.rating}")
        
        # Sélectionner seulement les colonnes nécessaires
        df = df.select("user_id", "product_id", "rating", "timestamp")
        
        # Debug après sélection
        sample_after_select = df.limit(3).collect()
        print(f"🔍 Échantillon après sélection:")
        for i, row in enumerate(sample_after_select):
            print(f"   Ligne {i}: user_id={row.user_id}, product_id={row.product_id}, rating={row.rating}")
        
        # Nettoyer et valider les données
        df = clean_and_validate_data(df)
        
        return df
        
    except Exception as e:
        print(f"❌ Erreur lors du chargement: {e}")
        raise

def explode_amazon_format(df):
    """
    Traite le format Amazon spécialisé où chaque ligne peut contenir plusieurs utilisateurs
    """
    print("🔧 Traitement du format Amazon multi-utilisateurs...")
    
    try:
        # Les colonnes user_id contiennent potentiellement plusieurs IDs séparés par des virgules
        from pyspark.sql.functions import split, explode, size, regexp_replace, trim
        
        initial_count = df.count()
        
        # Nettoyer et exploser la colonne user_id si elle contient plusieurs utilisateurs
        # D'abord, vérifier s'il y a des virgules dans user_id
        sample_user_ids = df.select("user_id").limit(10).collect()
        has_multi_users = any(',' in str(row.user_id) if row.user_id else False for row in sample_user_ids)
        
        if has_multi_users:
            print("   📊 Détection de multi-utilisateurs - explosion en cours...")
            
            # Debug: voir quelques exemples avant nettoyage
            sample_before = df.select("user_id").limit(3).collect()
            print(f"   🔍 Échantillon user_id avant nettoyage: {[row.user_id for row in sample_before]}")
            
            # Pas de nettoyage - utiliser directement la colonne
            df_debug = df.withColumn("user_id_array", split(F.col("user_id"), ","))
            sample_after_split = df_debug.select("user_id", "user_id_array").limit(2).collect()
            print(f"   🔍 Après split:")
            for row in sample_after_split:
                print(f"      Original: {row.user_id}")
                print(f"      Array: {row.user_id_array}")
            
            # Séparer par virgules directement sans nettoyage regex
            
            # Séparer par virgules et exploser
            df = df.withColumn("user_id_array", split(F.col("user_id"), ","))
            df = df.withColumn("user_id_exploded", explode(F.col("user_id_array")))
            
            # Debug après explosion
            sample_exploded = df.select("user_id_exploded").limit(5).collect()
            print(f"   🔍 Échantillon après explosion: {[row.user_id_exploded for row in sample_exploded]}")
            
            # Remplacer la colonne user_id par la version explosée
            df = df.drop("user_id").withColumnRenamed("user_id_exploded", "user_id")
            
            # Nettoyer les espaces
            df = df.withColumn("user_id", trim(F.col("user_id")))
            
            # Supprimer les lignes avec user_id vides
            df = df.filter(F.col("user_id") != "")
            df = df.filter(F.col("user_id").isNotNull())
            
            # Nettoyer les colonnes temporaires
            df = df.drop("user_id_array")
            
            exploded_count = df.count()
            print(f"   ✅ Explosion terminée: {initial_count} → {exploded_count} interactions")
        else:
            print("   📊 Format standard détecté - pas d'explosion nécessaire")
        
        return df
        
    except Exception as e:
        print(f"   ⚠️ Erreur lors de l'explosion: {e}")
        print("   🔄 Retour au format original...")
        return df

def clean_and_validate_data(df):
    """
    Nettoie et valide les données chargées
    """
    print("\n🧹 Nettoyage et validation des données...")
    
    initial_count = df.count()
    
    # Supprimer les lignes avec des valeurs nulles
    df = df.dropna()
    after_null_removal = df.count()
    
    if initial_count - after_null_removal > 0:
        print(f"⚠️ {initial_count - after_null_removal} lignes avec valeurs nulles supprimées")
    
    # Convertir les types de données
    try:
        # Pour Amazon: garder user_id et product_id comme strings (ils sont alphanumériques)
        # Essayer d'abord la conversion integer, si ça échoue garder string
        user_sample = df.select("user_id").first()
        product_sample = df.select("product_id").first()
        
        print(f"🔍 Échantillon user_id pour typage: {user_sample.user_id}")
        print(f"🔍 Échantillon product_id pour typage: {product_sample.product_id}")
        
        # Tester si les IDs peuvent être convertis en entier
        try:
            int(user_sample.user_id)
            df = df.withColumn("user_id", F.col("user_id").cast("integer"))
            print("✅ user_id converti en integer")
        except (ValueError, TypeError):
            df = df.withColumn("user_id", F.col("user_id").cast("string"))
            print("✅ user_id gardé comme string (alphanumerique)")
            
        try:
            int(product_sample.product_id) 
            df = df.withColumn("product_id", F.col("product_id").cast("integer"))
            print("✅ product_id converti en integer")
        except (ValueError, TypeError):
            df = df.withColumn("product_id", F.col("product_id").cast("string"))
            print("✅ product_id gardé comme string (alphanumerique)")
            
        df = df.withColumn("rating", F.col("rating").cast("double"))
        
        # Essayer de parser le timestamp avec différents formats
        timestamp_formats = [
            "yyyy-MM-dd HH:mm:ss",
            "yyyy-MM-dd HH:mm:ss.SSS",
            "MM/dd/yyyy HH:mm:ss",
            "dd/MM/yyyy HH:mm:ss",
            "yyyy-MM-dd"
        ]
        
        timestamp_parsed = False
        for fmt in timestamp_formats:
            try:
                df_temp = df.withColumn("timestamp", F.to_timestamp(F.col("timestamp"), fmt))
                # Vérifier si le parsing a fonctionné
                null_timestamps = df_temp.filter(F.col("timestamp").isNull()).count()
                if null_timestamps == 0:
                    df = df_temp
                    timestamp_parsed = True
                    print(f"✅ Timestamps parsés avec le format: {fmt}")
                    break
            except:
                continue
        
        if not timestamp_parsed:
            # Dernier recours: essayer le casting direct
            df = df.withColumn("timestamp", F.col("timestamp").cast(TimestampType()))
            
    except Exception as e:
        print(f"⚠️ Erreur de conversion de type: {e}")
    
    # Debug: vérifier quelques exemples avant filtrage
    print("🔍 Exemples de données avant filtrage:")
    df.select("user_id", "product_id", "rating", "timestamp").show(5, truncate=False)
    
    # Filtrer les valeurs aberrantes avec les paramètres configurés
    if REMOVE_INVALID_RATINGS:
        # Supprimer d'abord les ratings non-numériques
        before_rating_filter = df.count()
        df = df.filter(F.col("rating").isNotNull() & (F.col("rating").cast("double").isNotNull()))
        after_rating_filter = df.count()
        print(f"📊 Filtrage ratings: {before_rating_filter} → {after_rating_filter}")
    
    # Appliquer les filtres un par un pour identifier le problème
    df_filtered = df.filter(F.col("user_id").isNotNull() & (F.col("user_id") != ""))
    print(f"📊 Après filtrage user_id: {df_filtered.count()}")
    
    df_filtered = df_filtered.filter(F.col("product_id").isNotNull() & (F.col("product_id") != ""))
    print(f"📊 Après filtrage product_id: {df_filtered.count()}")
    
    df_filtered = df_filtered.filter((F.col("rating") >= RATING_FILTER_MIN) & (F.col("rating") <= RATING_FILTER_MAX))
    print(f"📊 Après filtrage rating range: {df_filtered.count()}")
    
    df = df_filtered.filter(F.col("timestamp").isNotNull())
    print(f"📊 Après filtrage timestamp: {df.count()}")
    
    # Appliquer l'échantillonnage si configuré
    if SAMPLE_SIZE is not None and df.count() > 0:
        current_count = df.count()
        if current_count > SAMPLE_SIZE:
            fraction = min(1.0, SAMPLE_SIZE / current_count)
            df = df.sample(fraction=fraction, seed=42).limit(SAMPLE_SIZE)
            print(f"📊 Échantillonnage appliqué: {current_count} → {SAMPLE_SIZE} lignes")
        else:
            print(f"📊 Dataset plus petit que l'échantillon: {current_count} lignes conservées")
    
    final_count = df.count()
    
    if after_null_removal - final_count > 0:
        print(f"⚠️ {after_null_removal - final_count} lignes avec valeurs aberrantes supprimées")
    
    print(f"✅ Dataset nettoyé: {final_count} interactions valides")
    
    # Filtrage avancé basé sur le nombre d'interactions
    if MIN_USER_INTERACTIONS > 1 or MIN_PRODUCT_INTERACTIONS > 1:
        print(f"\n🔧 Application des filtres avancés...")
        
        # Compter les interactions par utilisateur et produit
        user_counts = df.groupBy("user_id").count().withColumnRenamed("count", "user_interaction_count")
        product_counts = df.groupBy("product_id").count().withColumnRenamed("count", "product_interaction_count")
        
        # Appliquer les filtres
        if MIN_USER_INTERACTIONS > 1:
            valid_users = user_counts.filter(F.col("user_interaction_count") >= MIN_USER_INTERACTIONS)
            df = df.join(valid_users.select("user_id"), "user_id", "inner")
            print(f"   👥 Filtrage utilisateurs: min {MIN_USER_INTERACTIONS} interactions")
        
        if MIN_PRODUCT_INTERACTIONS > 1:
            valid_products = product_counts.filter(F.col("product_interaction_count") >= MIN_PRODUCT_INTERACTIONS)
            df = df.join(valid_products.select("product_id"), "product_id", "inner")
            print(f"   📦 Filtrage produits: min {MIN_PRODUCT_INTERACTIONS} interactions")
        
        final_count_filtered = df.count()
        print(f"   ✅ Dataset après filtrage: {final_count_filtered} interactions")
    
    # Afficher les statistiques du dataset final
    print("\n📊 Statistiques du dataset final:")
    print(f"👥 Utilisateurs uniques: {df.select('user_id').distinct().count()}")
    print(f"📦 Produits uniques: {df.select('product_id').distinct().count()}")
    
    # Distribution des ratings
    print("\n📊 Distribution des ratings:")
    df.groupBy("rating").count().orderBy("rating").show()
    
    # Période temporelle
    time_stats = df.select(F.min("timestamp").alias("debut"),
                          F.max("timestamp").alias("fin")).collect()[0]
    print(f"\n📅 Période: {time_stats['debut']} à {time_stats['fin']}")
    
    return df

def create_sample_csv(file_path):
    """
    Crée un fichier CSV d'exemple si aucun n'est fourni
    """
    import os
    import pandas as pd
    from datetime import datetime, timedelta
    import random
    
    # Créer le dossier si nécessaire
    os.makedirs(os.path.dirname(file_path) if os.path.dirname(file_path) else '.', exist_ok=True)
    
    # Générer des données d'exemple
    num_users = 100
    num_products = 50
    num_interactions = 3000
    
    interactions = []
    base_date = datetime(2025, 8, 1)
    
    for i in range(num_interactions):
        user_id = random.randint(1, num_users)
        product_id = random.randint(1, num_products)
        rating = random.choices([1, 2, 3, 4, 5], weights=[0.05, 0.1, 0.15, 0.35, 0.35])[0]
        timestamp = base_date + timedelta(
            days=random.randint(0, 30),
            hours=random.randint(8, 23),
            minutes=random.randint(0, 59),
            seconds=random.randint(0, 59)
        )
        
        interactions.append({
            'user_id': user_id,
            'product_id': product_id, 
            'rating': rating,
            'timestamp': timestamp.strftime('%Y-%m-%d %H:%M:%S')
        })
    
    # Sauvegarder en CSV
    df_sample = pd.DataFrame(interactions)
    df_sample.to_csv(file_path, index=False)
    
    print(f"📝 Fichier d'exemple créé avec {len(interactions)} interactions")

# Charger le dataset
print("\n� Chargement du dataset CSV...")

# Vous pouvez modifier ces paramètres selon votre fichier CSV
CSV_FILE_PATH = "data/amazon.csv"        # ✅ Déjà fait !USER_COLUMN = "user_id"                  # Nom de la colonne utilisateur dans votre CSV
USER_COLUMN = "user_id"                  # Nom de la colonne utilisateur dans votre CSV
PRODUCT_COLUMN = "product_id"            # Nom de la colonne produit dans votre CSV
RATING_COLUMN = "rating"                 # Nom de la colonne rating dans votre CSV
TIMESTAMP_COLUMN = None                  # Pas de timestamp - génération automatique

df = load_and_validate_csv_dataset(
    csv_file_path=CSV_FILE_PATH,
    user_col=USER_COLUMN,
    product_col=PRODUCT_COLUMN, 
    rating_col=RATING_COLUMN,
    timestamp_col=TIMESTAMP_COLUMN
)

print("\n📋 Aperçu des données (premiers 20):")
df.orderBy("timestamp").show(20, truncate=False)

# -------------------------------
# 3. Temporal Aggregates Implementation
# -------------------------------
def compute_temporal_features(df):
    """
    Calcule les agrégations temporelles : interactions dans les 7 et 30 derniers jours
    """
    print("\n⏰ Computing Temporal Aggregates...")
    
    # Obtenir la date de référence (date maximale dans le dataset)
    reference_date = df.select(F.max("timestamp")).collect()[0][0]
    print(f"Date de référence: {reference_date}")
    
    # Calculer les dates limites
    date_7_days_ago = reference_date - timedelta(days=7)
    date_30_days_ago = reference_date - timedelta(days=30)
    
    print(f"Période 7 jours: depuis {date_7_days_ago}")
    print(f"Période 30 jours: depuis {date_30_days_ago}")
    
    # Compter les interactions par utilisateur dans les 7 derniers jours
    interactions_7d = df.filter(F.col("timestamp") >= F.lit(date_7_days_ago)) \
                        .groupBy("user_id") \
                        .agg(F.count("*").alias("user_interactions_last_7d"))
    
    # Compter les interactions par utilisateur dans les 30 derniers jours
    interactions_30d = df.filter(F.col("timestamp") >= F.lit(date_30_days_ago)) \
                         .groupBy("user_id") \
                         .agg(F.count("*").alias("user_interactions_last_30d"))
    
    # Compter les interactions par produit dans les 7 derniers jours
    product_interactions_7d = df.filter(F.col("timestamp") >= F.lit(date_7_days_ago)) \
                                .groupBy("product_id") \
                                .agg(F.count("*").alias("product_interactions_last_7d"))
    
    # Compter les interactions par produit dans les 30 derniers jours
    product_interactions_30d = df.filter(F.col("timestamp") >= F.lit(date_30_days_ago)) \
                                 .groupBy("product_id") \
                                 .agg(F.count("*").alias("product_interactions_last_30d"))
    
    # Joindre toutes les features temporelles au dataframe original
    temporal_df = df.join(interactions_7d, "user_id", "left") \
                    .join(interactions_30d, "user_id", "left") \
                    .join(product_interactions_7d, "product_id", "left") \
                    .join(product_interactions_30d, "product_id", "left")
    
    # Remplacer les valeurs nulles par 0
    temporal_df = temporal_df.fillna(0, subset=[
        "user_interactions_last_7d", "user_interactions_last_30d",
        "product_interactions_last_7d", "product_interactions_last_30d"
    ])
    
    print("✅ Features temporelles calculées!")
    return temporal_df

# -------------------------------
# 4. Recency Scores Implementation
# -------------------------------
def compute_recency_scores(df, decay_factor=0.1):
    """
    Calcule les scores de récence : jours depuis dernière interaction et scores de décroissance
    """
    print("\n📅 Computing Recency Scores...")
    
    # Obtenir le timestamp de référence
    reference_timestamp = df.select(F.max("timestamp")).collect()[0][0]
    print(f"Timestamp de référence: {reference_timestamp}")
    
    # Calculer les jours depuis chaque interaction
    recency_df = df.withColumn("days_since_interaction", 
                              F.datediff(F.lit(reference_timestamp), F.col("timestamp")))
    
    # Calculer le score de décroissance exponentielle
    recency_df = recency_df.withColumn("decay_score", 
                                      F.exp(-decay_factor * F.col("days_since_interaction")))
    
    # Calculer les jours depuis la dernière interaction par utilisateur
    user_window = Window.partitionBy("user_id").orderBy(F.desc("timestamp"))
    last_user_interaction = df.withColumn("rank", F.row_number().over(user_window)) \
                             .filter(F.col("rank") == 1) \
                             .select("user_id", F.col("timestamp").alias("last_user_timestamp"))
    
    # Joindre et calculer jours depuis dernière interaction utilisateur
    recency_df = recency_df.join(last_user_interaction, "user_id", "left")
    recency_df = recency_df.withColumn("days_since_last_user_interaction", 
                                      F.datediff(F.lit(reference_timestamp), F.col("last_user_timestamp")))
    
    # Calculer les jours depuis la dernière interaction par paire utilisateur-produit
    user_product_window = Window.partitionBy("user_id", "product_id").orderBy(F.desc("timestamp"))
    last_user_product = df.withColumn("rank", F.row_number().over(user_product_window)) \
                         .filter(F.col("rank") == 1) \
                         .select("user_id", "product_id", F.col("timestamp").alias("last_user_product_timestamp"))
    
    recency_df = recency_df.join(last_user_product, ["user_id", "product_id"], "left")
    recency_df = recency_df.withColumn("days_since_last_user_product_interaction", 
                                      F.datediff(F.lit(reference_timestamp), F.col("last_user_product_timestamp")))
    
    # Nettoyer les colonnes temporaires
    recency_df = recency_df.drop("last_user_timestamp", "last_user_product_timestamp")
    
    print("✅ Scores de récence calculés!")
    return recency_df

# -------------------------------
# 5. Rolling Features Implementation
# -------------------------------
def compute_rolling_features(df):
    """
    Calcule les moyennes mobiles des ratings par utilisateur
    """
    print("\n📊 Computing Rolling Features...")
    
    # Définir la fenêtre pour chaque utilisateur ordonnée par timestamp
    user_window = Window.partitionBy("user_id").orderBy("timestamp")
    
    rolling_df = df
    
    # Moyenne mobile sur 3 périodes
    rolling_window_3 = user_window.rowsBetween(-2, 0)
    rolling_df = rolling_df.withColumn("rating_ma_3", F.avg("rating").over(rolling_window_3))
    
    # Moyenne mobile sur 5 périodes
    rolling_window_5 = user_window.rowsBetween(-4, 0)
    rolling_df = rolling_df.withColumn("rating_ma_5", F.avg("rating").over(rolling_window_5))
    
    # Moyenne cumulative par utilisateur
    cumulative_window = user_window.rowsBetween(Window.unboundedPreceding, 0)
    rolling_df = rolling_df.withColumn("user_cumulative_avg_rating", 
                                      F.avg("rating").over(cumulative_window))
    rolling_df = rolling_df.withColumn("user_cumulative_count", 
                                      F.count("rating").over(cumulative_window))
    
    # Écart par rapport à la moyenne utilisateur
    rolling_df = rolling_df.withColumn("rating_vs_user_avg", 
                                      F.col("rating") - F.col("user_cumulative_avg_rating"))
    
    # Rang chronologique de l'interaction pour l'utilisateur
    rolling_df = rolling_df.withColumn("user_interaction_sequence", 
                                      F.row_number().over(user_window))
    
    print("✅ Features de moyenne mobile calculées!")
    return rolling_df

# -------------------------------
# 6. Sessionization Implementation
# -------------------------------
def compute_sessions(df, inactivity_threshold_minutes=30):
    """
    Assigne des IDs de session basés sur le seuil d'inactivité de 30 minutes
    """
    print(f"\n🔗 Computing Sessions (seuil: {inactivity_threshold_minutes} minutes)...")
    
    # Définir la fenêtre pour chaque utilisateur ordonnée par timestamp
    user_window = Window.partitionBy("user_id").orderBy("timestamp")
    
    # Obtenir le timestamp précédent pour chaque utilisateur
    session_df = df.withColumn("prev_timestamp", F.lag("timestamp").over(user_window))
    
    # Calculer les minutes depuis l'interaction précédente
    session_df = session_df.withColumn("minutes_since_prev", 
                                      (F.unix_timestamp("timestamp") - 
                                       F.unix_timestamp("prev_timestamp")) / 60.0)
    
    # Marquer les ruptures de session (> 30 minutes ou première interaction)
    session_df = session_df.withColumn("is_session_break", 
                                      (F.col("minutes_since_prev") > inactivity_threshold_minutes) | 
                                      F.col("prev_timestamp").isNull())
    
    # Créer les IDs de session par somme cumulative des ruptures
    session_df = session_df.withColumn("session_break_count", 
                                      F.sum(F.when(F.col("is_session_break"), 1).otherwise(0)).over(user_window))
    
    # Générer l'ID de session
    session_df = session_df.withColumn("session_id", 
                                      F.concat(F.col("user_id"), F.lit("_"), F.col("session_break_count")))
    
    # Ajouter le numéro de séquence dans la session
    session_window = Window.partitionBy("session_id").orderBy("timestamp")
    session_df = session_df.withColumn("within_session_sequence", 
                                      F.row_number().over(session_window))
    
    # Ajouter des statistiques de session
    session_stats_window = Window.partitionBy("session_id")
    session_df = session_df.withColumn("session_interaction_count", 
                                      F.count("*").over(session_stats_window))
    session_df = session_df.withColumn("session_avg_rating", 
                                      F.avg("rating").over(session_stats_window))
    session_df = session_df.withColumn("session_duration_minutes", 
                                      (F.unix_timestamp(F.max("timestamp").over(session_stats_window)) - 
                                       F.unix_timestamp(F.min("timestamp").over(session_stats_window))) / 60.0)
    
    # Nettoyer les colonnes temporaires
    session_df = session_df.drop("prev_timestamp", "session_break_count")
    
    print("✅ Sessions calculées!")
    return session_df

# -------------------------------
# 7. Sequential Features Implementation
# -------------------------------
def compute_sequential_features(df):
    """
    Ajoute les features séquentielles : rangs et écarts temporels
    """
    print("\n🔢 Computing Sequential Features...")
    
    # Fenêtres pour le ranking
    user_window = Window.partitionBy("user_id").orderBy("timestamp")
    user_product_window = Window.partitionBy("user_id", "product_id").orderBy("timestamp")
    
    sequential_df = df
    
    # Rang des interactions par utilisateur (ordre chronologique)
    sequential_df = sequential_df.withColumn("user_interaction_rank", 
                                           F.row_number().over(user_window))
    
    # Rang des interactions par paire utilisateur-produit
    sequential_df = sequential_df.withColumn("user_product_interaction_rank", 
                                           F.row_number().over(user_product_window))
    
    # Écarts temporels entre interactions consécutives
    sequential_df = sequential_df.withColumn("prev_interaction_timestamp", 
                                           F.lag("timestamp").over(user_window))
    sequential_df = sequential_df.withColumn("time_gap_minutes", 
                                           (F.unix_timestamp("timestamp") - 
                                            F.unix_timestamp("prev_interaction_timestamp")) / 60.0)
    
    # Écarts temporels pour les paires utilisateur-produit
    sequential_df = sequential_df.withColumn("prev_user_product_timestamp", 
                                           F.lag("timestamp").over(user_product_window))
    sequential_df = sequential_df.withColumn("user_product_time_gap_minutes", 
                                           (F.unix_timestamp("timestamp") - 
                                            F.unix_timestamp("prev_user_product_timestamp")) / 60.0)
    
    # Features comportementales
    sequential_df = sequential_df.withColumn("is_first_user_product_interaction", 
                                           F.when(F.col("user_product_interaction_rank") == 1, 1).otherwise(0))
    sequential_df = sequential_df.withColumn("is_return_to_product", 
                                           F.when(F.col("user_product_interaction_rank") > 1, 1).otherwise(0))
    
    # Nettoyer les colonnes temporaires
    sequential_df = sequential_df.drop("prev_interaction_timestamp", "prev_user_product_timestamp")
    
    print("✅ Features séquentielles calculées!")
    return sequential_df

# -------------------------------
# 8. Pipeline Assembly and Execution
# -------------------------------
def run_complete_pipeline():
    """
    Exécute le pipeline complet de feature engineering
    """
    print("\n" + "="*80)
    print("🔥 PIPELINE DE FEATURE ENGINEERING TEMPOREL")
    print("="*80)
    
    # Étape 1: Features temporelles
    df_temp = compute_temporal_features(df)
    
    # Étape 2: Scores de récence
    df_rec = compute_recency_scores(df_temp)
    
    # Étape 3: Features de moyenne mobile
    df_roll = compute_rolling_features(df_rec)
    
    # Étape 4: Sessionisation
    df_session = compute_sessions(df_roll)
    
    # Étape 5: Features séquentielles
    df_final = compute_sequential_features(df_session)
    
    return df_final

# -------------------------------
# 9. Analysis and Display Functions
# -------------------------------
def analyze_results(df_final):
    """
    Analyse et affiche les résultats du feature engineering
    """
    print("\n" + "="*80)
    print("📊 ANALYSE DES RÉSULTATS")
    print("="*80)
    
    print(f"\n📈 Dataset final: {df_final.count()} lignes, {len(df_final.columns)} colonnes")
    
    print("\n🏗️ Schéma du dataset final:")
    df_final.printSchema()
    
    # Colonnes clés à afficher
    key_columns = [
        "user_id", "product_id", "rating", "timestamp",
        "user_interactions_last_7d", "user_interactions_last_30d",
        "days_since_interaction", "decay_score",
        "rating_ma_3", "rating_ma_5", "rating_vs_user_avg",
        "session_id", "within_session_sequence", "session_interaction_count",
        "user_interaction_rank", "time_gap_minutes", "is_first_user_product_interaction"
    ]
    
    print(f"\n📋 Échantillon des features principales:")
    df_final.select(*key_columns).show(truncate=False)
    
    # Analyse des sessions
    print("\n🔗 Analyse des sessions:")
    session_stats = df_final.groupBy("session_id").agg(
        F.count("*").alias("interactions_in_session"),
        F.min("timestamp").alias("session_start"),
        F.max("timestamp").alias("session_end"),
        F.avg("rating").alias("avg_session_rating"),
        F.first("session_duration_minutes").alias("session_duration_min")
    ).orderBy("session_id")
    
    session_stats.show(truncate=False)
    
    # Distribution des features
    print("\n📊 Distribution des features temporelles:")
    df_final.select("user_interactions_last_7d", "user_interactions_last_30d", 
                   "days_since_interaction", "decay_score").describe().show()
    
    print("\n📊 Distribution des features de sessions:")
    df_final.select("session_interaction_count", "session_duration_minutes", 
                   "time_gap_minutes").describe().show()
    
    return df_final

# -------------------------------
# 10. Main Execution
# -------------------------------
if __name__ == "__main__":
    try:
        # Exécuter le pipeline complet
        print("\n🚀 Démarrage du pipeline...")
        df_final = run_complete_pipeline()
        
        # Analyser les résultats
        df_final_cached = analyze_results(df_final)
        df_final_cached.cache()  # Cache pour performance
        
        print("\n✅ Pipeline terminé avec succès!")
        print(f"🎯 Dataset prêt pour l'entraînement ML avec {df_final.count()} échantillons")
        
        # Sauvegarde du dataset final
        print("\n💾 Sauvegarde du dataset final...")
        
        # Créer les dossiers si ils n'existent pas
        import os
        os.makedirs("output", exist_ok=True)
        
        try:
            # Sauvegarder le dataset complet en Parquet (format optimisé)
            print("� Sauvegarde Parquet...")
            df_final.write.mode("overwrite").parquet("output/ml_ready_dataset.parquet")
            print("✅ Dataset Parquet sauvegardé: output/ml_ready_dataset.parquet")
            
            # Sauvegarder un échantillon en CSV (pour faciliter l'inspection)
            print("📄 Sauvegarde CSV échantillon...")
            df_final.limit(100).coalesce(1).write.mode("overwrite")\
                .option("header", "true")\
                .csv("output/ml_ready_dataset_sample")
            print("✅ Dataset CSV échantillon sauvegardé: output/ml_ready_dataset_sample")
            
            # Sauvegarder aussi un résumé des statistiques
            print("📊 Génération du rapport de statistiques...")
            stats_df = df_final.describe()
            stats_df.coalesce(1).write.mode("overwrite")\
                .option("header", "true")\
                .csv("output/dataset_statistics")
            print("✅ Statistiques sauvegardées: output/dataset_statistics")
            
            # Afficher l'emplacement des fichiers générés
            print(f"\n📁 Fichiers générés dans le dossier: {os.path.abspath('output')}")
            
            # Lister les fichiers créés
            if os.path.exists("output"):
                print("📋 Contenu du dossier output:")
                for root, dirs, files in os.walk("output"):
                    for file in files:
                        filepath = os.path.join(root, file)
                        size = os.path.getsize(filepath)
                        print(f"  📄 {filepath} ({size} bytes)")
            
        except Exception as e:
            print(f"⚠️ Erreur lors de la sauvegarde: {e}")
            print("💡 Tentative de sauvegarde alternative...")
            
            # Sauvegarde alternative si la première échoue
            try:
                df_final.toPandas().to_csv("ml_ready_dataset_backup.csv", index=False)
                print("✅ Sauvegarde de secours CSV réussie: ml_ready_dataset_backup.csv")
            except Exception as e2:
                print(f"❌ Sauvegarde de secours échouée: {e2}")
        
        print("✅ Processus de sauvegarde terminé!")
        
    except Exception as e:
        print(f"❌ Erreur dans l'exécution du pipeline: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        # Arrêter la session Spark
        print("\n🛑 Arrêt de la session Spark...")
        spark.stop()
        print("✅ Session terminée!")
