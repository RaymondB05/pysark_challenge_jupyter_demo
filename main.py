from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import TimestampType
from datetime import datetime, timedelta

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
# 2. Extended sample interaction dataset
# -------------------------------
print("\n📊 Création du dataset d'exemple étendu...")

# Dataset plus riche pour mieux tester les fonctionnalités
data = [
    # User 1 - Multiple interactions over several days
    (1, 101, 5, "2025-09-10 10:22:00"),
    (1, 104, 3, "2025-09-10 10:25:00"),  # Same session (5 min later)
    (1, 102, 4, "2025-09-10 11:30:00"),  # New session (1h later)
    (1, 101, 5, "2025-09-11 08:47:00"),  # Next day
    (1, 103, 2, "2025-09-15 14:20:00"),  # 4 days later
    (1, 104, 4, "2025-09-17 16:45:00"),  # 2 days later
    
    # User 2 - Different pattern
    (2, 101, 4, "2025-09-11 09:10:00"),
    (2, 103, 5, "2025-09-12 19:33:00"),
    (2, 102, 3, "2025-09-12 19:40:00"),  # Same session
    (2, 104, 4, "2025-09-16 12:15:00"),
    
    # User 3 - Less active
    (3, 104, 2, "2025-09-13 21:15:00"),
    (3, 102, 3, "2025-09-18 10:30:00"),
    
    # User 4 - Very active in short period
    (4, 101, 5, "2025-09-14 08:00:00"),
    (4, 102, 4, "2025-09-14 08:15:00"),
    (4, 103, 3, "2025-09-14 08:20:00"),
    (4, 104, 5, "2025-09-14 09:00:00"),  # New session after 40 min
    (4, 105, 4, "2025-09-14 09:05:00"),
]

columns = ["user_id", "product_id", "rating", "timestamp"]
df = spark.createDataFrame(data, columns)
df = df.withColumn("timestamp", F.col("timestamp").cast(TimestampType()))

print(f"Dataset créé avec {df.count()} interactions")
print("\n📋 Aperçu des données:")
df.show(truncate=False)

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
        
        # Optionnel: sauvegarder le dataset
        print("\n💾 Sauvegarde du dataset final...")
        df_final.write.mode("overwrite").parquet("ml_ready_dataset")
        df_final.limit(50).write.mode("overwrite").option("header", "true").csv("ml_ready_dataset_sample")
        print("✅ Dataset sauvegardé!")
        
    except Exception as e:
        print(f"❌ Erreur dans l'exécution du pipeline: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        # Arrêter la session Spark
        print("\n🛑 Arrêt de la session Spark...")
        spark.stop()
        print("✅ Session terminée!")
