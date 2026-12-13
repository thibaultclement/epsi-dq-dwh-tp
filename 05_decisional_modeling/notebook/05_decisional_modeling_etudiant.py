# Databricks notebook source
# MAGIC %md
# MAGIC # TP 5 — Concevoir un schéma en étoile pour la BI
# MAGIC ### Spaceship Titanic · Modélisation décisionnelle · EPSI · Databricks Free Edition
# MAGIC
# MAGIC **Version étudiante · Durée cible : 60 minutes · TP guidé**
# MAGIC
# MAGIC **Question métier :** qui consomme quels services à bord du vaisseau, quand, où et pour quel montant ?
# MAGIC
# MAGIC **Objectifs**
# MAGIC 1. Identifier un **processus métier**, le **grain** et les axes d'analyse.
# MAGIC 2. Construire **trois dimensions** et **une table de faits** en Gold à partir des données existantes.
# MAGIC 3. Réutiliser la **dimension calendrier** créée au TP4.
# MAGIC 4. Répondre à **quatre questions métier en SQL** et contrôler les résultats.
# MAGIC
# MAGIC ```text
# MAGIC Silver TP3 : passengers_enriched -----> dim_passenger -----------------+
# MAGIC                                                                         |
# MAGIC Nouveau CSV -> Bronze -> Silver ------> dim_service -------------------+--> fact_service_usage --> SQL
# MAGIC                                       \-> dim_location ----------------+
# MAGIC Gold TP4 : dim_calendar_2025 -----------------------------------------+
# MAGIC ```
# MAGIC
# MAGIC **Important — données synthétiques :** le CSV supplémentaire répartit les montants cumulés
# MAGIC (`RoomService`, `FoodCourt`, `Spa`) en transactions fictives. Les dates, les lieux et
# MAGIC les transactions individuelles sont inventés ; les montants cumulés par passager et
# MAGIC par service ont été conservés. Il ne faut donc pas interpréter la saisonnalité et
# MAGIC les comparaisons entre lieux comme des observations réelles.
# MAGIC
# MAGIC **Continuité :** les tables Delta des TP3 et TP4 sont réutilisées directement.
# MAGIC **Ne relancez aucun autre TP** et ne supprimez aucune table existante.
# MAGIC
# MAGIC **Mode de travail :** exécutez les cellules techniques fournies, puis réalisez les
# MAGIC questions et les petites modifications SQL indiquées. Les cellules de correction
# MAGIC enseignant ne figurent pas dans cette version.
# COMMAND ----------
# MAGIC %md
# MAGIC ## 0. Préparation — 5 min
# MAGIC
# MAGIC Dans **Workspace**, importez ce notebook. Dans **Catalog Explorer**, déposez
# MAGIC `spaceship_service_transactions.csv` dans le volume `spaceship.landing.sources`
# MAGIC (ou `workspace.landing.sources` selon votre catalogue).
# MAGIC
# MAGIC **Prérequis déjà créés :**
# MAGIC - `silver.passengers_enriched` du TP3 (passagers nettoyés et enrichis) ;
# MAGIC - `gold.dim_calendar_2025` du TP4 (dimension calendrier).
# MAGIC
# MAGIC Exécutez la cellule suivante. Si une table est absente, prévenez l'enseignant :
# MAGIC il ne faut pas relancer ici les TP précédents.
# COMMAND ----------
from pyspark.sql import functions as F

CATALOGUE = "spaceship"  # remplacer par "workspace" si nécessaire

PASSENGERS = f"{CATALOGUE}.silver.passengers_enriched"
CALENDAR = f"{CATALOGUE}.gold.dim_calendar_2025"
BRONZE = f"{CATALOGUE}.bronze.service_transactions"
SILVER = f"{CATALOGUE}.silver.service_transactions"
DIM_PASSENGER = f"{CATALOGUE}.gold.dim_passenger"
DIM_SERVICE = f"{CATALOGUE}.gold.dim_service"
DIM_LOCATION = f"{CATALOGUE}.gold.dim_location"
FACT = f"{CATALOGUE}.gold.fact_service_usage"

VOLUME = f"/Volumes/{CATALOGUE}/landing/sources"
FICHIER = "spaceship_service_transactions.csv"
CHEMIN_CSV = f"{VOLUME}/{FICHIER}"

for table in (PASSENGERS, CALENDAR):
    if not spark.catalog.tableExists(table):
        raise ValueError(f"Prérequis absent : {table}. Consultez le TP3 / TP4.")

assert spark.table(PASSENGERS).count() == 4000, "Nombre de passagers inattendu"
assert spark.table(PASSENGERS).select("PassengerId").distinct().count() == 4000
assert spark.table(CALENDAR).count() == 365, "Calendrier 2025 incomplet"

if FICHIER not in {f.name for f in dbutils.fs.ls(VOLUME)}:
    raise FileNotFoundError(f"Importez le CSV dans {VOLUME} : {FICHIER}")

print("Prérequis vérifiés. Nouveau fichier trouvé :", CHEMIN_CSV)
# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Charger la nouvelle source — 8 min
# MAGIC
# MAGIC ### 1A. Bronze : conserver les valeurs reçues
# MAGIC
# MAGIC Exécutez le code fourni : il charge le CSV **sans inférence des types métier**.
# MAGIC La table Bronze est conservée si elle existe déjà, de manière à ne pas
# MAGIC écraser la source lors d'une réexécution.
# MAGIC
# MAGIC **À observer :** quel est le type de `transaction_date` et de `amount` en Bronze ?
# COMMAND ----------
COLONNES = [
    "transaction_id", "PassengerId", "transaction_date", "service_code",
    "service_name", "service_family", "location_code", "location_name",
    "location_deck", "location_zone", "amount",
]

if not spark.catalog.tableExists(BRONZE):
    raw = (spark.read.option("header", True).option("inferSchema", False)
           .csv(CHEMIN_CSV))
    assert raw.columns == COLONNES, "En-têtes CSV inattendus"
    (raw.withColumn("_source_file", F.lit(FICHIER))
        .withColumn("_ingested_at", F.current_timestamp())
        .write.format("delta").mode("ignore").saveAsTable(BRONZE))
    print("Bronze créée :", BRONZE)
else:
    print("Bronze existante conservée :", BRONZE)

# Examiner les types d’origine dans Bronze.
display(spark.table(BRONZE).limit(5))
spark.table(BRONZE).printSchema()
# COMMAND ----------
# MAGIC %md
# MAGIC ### 1B. Silver : typer et contrôler les données
# MAGIC
# MAGIC Le code fourni transforme les types métier (`DATE`, `DECIMAL`), vérifie
# MAGIC l'unicité des transactions, la validité des montants et des dates, la
# MAGIC cohérence des descriptions, puis l'existence des passagers référencés.
# MAGIC
# MAGIC **À observer :** pourquoi un montant monétaire est-il stocké en `DECIMAL(14,2)`
# MAGIC plutôt qu'en `STRING` ? Pourquoi effectue-t-on les contrôles **avant** de
# MAGIC publier la table Silver ?
# COMMAND ----------
# Typage des données métier et conservation des métadonnées d'origine.
transactions = (spark.table(BRONZE)
    .select(*COLONNES, "_source_file", "_ingested_at")
    .withColumn("transaction_date", F.to_date("transaction_date", "yyyy-MM-dd"))
    .withColumn("amount", F.col("amount").cast("decimal(14,2)")))

# Contrôles bloquants avant publication.
champs_obligatoires = ("transaction_id", "PassengerId", "transaction_date",
                      "service_code", "location_code", "amount")
condition_invalide = (F.col("amount") <= 0) | (F.year("transaction_date") != 2025)
for champ in champs_obligatoires:
    condition_invalide = condition_invalide | F.col(champ).isNull()
audit_source = transactions.agg(
    F.count("*").alias("lignes"),
    F.countDistinct("transaction_id").alias("ids_distincts"),
    F.sum(F.when(condition_invalide, 1).otherwise(0)).alias("lignes_invalides"),
).first()
assert audit_source["lignes"] == 9260, "Mauvais CSV de transactions"
assert audit_source["ids_distincts"] == 9260, "Identifiants de transactions non uniques"
assert audit_source["lignes_invalides"] == 0, "Lignes invalides (NULL/date/montant)"

# Un code de service / lieu doit correspondre à une description unique.
for code, descriptions in (
    ("service_code", ["service_name", "service_family"]),
    ("location_code", ["location_name", "location_deck", "location_zone"]),
):
    conflits = (transactions.select(code, *descriptions).distinct()
                .groupBy(code).count().filter("count > 1").count())
    assert conflits == 0, f"Descriptions incompatibles pour {code}"

assert transactions.select("PassengerId").distinct().join(
    spark.table(PASSENGERS).select("PassengerId"), "PassengerId", "left_anti"
).count() == 0, "Transaction rattachée à un passager inconnu"

(transactions.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(SILVER))

print("Silver publiée :", SILVER)
display(spark.table(SILVER).select(*COLONNES).limit(5))

# Comparer les types avec ceux de Bronze.
spark.table(SILVER).printSchema()
# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Définir le processus métier et le grain — 5 min
# MAGIC
# MAGIC Avant de créer des tables Gold, répondez à ces questions :
# MAGIC
# MAGIC **Question A — Quel processus métier étudie-t-on ?**
# MAGIC
# MAGIC Votre réponse : …
# MAGIC
# MAGIC **Question B — Que représente précisément une ligne de la future table de faits ?**
# MAGIC (Est-ce une ligne par passager, par service, par jour, ou autre chose ?)
# MAGIC
# MAGIC Votre réponse : …
# MAGIC
# MAGIC **Question C — Distinguez les mesures et les axes d'analyse.**
# MAGIC
# MAGIC | Besoin | Colonne(s) ou dimension(s) envisagée(s) |
# MAGIC |---|---|
# MAGIC | Qui ? | À compléter |
# MAGIC | Quoi ? | À compléter |
# MAGIC | Quand ? | À compléter |
# MAGIC | Où ? | À compléter |
# MAGIC | Combien ? | À compléter |
# MAGIC
# MAGIC **Indice :** inspectez `silver.service_transactions` et le contenu du cours sur le grain.
# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Construire les dimensions Gold — 10 min
# MAGIC
# MAGIC Les trois dimensions à construire sont : `dim_passenger`, `dim_service` et
# MAGIC `dim_location`. La quatrième dimension, `gold.dim_calendar_2025`,
# MAGIC existe déjà depuis le TP4 : **ne la recréez pas**.
# MAGIC
# MAGIC **Exercice 1 — Comprendre les dimensions**
# MAGIC
# MAGIC Après exécution du code fourni, repérez dans **chaque** dimension :
# MAGIC - la **clé substitut** (`*_key`) et la **clé métier** ;
# MAGIC - au moins **deux attributs descriptifs** ;
# MAGIC - la différence entre les attributs provenant des passagers et ceux provenant des transactions.
# MAGIC
# MAGIC **Question :** pourquoi `home_planet` et `is_vip` sont-ils des attributs de
# MAGIC `dim_passenger`, plutôt que deux dimensions séparées ?
# MAGIC
# MAGIC Votre réponse : …
# MAGIC
# MAGIC *Remarque :* `ROW_NUMBER()` sert ici à numéroter de petites dimensions
# MAGIC reconstruites entièrement à partir d'un jeu fixe. Ce n'est pas une stratégie
# MAGIC appropriée pour maintenir des clés substituts stables en production, notamment en SCD2.
# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {DIM_PASSENGER} USING DELTA AS
SELECT
    ROW_NUMBER() OVER (ORDER BY PassengerId) AS passenger_key,
    PassengerId AS passenger_id,
    HomePlanet AS home_planet,
    Destination AS destination,
    CAST(VIP AS BOOLEAN) AS is_vip,
    CAST(CryoSleep AS BOOLEAN) AS cryo_sleep,
    CAST(Age AS DOUBLE) AS age,
    gender,
    CAST(HomePlanet_imputed AS BOOLEAN) AS homeplanet_imputed,
    CAST(RoomService_missing AS BOOLEAN) AS roomservice_was_missing
FROM {PASSENGERS}
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {DIM_SERVICE} USING DELTA AS
SELECT
    ROW_NUMBER() OVER (ORDER BY service_code) AS service_key,
    service_code,
    service_name,
    service_family
FROM (
    SELECT DISTINCT service_code, service_name, service_family
    FROM {SILVER}
)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {DIM_LOCATION} USING DELTA AS
SELECT
    ROW_NUMBER() OVER (ORDER BY location_code) AS location_key,
    location_code,
    location_name,
    location_deck,
    location_zone
FROM (
    SELECT DISTINCT location_code, location_name, location_deck, location_zone
    FROM {SILVER}
)
""")

for table, attendu in ((DIM_PASSENGER, 4000), (DIM_SERVICE, 3), (DIM_LOCATION, 18)):
    obtenu = spark.table(table).count()
    assert obtenu == attendu, f"{table} : {obtenu} lignes au lieu de {attendu}"
    print(table, "—", obtenu, "lignes")

display(spark.table(DIM_SERVICE).orderBy("service_key"))
# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Construire la table de faits — 10 min
# MAGIC
# MAGIC **Exercice 2 — Comprendre les relations**
# MAGIC
# MAGIC Le code fourni crée la table `gold.fact_service_usage` à partir de
# MAGIC `silver.service_transactions`. Il utilise les **clés métier** de Silver
# MAGIC pour retrouver les **clés substituts** des dimensions Gold.
# MAGIC
# MAGIC Avant d'exécuter, identifiez les quatre clés étrangères que devra contenir
# MAGIC la table de faits.
# MAGIC
# MAGIC Après exécution :
# MAGIC 1. Repérez les quatre `JOIN` et indiquez à quelles dimensions ils correspondent.
# MAGIC 2. Expliquez pourquoi `transaction_id` est conservé dans la table de faits.
# MAGIC 3. Quelle cardinalité relie `dim_service` à `fact_service_usage` ?
# MAGIC 4. Vérifiez qu'une transaction n'a pas été dupliquée ou perdue.
# MAGIC
# MAGIC **Important :** on lie les dates à la dimension calendrier par
# MAGIC `transaction_date = calendar_date`, puis on récupère `date_key`.
# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {FACT} USING DELTA AS
SELECT
    t.transaction_id,
    p.passenger_key,
    s.service_key,
    d.date_key,
    l.location_key,
    t.amount
FROM {SILVER} AS t
JOIN {DIM_PASSENGER} AS p ON t.PassengerId = p.passenger_id
JOIN {DIM_SERVICE} AS s ON t.service_code = s.service_code
JOIN {DIM_LOCATION} AS l ON t.location_code = l.location_code
JOIN {CALENDAR} AS d ON t.transaction_date = d.calendar_date
""")

# Test du grain et des clés : aucune transaction ne doit disparaître ni se dupliquer.
stats_fact = spark.table(FACT).agg(
    F.count("*").alias("lignes"),
    F.countDistinct("transaction_id").alias("ids_distincts"),
    F.sum(F.when(
        F.col("passenger_key").isNull() | F.col("service_key").isNull() |
        F.col("date_key").isNull() | F.col("location_key").isNull(), 1,
    ).otherwise(0)).alias("cles_absentes"),
).first()
assert (stats_fact["lignes"], stats_fact["ids_distincts"], stats_fact["cles_absentes"]) == (9260, 9260, 0)

display(spark.table(FACT).orderBy("transaction_id").limit(10))
# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Répondre à quatre questions métier en SQL — 17 min
# MAGIC
# MAGIC Les tables sont maintenant prêtes. Travaillez sur les **requêtes d'analyse**
# MAGIC plutôt que de reprogrammer les traitements précédents.
# MAGIC
# MAGIC Les trois premières questions sont prioritaires. La quatrième est guidée :
# MAGIC terminez-la si le temps le permet, sinon utilisez-la pour la discussion finale.
# COMMAND ----------
# MAGIC %md
# MAGIC ### Question 1 — Quel service génère le plus de chiffre d'affaires ?
# MAGIC
# MAGIC La requête de départ calcule les transactions et le chiffre d'affaires par service.
# MAGIC
# MAGIC **À faire :**
# MAGIC
# MAGIC *SQL : lorsque vous ajoutez une colonne au `SELECT`, pensez à la virgule qui sépare les expressions.*
# MAGIC
# MAGIC 1. Exécutez-la et identifiez le service en tête.
# MAGIC 2. Ajoutez une colonne `passagers_actifs` comptant les **passagers distincts**
# MAGIC    pour chaque service (`COUNT(DISTINCT ...)`).
# MAGIC 3. Modifiez le tri pour classer les services par nombre de passagers actifs.
# MAGIC
# MAGIC **Question :** est-ce que le service avec le plus de transactions est
# MAGIC nécessairement celui avec le plus de chiffre d'affaires ?
# COMMAND ----------
display(spark.sql(f"""
SELECT
    s.service_name,
    COUNT(*) AS nb_transactions,
    SUM(f.amount) AS chiffre_affaires
    -- À compléter : ajouter ici le nombre de passagers distincts.
FROM {FACT} AS f
JOIN {DIM_SERVICE} AS s ON f.service_key = s.service_key
GROUP BY s.service_name
ORDER BY chiffre_affaires DESC
"""))
# COMMAND ----------
# MAGIC %md
# MAGIC ### Question 2 — Comment le chiffre d'affaires évolue-t-il par mois ?
# MAGIC
# MAGIC **À faire :**
# MAGIC 1. Exécutez la requête SQL utilisant `dim_calendar_2025`.
# MAGIC 2. Ajoutez **`WHERE d.month >= 7` avant `GROUP BY`** pour limiter
# MAGIC    l'analyse au second semestre ; vérifiez l'effet du filtre.
# MAGIC 3. Retirez le filtre pour retrouver l'ensemble de l'année avant de lancer
# MAGIC    le graphique facultatif ci-dessous.
# MAGIC
# MAGIC **Attention :** la répartition des transactions dans le temps est synthétique.
# COMMAND ----------
# Le résultat sera également utilisé par le graphique facultatif.
ca_mensuel = spark.sql(f"""
SELECT
    d.year,
    d.month,
    SUM(f.amount) AS chiffre_affaires
FROM {FACT} AS f
JOIN {CALENDAR} AS d ON f.date_key = d.date_key
-- À compléter pour tester : WHERE d.month >= 7
GROUP BY d.year, d.month
ORDER BY d.year, d.month
""")
display(ca_mensuel)
# COMMAND ----------
# MAGIC %md
# MAGIC **Visualisation facultative — Après la question 2**
# MAGIC
# MAGIC Cette cellule utilise le DataFrame `ca_mensuel` produit juste au-dessus.
# MAGIC Elle n'effectue **aucune nouvelle requête** : le SQL calcule les indicateurs,
# MAGIC Python les représente. Si vous avez filtré le second semestre, le graphique
# MAGIC affichera uniquement les mois retenus.
# COMMAND ----------
import matplotlib.pyplot as plt

# Résultat SQL déjà agrégé : peu de lignes à convertir en pandas.
df = ca_mensuel.toPandas()
df["periode"] = (
    df["year"].astype(str) + "-" + df["month"].astype(str).str.zfill(2)
)
df["chiffre_affaires"] = df["chiffre_affaires"].astype(float)

fig, ax = plt.subplots(figsize=(10, 4))
ax.bar(df["periode"], df["chiffre_affaires"])
ax.set_title("Chiffre d'affaires mensuel — données synthétiques")
ax.set_xlabel("Mois")
ax.set_ylabel("Chiffre d'affaires (crédits fictifs)")
ax.tick_params(axis="x", rotation=45)
ax.grid(axis="y", alpha=0.3)
plt.tight_layout()
plt.show()
# COMMAND ----------
# MAGIC %md
# MAGIC ### Question 3 — Quels lieux génèrent le plus de chiffre d'affaires ?
# MAGIC
# MAGIC Le lieu correspond à **l'utilisation ou à la livraison du service**, et non
# MAGIC forcément à la cabine du passager.
# MAGIC
# MAGIC La requête de départ compte les transactions par lieu et par pont.
# MAGIC
# MAGIC **À faire :**
# MAGIC
# MAGIC *SQL : lorsque vous ajoutez une colonne au `SELECT`, pensez à la virgule qui sépare les expressions.*
# MAGIC
# MAGIC 1. Ajoutez `SUM(f.amount) AS chiffre_affaires` dans le `SELECT`.
# MAGIC 2. Triez par chiffre d'affaires décroissant au lieu du nombre de transactions.
# MAGIC 3. Affichez les 5 premiers lieux, puis les 10 premiers.
# MAGIC
# MAGIC **Question :** le classement par transactions est-il identique à celui par revenus ?
# COMMAND ----------
display(spark.sql(f"""
SELECT
    l.location_name,
    l.location_deck,
    COUNT(*) AS nb_transactions
    -- À compléter : ajouter SUM(f.amount) AS chiffre_affaires.
FROM {FACT} AS f
JOIN {DIM_LOCATION} AS l ON f.location_key = l.location_key
GROUP BY l.location_name, l.location_deck
ORDER BY nb_transactions DESC  -- À remplacer par le tri sur le chiffre d'affaires.
LIMIT 5
"""))
# COMMAND ----------
# MAGIC %md
# MAGIC ### Question 4 — Quelle est la dépense moyenne par passager, selon sa planète et son statut VIP ?
# MAGIC
# MAGIC **Problème :** certains passagers n'ont effectué aucune transaction. Pour
# MAGIC calculer une moyenne sur **tous les passagers**, il faut commencer par
# MAGIC `dim_passenger` et conserver les personnes sans transaction.
# MAGIC
# MAGIC La requête de départ ci-dessous utilise une CTE (`WITH`) et un `LEFT JOIN`.
# MAGIC Elle est **volontairement incomplète** : une somme sans transactions peut
# MAGIC valoir `NULL`, ce qui fausse une moyenne si les zéros doivent être inclus.
# MAGIC
# MAGIC **À faire :**
# MAGIC 1. Corrigez la CTE avec `COALESCE()` pour attribuer une dépense de 0 aux
# MAGIC    passagers sans transaction.
# MAGIC 2. Exécutez la requête, puis comparez les moyennes avant/après correction.
# MAGIC 3. **Bonus :** ajoutez le nombre de passagers actifs (`total_depenses > 0`).
# MAGIC
# MAGIC **Question :** pourquoi serait-il incorrect de calculer directement
# MAGIC `AVG(f.amount)` sur la table de faits ?
# COMMAND ----------
# À modifier avant de conclure : les NULL ne doivent pas exclure les non-consommateurs.
display(spark.sql(f"""
WITH depenses_par_passager AS (
    SELECT
        p.passenger_key,
        p.home_planet,
        p.is_vip,
        SUM(f.amount) AS total_depenses  -- À corriger avec COALESCE(..., 0).
    FROM {DIM_PASSENGER} AS p
    LEFT JOIN {FACT} AS f ON p.passenger_key = f.passenger_key
    GROUP BY p.passenger_key, p.home_planet, p.is_vip
)
SELECT
    home_planet,
    is_vip,
    COUNT(*) AS passagers,
    ROUND(AVG(total_depenses), 2) AS depense_moyenne_par_passager
    -- Bonus : ajouter le nombre de passagers actifs.
FROM depenses_par_passager
GROUP BY home_planet, is_vip
ORDER BY home_planet, is_vip
"""))
# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Vérifier la cohérence du modèle — 5 min
# MAGIC
# MAGIC **Exercice 3 — Contrôler les résultats**
# MAGIC
# MAGIC Avant un tableau de bord, quels problèmes devez-vous éviter ?
# MAGIC
# MAGIC - Une **clé métier non unique** dans une dimension.
# MAGIC - Une transaction **dupliquée** ou **perdue** pendant les jointures.
# MAGIC - Une clé de fait qui ne correspond à **aucune dimension**.
# MAGIC - Des montants de transactions qui ne correspondent pas aux données source.
# MAGIC
# MAGIC La cellule suivante est **fournie** : elle rapproche les montants des
# MAGIC transactions avec les totaux de `silver.passengers_enriched`, au niveau
# MAGIC **passager × service**, puis effectue quelques vérifications finales.
# MAGIC
# MAGIC **À observer :** en quoi ce contrôle est-il plus fort qu'une simple
# MAGIC comparaison des deux chiffres d'affaires globaux ?
# COMMAND ----------
passagers_silver = spark.table(PASSENGERS)
montants_attendus = (passagers_silver
    .select(
        F.col("PassengerId").alias("passenger_id"),
        F.create_map(
            F.lit("ROOM"), F.coalesce(F.col("RoomService").cast("decimal(14,2)"), F.lit(0).cast("decimal(14,2)")),
            F.lit("FOOD"), F.coalesce(F.col("FoodCourt").cast("decimal(14,2)"), F.lit(0).cast("decimal(14,2)")),
            F.lit("SPA"), F.coalesce(F.col("Spa").cast("decimal(14,2)"), F.lit(0).cast("decimal(14,2)")),
        ).alias("par_service"),
    )
    .select("passenger_id", F.explode("par_service").alias("service_code", "attendu")))

montants_observes = (spark.table(SILVER)
    .withColumnRenamed("PassengerId", "passenger_id")
    .groupBy("passenger_id", "service_code")
    .agg(F.sum("amount").alias("observe")))

anomalies = (montants_attendus
    .join(montants_observes, ["passenger_id", "service_code"], "left")
    .withColumn("observe", F.coalesce(F.col("observe"), F.lit(0).cast("decimal(14,2)")))
    .filter(F.col("attendu") != F.col("observe")))

assert anomalies.count() == 0, "Écart entre les totaux Silver TP3 et les transactions"

bilan = spark.sql(f"""
SELECT COUNT(*) AS transactions,
       COUNT(DISTINCT transaction_id) AS transactions_uniques,
       SUM(amount) AS montant_total
FROM {FACT}
""").first()
assert bilan["transactions"] == 9260
assert bilan["transactions_uniques"] == 9260
assert bilan["montant_total"] == spark.table(SILVER).agg(F.sum("amount")).first()[0]

# Vérifier qu'aucune dimension ne démultiplie les transactions.
for table, natural_key in (
    (DIM_PASSENGER, "passenger_id"),
    (DIM_SERVICE, "service_code"),
    (DIM_LOCATION, "location_code"),
    (CALENDAR, "date_key"),
):
    d = spark.table(table)
    assert d.count() == d.select(natural_key).distinct().count(), f"Clé non unique : {table}"

print("Contrôles de cohérence réussis : grain, clés et montants vérifiés.")
display(spark.createDataFrame([bilan.asDict()]))
# COMMAND ----------
# MAGIC %md
# MAGIC ## Bilan — À discuter en fin de séance
# MAGIC
# MAGIC 1. Quelle est la différence entre **l'identifiant métier** d'un service et sa **clé substitut** ?
# MAGIC 2. Quelle est la différence entre le **grain** de `fact_service_usage` et celui de `dim_passenger` ?
# MAGIC 3. Qu'apportent les dimensions aux analyses SQL ?
# MAGIC 4. Pourquoi est-il important de conserver les passagers sans transaction pour certains indicateurs ?
# MAGIC 5. Pourquoi les dates et lieux de ce TP ne permettent-ils pas de tirer de conclusions réelles sur le vaisseau ?
# MAGIC
# MAGIC **À retenir :** les données Bronze et Silver ont été réutilisées ; Gold
# MAGIC organise les faits et les dimensions pour l'analyse métier. Les modèles
# MAGIC sont construits **sans relancer les TP précédents**.
# MAGIC
# MAGIC **Hors périmètre de ce TP :** schéma en flocon, SCD Type 2 et pipelines Lakeflow.
