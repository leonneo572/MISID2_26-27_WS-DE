--EX 1 pig
-- 1. Chargement de tous les tickets de caisse
tickets = LOAD 'tickets.csv' USING PigStorage(',')
          AS (id_ticket:chararray,
              date:chararray,
              article:chararray,
              quantite:int,
              montant:double);

-- 2. Regroupement par article
par_article = GROUP tickets BY article;

-- 3. Somme des transactions par article
somme = FOREACH par_article GENERATE
            group AS article,
            SUM(tickets.montant) AS total;

-- 4. Tri par ordre décroissant de la somme
tri = ORDER somme BY total DESC;

-- 5. Affichage et sauvegarde du résultat
DUMP tri;
STORE tri INTO 'resultat_somme' USING PigStorage(',');

-- exec
pig -x local somme.pig

EX 2 hiveql

-- Création de la table Article
CREATE TABLE Article (
    Id INT,
    Designation STRING,
    Quantite INT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE;

-- Chargement des données depuis ticketsCasse
LOAD DATA LOCAL INPATH 'ticketsCasse'
INTO TABLE Article;

-- Total des quantités vendues par article
SELECT Id, Designation, SUM(Quantite) AS total_quantite
FROM Article
GROUP BY Id, Designation
ORDER BY total_quantite DESC;

-- EX 3 jaql

read(del("articles_data.csv", {
    schema: schema { id_Article: long, Nom_Article: string, Quantite_Articles: long }
}))
-> filter $.Quantite_Articles < 10
-> transform { $.id_Article, $.Nom_Article };

