CREATE DATABASE IF NOT EXISTS ecommerce;
USE ecommerce;

CREATE TABLE IF NOT EXISTS commandes (
    order_id STRING PRIMARY KEY,
    user_id STRING NOT NULL,
    montant DECIMAL(12,2) NOT NULL CHECK (montant >= 0),
    statut STRING NOT NULL CHECK (statut IN ('payee', 'en_attente', 'annulee', 'remboursee')),
    date_commande TIMESTAMP NOT NULL,
    nb_articles INT NOT NULL CHECK (nb_articles > 0)
);

CREATE TABLE IF NOT EXISTS lignes_commande (
    order_id STRING NOT NULL REFERENCES commandes(order_id),
    numero_ligne INT NOT NULL CHECK (numero_ligne > 0),
    product_id STRING NOT NULL,
    quantite INT NOT NULL CHECK (quantite > 0),
    prix_unitaire DECIMAL(12,2) NOT NULL CHECK (prix_unitaire >= 0),
    PRIMARY KEY (order_id, numero_ligne)
);

CREATE TABLE IF NOT EXISTS paiements (
    payment_id STRING PRIMARY KEY,
    order_id STRING NOT NULL UNIQUE REFERENCES commandes(order_id),
    montant DECIMAL(12,2) NOT NULL CHECK (montant >= 0),
    statut STRING NOT NULL CHECK (statut IN ('valide', 'echoue', 'en_cours', 'rembourse')),
    moyen STRING NOT NULL,
    date_paiement TIMESTAMP NOT NULL
);
