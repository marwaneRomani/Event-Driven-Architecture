# Architecture Event-Driven avec Kafka

## Description du Projet

Ce projet démontre une architecture événementielle (Event-Driven Architecture) utilisant Apache Kafka et Spring Cloud Stream pour le traitement en temps réel d'événements de pages web.

## Architecture

![Diagramme d'Architecture](./architecture.png)

### Composants Principaux

#### 1. **Client Side (Côté Client)**
- **Browser/Client** : Interface utilisateur permettant d'interagir avec l'application via des requêtes HTTP.

#### 2. **Spring Boot Application**
L'application Spring Boot contient plusieurs composants fonctionnels :

- **PageEventController** : 
  - Expose un endpoint REST `/publish` pour publier manuellement des événements vers des topics Kafka
  - Expose un endpoint `/analytics` qui diffuse en temps réel (Server-Sent Events) les statistiques agrégées

- **PageEventSupplier** :
  - Générateur automatique d'événements de pages
  - Produit des événements toutes les 200ms vers le topic **T6**
  - Simule des visites de pages avec des données aléatoires

- **PageEventConsumer** :
  - Consommateur simple qui écoute le topic **T1**
  - Affiche les événements reçus dans la console (logging)

- **kStream Function** :
  - Processeur de flux Kafka Streams
  - Consomme les événements du topic **T6**
  - Effectue un comptage par fenêtre temporelle de 5 secondes
  - Groupe les événements par nom de page
  - Stocke les résultats dans un state store local (`count-store`)
  - Publie les résultats agrégés vers le topic **T7**

- **Interactive Query Service** :
  - Service permettant d'interroger le state store en temps réel
  - Utilisé par le controller pour exposer les analytics via SSE

- **State Store** :
  - Stockage local matérialisé (`count-store`)
  - Contient les comptages par fenêtre temporelle
  - Accessible en lecture seule via l'Interactive Query Service

#### 3. **Kafka Cluster**
Le cluster Kafka contient trois topics :

- **Topic T1** : Reçoit les événements publiés manuellement via l'endpoint REST
- **Topic T6** : Reçoit les événements générés automatiquement par le Supplier
- **Topic T7** : Contient les résultats agrégés produits par le processeur kStream

### Flux de Données

1. **Flux Manuel** :
   - Client → `GET /publish?topic=T1` → PageEventController → StreamBridge → Topic T1 → PageEventConsumer

2. **Flux Automatique** :
   - PageEventSupplier (200ms) → Topic T6 → kStream Function → Topic T7

3. **Flux Analytics** :
   - Client → `GET /analytics` → PageEventController → Interactive Query Service → State Store → SSE Stream → Client

### Technologies Utilisées

- **Spring Boot** : Framework principal de l'application
- **Spring Cloud Stream** : Abstraction pour la communication avec Kafka
- **Apache Kafka** : Plateforme de streaming distribué
- **Kafka Streams** : Bibliothèque pour le traitement de flux en temps réel
- **Zookeeper** : Coordination du cluster Kafka (via Docker Compose)

### Configuration

Les bindings Spring Cloud Stream sont configurés dans `application.properties` :

```properties
spring.cloud.stream.bindings.pageEventConsumer-in-0.destination=T1
spring.cloud.stream.bindings.pageEventSupplier-out-0.destination=T6
spring.cloud.stream.bindings.kStream-in-0.destination=T6
spring.cloud.stream.bindings.kStream-out-0.destination=T7
```

### Démarrage

1. Lancer le cluster Kafka avec Docker Compose :
   ```bash
   docker-compose up -d
   ```

2. Démarrer l'application Spring Boot :
   ```bash
   mvn spring-boot:run
   ```

3. Tester les endpoints :
   - Publication manuelle : `http://localhost:8080/publish?name=PageAccueil&topic=T1`
   - Analytics en temps réel : `http://localhost:8080/analytics`