//! Entités des quatre tables `miryad_feeds*` (feature `feeds`) — contrat porté par
//! `./entity.sdd`.
//!
//! Modèles `SeaORM` des tables posées par `./migration.rs` (DSD `miryad-core/feeds`, `FR-2`),
//! mappés un-à-un, sans logique ni relation. Ce ne sont **pas** des `MiryadResource` : le module
//! monte ses propres surfaces (`Must not` de ./entity.sdd, DSD `DEC-10`). Une URL de flux peut
//! porter un jeton d'accès : le `Debug` de `feed::Model` est manuel et ne la rend jamais.

/// Ligne de flux persistée — la table `miryad_feeds` posée par `m20261129_000001`
/// (`./migration.sdd`), onze colonnes du contrat `Exposes` de ./entity.sdd.
pub mod feed {
    use sea_orm::entity::prelude::*;

    /// Ligne de flux persistée — la table `miryad_feeds`, onze colonnes du contrat.
    /// `Debug` **manuel** plus bas : l'URL peut porter un jeton d'accès, elle ne sort jamais
    /// d'un Debug (`Must` de ./entity.sdd).
    #[derive(Clone, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "miryad_feeds")]
    pub struct Model {
        /// Clé primaire `integer` auto-incrémentée.
        #[sea_orm(primary_key)]
        pub id: i32,
        /// Empreinte de l'URL normalisée, support de l'index unique
        /// `uq_miryad_feeds_url_hash` ; colonne chaîne de 64.
        pub url_hash: String,
        /// URL du flux. Elle peut porter un jeton d'accès : jamais rendue par `Debug`
        /// (`Must` de ./entity.sdd).
        pub url: String,
        /// Titre constaté à la dernière récupération ; colonne chaîne de 1024 nullable.
        pub title: Option<String>,
        /// Last-known `ETag` de la ressource, pour la revalidation conditionnelle ; colonne
        /// chaîne de 1024 nullable.
        pub etag: Option<String>,
        /// Last-known en-tête `Last-Modified`, pour la revalidation conditionnelle ; colonne
        /// chaîne de 128 nullable.
        pub last_modified: Option<String>,
        /// Horodatage de la dernière tentative de récupération, réussie ou non ; nullable tant
        /// que le flux n'a jamais été récupéré.
        pub last_fetched_at: Option<DateTimeUtc>,
        /// Horodatage de la dernière récupération réussie ; nullable tant qu'aucune n'a réussi.
        pub last_success_at: Option<DateTimeUtc>,
        /// Quand reprendre la file de récupération (`ix_miryad_feeds_next_fetch_at`) ; aucun
        /// défaut serveur (`Must` de ./migration.sdd).
        pub next_fetch_at: DateTimeUtc,
        /// Création de la ligne — pas une horloge de table.
        pub created_at: DateTimeUtc,
        /// Essais consécutifs à l'échec depuis la dernière réussite ; le compteur est porté par
        /// les specs sœurs, pas par un défaut serveur.
        pub failure_count: i32,
    }

    /// `Debug` manuel (`Exposes` de ./entity.sdd) : tous les champs sont rendus, `url` comprise
    /// sous `"<redacted>"` — une URL de flux peut porter un jeton d'accès qui ne doit sortir
    /// d'aucune trace (`Must`).
    impl core::fmt::Debug for Model {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            f.debug_struct("Model")
                .field("id", &self.id)
                .field("url_hash", &self.url_hash)
                .field("url", &"<redacted>")
                .field("title", &self.title)
                .field("etag", &self.etag)
                .field("last_modified", &self.last_modified)
                .field("last_fetched_at", &self.last_fetched_at)
                .field("last_success_at", &self.last_success_at)
                .field("next_fetch_at", &self.next_fetch_at)
                .field("created_at", &self.created_at)
                .field("failure_count", &self.failure_count)
                .finish()
        }
    }

    /// Aucune relation (`Must not` de ./entity.sdd).
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

/// Ligne d'abonnement persistée — la table `miryad_feeds_subscriptions`.
pub mod subscription {
    use sea_orm::entity::prelude::*;

    /// Ligne d'abonnement persistée — la table `miryad_feeds_subscriptions`, quatre colonnes
    /// du contrat, aucune nullable ; l'unicité `(user_id, feed_id)` est tenue par l'index
    /// `uq_miryad_feeds_subscriptions`, sans clé étrangère (`Must not` de ./entity.sdd).
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "miryad_feeds_subscriptions")]
    pub struct Model {
        /// Clé primaire `integer` auto-incrémentée.
        #[sea_orm(primary_key)]
        pub id: i32,
        /// Abonné : identifiant de `miryad_users` ; colonne `integer`.
        pub user_id: i32,
        /// Flux suivi ; colonne `integer`, sans clé étrangère.
        pub feed_id: i32,
        /// Souscription — pas une horloge de table.
        pub created_at: DateTimeUtc,
    }

    /// Aucune relation (`Must not` de ./entity.sdd).
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

/// Ligne d'entrée persistée — la table `miryad_feeds_entries`.
pub mod entry {
    use sea_orm::entity::prelude::*;

    /// Ligne d'entrée persistée — la table `miryad_feeds_entries`, onze colonnes du contrat ;
    /// `id` en `big_integer`, contrairement aux `id` entiers des tables sœurs. L'unicité
    /// `(feed_id, identity)` est tenue par l'index `uq_miryad_feeds_entries_identity`.
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "miryad_feeds_entries")]
    pub struct Model {
        /// Clé primaire `big_integer` auto-incrémentée.
        #[sea_orm(primary_key)]
        pub id: i64,
        /// Flux dont est issue l'entrée ; colonne `integer`, sans clé étrangère.
        pub feed_id: i32,
        /// Identité stable de l'entrée dans son flux (`<id>` Atom, `<guid>` RSS), support de
        /// l'index unique ; colonne chaîne de 64.
        pub identity: String,
        /// Titre de l'entrée ; texte nullable.
        pub title: Option<String>,
        /// Lien canonique de l'entrée ; texte nullable.
        pub link: Option<String>,
        /// Résumé de l'entrée ; texte nullable.
        pub summary: Option<String>,
        /// Corps complet de l'entrée ; texte nullable.
        pub content: Option<String>,
        /// Auteur déclaré ; colonne chaîne de 512 nullable.
        pub author: Option<String>,
        /// Publication déclarée par le flux ; nullable.
        pub published_at: Option<DateTimeUtc>,
        /// Mise à jour déclarée par le flux ; nullable.
        pub updated_at: Option<DateTimeUtc>,
        /// Horodatage de la récupération qui a produit la ligne ; aucun défaut serveur
        /// (`Must` de ./migration.sdd).
        pub fetched_at: DateTimeUtc,
    }

    /// Aucune relation (`Must not` de ./entity.sdd).
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

/// Ligne d'état d'entrée par utilisateur persistée — la table `miryad_feeds_entry_states`.
pub mod state {
    use sea_orm::entity::prelude::*;

    /// État d'une entrée pour un utilisateur — la table `miryad_feeds_entry_states`, quatre
    /// colonnes du contrat, **clé primaire composée** (`user_id`, `entry_id`) sans
    /// auto-incrément (`Exposes` de ./entity.sdd).
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "miryad_feeds_entry_states")]
    pub struct Model {
        /// Première composante de la clé primaire : identifiant de `miryad_users` ; colonne
        /// `integer`.
        #[sea_orm(primary_key, auto_increment = false)]
        pub user_id: i32,
        /// Seconde composante de la clé primaire : ligne de `miryad_feeds_entries` ; colonne
        /// `big_integer`, sans clé étrangère (`Must not` de ./entity.sdd).
        #[sea_orm(primary_key, auto_increment = false)]
        pub entry_id: i64,
        /// Horodatage de la lecture ; `None` tant que l'entrée n'est pas lue.
        pub read_at: Option<DateTimeUtc>,
        /// Horodatage du « aimé » ; `None` tant que l'entrée n'est pas aimée.
        pub liked_at: Option<DateTimeUtc>,
    }

    /// Aucune relation (`Must not` de ./entity.sdd).
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

#[cfg(test)]
mod tests {
    // Test-first : les deux Scenario de ./entity.sdd d'abord.
    use super::{entry, feed, state, subscription};
    use crate::migration::Migrator;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::{NotSet, Set};
    use sea_orm::ColumnTrait as _;
    use sea_orm::ConnectOptions;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::EntityTrait as _;
    use sea_orm::ExprTrait as _;
    use sea_orm::QueryFilter as _;
    use sea_orm_migration::MigratorTrait as _;

    // ── Banc ─────────────────────────────────────────────────────────────────────────
    //
    // SQLite en mémoire monté par le `Migrator` de la crate (la migration du module `feeds`
    // y est chaînée en toute fin de liste depuis la case F3). Une seule connexion, comme
    // dans ./migration.rs et `../notifications/entity.rs` : sinon chaque connexion du pool
    // verrait sa propre base mémoire.

    /// Base SQLite en mémoire migrée, une seule connexion.
    async fn db_migree() -> DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts)
            .await
            .expect("base SQLite mémoire ouverte");
        Migrator::up(&db, None)
            .await
            .expect("les migrations de la crate montent la base de test");
        db
    }

    /// Instant fixe de fixture (`minute` minutes après minuit le 29 novembre 2026) : aucune
    /// horloge de test ne filtre dans les assertions.
    fn instant_fixe(minute: u32) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339(&format!("2026-11-29T00:{minute:02}:00Z"))
            .expect("instant de fixture RFC 3339 valide")
            .with_timezone(&chrono::Utc)
    }

    /// Insère deux flux (nullables renseignés puis absents) et vérifie leur relecture ;
    /// rend le premier, référencé par les abonnements et les entrées. Extraction hors du
    /// `Scenario` pour la limite `too_many_lines` du harnais, comportement inchangé.
    async fn verifier_flux(db: &DatabaseConnection) -> feed::Model {
        // ── miryad_feeds : nullables = title, etag, last_modified, last_fetched_at,
        //    last_success_at ──
        let flux_a = feed::ActiveModel {
            id: NotSet,
            url_hash: Set("hash-flux-a".to_string()),
            url: Set("https://exemple.org/a.xml".to_string()),
            title: Set(Some("Actus".to_string())),
            etag: Set(Some("W/\"a\"".to_string())),
            last_modified: Set(Some("Tue, 24 Nov 2026 08:00:00 GMT".to_string())),
            last_fetched_at: Set(Some(instant_fixe(1))),
            last_success_at: Set(Some(instant_fixe(2))),
            next_fetch_at: Set(instant_fixe(3)),
            created_at: Set(instant_fixe(4)),
            failure_count: Set(2),
        }
        .insert(db)
        .await
        .expect("le flux A (nullables renseignés) s'insère");
        let flux_b = feed::ActiveModel {
            id: NotSet,
            url_hash: Set("hash-flux-b".to_string()),
            url: Set("https://exemple.org/b.xml".to_string()),
            title: NotSet,
            etag: NotSet,
            last_modified: NotSet,
            last_fetched_at: NotSet,
            last_success_at: NotSet,
            next_fetch_at: Set(instant_fixe(5)),
            created_at: Set(instant_fixe(6)),
            failure_count: Set(0),
        }
        .insert(db)
        .await
        .expect("le flux B (nullables absents) s'insère");
        for (attendu, hash) in [(&flux_a, "hash-flux-a"), (&flux_b, "hash-flux-b")] {
            let relue = feed::Entity::find()
                .filter(feed::Column::UrlHash.eq(hash))
                .one(db)
                .await
                .expect("la relecture du flux réussit")
                .expect("le flux inséré est relu");
            assert_eq!(&relue, attendu, "le flux {hash} est rendu à l'identique");
        }
        flux_a
    }

    /// Insère deux abonnements et vérifie leur relecture. Le contrat ne porte aucune colonne
    /// nullable ; les deux lignes ne diffèrent que par leur `user_id` (index unique
    /// (`user_id`, `feed_id`)). Extraction hors du `Scenario` pour `too_many_lines`.
    async fn verifier_abonnements(db: &DatabaseConnection, flux_a: &feed::Model) {
        // ── miryad_feeds_subscriptions ──
        let abonnement_a = subscription::ActiveModel {
            id: NotSet,
            user_id: Set(7),
            feed_id: Set(flux_a.id),
            created_at: Set(instant_fixe(10)),
        }
        .insert(db)
        .await
        .expect("l'abonnement A s'insère");
        let abonnement_b = subscription::ActiveModel {
            id: NotSet,
            user_id: Set(8),
            feed_id: Set(flux_a.id),
            created_at: Set(instant_fixe(11)),
        }
        .insert(db)
        .await
        .expect("l'abonnement B s'insère");
        for (attendu, user) in [(&abonnement_a, 7), (&abonnement_b, 8)] {
            let relu = subscription::Entity::find()
                .filter(subscription::Column::UserId.eq(user))
                .one(db)
                .await
                .expect("la relecture de l'abonnement réussit")
                .expect("l'abonnement inséré est relu");
            assert_eq!(
                &relu, attendu,
                "l'abonnement de `user_id` {user} est rendu à l'identique"
            );
        }
    }

    /// Insère deux entrées (nullables renseignés puis absents) et vérifie leur relecture ;
    /// rend la première, référencée par les états. Extraction hors du `Scenario` pour
    /// `too_many_lines`.
    async fn verifier_entrees(db: &DatabaseConnection, flux_a: &feed::Model) -> entry::Model {
        // ── miryad_feeds_entries : nullables = title, link, summary, content, author,
        //    published_at, updated_at ──
        let entree_a = entry::ActiveModel {
            id: NotSet,
            feed_id: Set(flux_a.id),
            identity: Set("urn:uuid:entree-a".to_string()),
            title: Set(Some("Entrée A".to_string())),
            link: Set(Some("https://exemple.org/a".to_string())),
            summary: Set(Some("résumé".to_string())),
            content: Set(Some("<p>corps</p>".to_string())),
            author: Set(Some("Alice".to_string())),
            published_at: Set(Some(instant_fixe(20))),
            updated_at: Set(Some(instant_fixe(21))),
            fetched_at: Set(instant_fixe(22)),
        }
        .insert(db)
        .await
        .expect("l'entrée A (nullables renseignés) s'insère");
        let entree_b = entry::ActiveModel {
            id: NotSet,
            feed_id: Set(flux_a.id),
            identity: Set("urn:uuid:entree-b".to_string()),
            title: NotSet,
            link: NotSet,
            summary: NotSet,
            content: NotSet,
            author: NotSet,
            published_at: NotSet,
            updated_at: NotSet,
            fetched_at: Set(instant_fixe(23)),
        }
        .insert(db)
        .await
        .expect("l'entrée B (nullables absents) s'insère");
        for (attendu, identite) in [(&entree_a, "urn:uuid:entree-a"), (&entree_b, "urn:uuid:entree-b")] {
            let relue = entry::Entity::find()
                .filter(entry::Column::Identity.eq(identite))
                .one(db)
                .await
                .expect("la relecture de l'entrée réussit")
                .expect("l'entrée insérée est relue");
            assert_eq!(
                relue.id, attendu.id,
                "`id` (big_integer) de l'entrée {identite} est rendu à l'identique"
            );
            assert_eq!(
                relue.feed_id, attendu.feed_id,
                "`feed_id` de l'entrée {identite} est rendu à l'identique"
            );
            assert_eq!(
                relue.fetched_at, attendu.fetched_at,
                "`fetched_at` de l'entrée {identite} est rendu à l'identique"
            );
            assert_eq!(&relue, attendu, "l'entrée {identite} est rendue à l'identique");
        }
        entree_a
    }

    /// Insère deux états (nullables renseignés puis absents) et vérifie leur relecture. Clé
    /// primaire composée (`user_id`, `entry_id`) sans auto-incrément : les deux lignes portent
    /// leurs clés explicitement, sur le même `entry_id`. Extraction hors du `Scenario` pour
    /// `too_many_lines`.
    async fn verifier_etats(db: &DatabaseConnection, entree_a: &entry::Model) {
        // ── miryad_feeds_entry_states : nullables = read_at, liked_at ──
        let etat_a = state::ActiveModel {
            user_id: Set(7),
            entry_id: Set(entree_a.id),
            read_at: Set(Some(instant_fixe(30))),
            liked_at: Set(Some(instant_fixe(31))),
        }
        .insert(db)
        .await
        .expect("l'état A (nullables renseignés) s'insère");
        let etat_b = state::ActiveModel {
            user_id: Set(8),
            entry_id: Set(entree_a.id),
            read_at: NotSet,
            liked_at: NotSet,
        }
        .insert(db)
        .await
        .expect("l'état B (nullables absents) s'insère");
        for (attendu, user) in [(&etat_a, 7), (&etat_b, 8)] {
            let relu = state::Entity::find()
                .filter(
                    state::Column::UserId
                        .eq(user)
                        .and(state::Column::EntryId.eq(entree_a.id)),
                )
                .one(db)
                .await
                .expect("la relecture de l'état réussit")
                .expect("l'état inséré est relu");
            assert_eq!(
                &relu, attendu,
                "l'état de (`user_id` {user}, entrée) est rendu à l'identique"
            );
        }
    }

    /// Scenario « chaque modèle relit ce que sa table porte » : base SQLite migrée, une ligne
    /// de chaque table insérée par `ActiveModel` avec ses nullables renseignés puis une ligne
    /// avec ses nullables absents, relues : tous les champs sont rendus à l'identique.
    #[tokio::test]
    async fn chaque_modele_relit_ce_que_sa_table_porte() {
        let db = db_migree().await;
        let flux_a = verifier_flux(&db).await;
        verifier_abonnements(&db, &flux_a).await;
        let entree_a = verifier_entrees(&db, &flux_a).await;
        verifier_etats(&db, &entree_a).await;
    }

    /// Scenario « le Debug d'un flux ne montre pas son URL » : un flux dont l'URL contient
    /// `token=secret`, formaté par `Debug` : ni `secret` ni l'hôte de l'URL n'apparaissent ;
    /// les autres champs, oui.
    #[test]
    fn le_debug_dun_flux_ne_montre_pas_son_url() {
        let flux = feed::Model {
            id: 3,
            url_hash: "e3b0c44298fc1c14".to_string(),
            url: "https://abones.exemplure.net/atoms/9f2c?token=secret".to_string(),
            title: Some("Flux public".to_string()),
            etag: Some("W/\"xyz\"".to_string()),
            last_modified: None,
            last_fetched_at: Some(instant_fixe(40)),
            last_success_at: Some(instant_fixe(41)),
            next_fetch_at: instant_fixe(42),
            created_at: instant_fixe(43),
            failure_count: 0,
        };
        let rendu = format!("{flux:?}");
        assert!(
            !rendu.contains("secret"),
            "le jeton de l'URL ne doit apparaître dans aucun Debug : {rendu}"
        );
        assert!(
            !rendu.contains("abones.exemplure.net") && !rendu.contains("exemplure"),
            "l'hôte de l'URL ne doit apparaître dans aucun Debug : {rendu}"
        );
        assert!(
            !rendu.contains("9f2c") && !rendu.contains("atoms"),
            "aucun fragment de l'URL ne doit apparaître dans le Debug : {rendu}"
        );
        assert!(
            rendu.contains("<redacted>"),
            "l'URL est rendue `\"<redacted>\"` (`Exposes` de ./entity.sdd) : {rendu}"
        );
        // Les autres champs, eux, apparaissent.
        assert!(
            rendu.contains("e3b0c44298fc1c14"),
            "`url_hash` reste visible : {rendu}"
        );
        assert!(rendu.contains("Flux public"), "`title` reste visible : {rendu}");
        assert!(rendu.contains("xyz"), "`etag` reste visible : {rendu}");
        assert!(
            rendu.contains("2026-11-29"),
            "les horodatages restent visibles : {rendu}"
        );
    }
}
