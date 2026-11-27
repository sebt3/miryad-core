//! Types d'une définition de tableau de bord (`./model.sdd`).
//!
//! Types **purement datés** du backend de tableaux de bord (DSD `miryad-core/dashboards`,
//! `FR-1`, `FR-4`, `FR-10`) : aucune dépendance à `axum` ni à la base — seul
//! [`DashboardBody`], contenu de la colonne JSON de la table, dérive `sea_orm::FromJsonQueryResult`.
//! Aucune validation ici (`./validate.sdd`) : une désérialisation réussie ne préjuge pas de la
//! légalité. Le contexte d'écran est la chaîne opaque `screen` (DSD `DEC-1`), sans type de
//! domaine, notion de projet ni `Scope` ; le script d'un widget `scripted` est un champ opaque
//! de [`Widget::config`]. Source unique de la forme TypeScript exportée par `./export.sdd` ;
//! `config` y est exporté `unknown` (`./registry.sdd` en définit la grammaire par type).

use std::str::FromStr;

use sea_orm::FromJsonQueryResult;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use ts_rs::TS;

/// L'unique valeur légale de [`Layout::columns`] (`./validate.sdd` la contrôle).
pub const DASHBOARD_GRID_COLUMNS: u16 = 12;

/// La grille d'un tableau de bord.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct Layout {
    /// Nombre de colonnes de la grille — la seule valeur légale est
    /// [`DASHBOARD_GRID_COLUMNS`], contrôlée par `./validate.sdd`.
    pub columns: u16,
}

impl Default for Layout {
    fn default() -> Self {
        Self {
            columns: DASHBOARD_GRID_COLUMNS,
        }
    }
}

/// Un widget positionné dans la grille.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, TS)]
pub struct Widget {
    /// Identifiant du widget dans son tableau (unique, `./validate.sdd`).
    pub id: String,
    /// Clé du type de widget, déclarée dans le registre (`./registry.sdd`) ; clé JSON `type`.
    #[serde(rename = "type")]
    pub widget_type: String,
    /// Configuration du widget : objet JSON dont la grammaire appartient au type déclaré
    /// (`./registry.sdd`) ; exporté `unknown` car typé par l'hôte.
    #[ts(type = "unknown")]
    pub config: Value,
    /// Colonne de départ dans la grille.
    pub x: u16,
    /// Ligne de départ dans la grille.
    pub y: u16,
    /// Largeur en colonnes.
    pub w: u16,
    /// Hauteur en lignes.
    pub h: u16,
}

/// Le contenu de la colonne JSON de la table `miryad_dashboards` : ni titre ni écran,
/// qui sont des colonnes de la ligne.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, TS, FromJsonQueryResult)]
pub struct DashboardBody {
    /// La grille du tableau stocké.
    pub layout: Layout,
    /// Les widgets du tableau stocké, dans leur ordre d'enregistrement.
    pub widgets: Vec<Widget>,
}

/// La définition d'un tableau de bord : la forme que `validate_definition` contrôle et que
/// `DashboardDefaults` fournit (`./config.sdd`). Pas d'identifiant ni d'écran.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, TS)]
pub struct DashboardDef {
    /// Titre affiché du tableau.
    pub title: String,
    /// La grille du tableau.
    pub layout: Layout,
    /// Les widgets du tableau, dans leur ordre d'enregistrement.
    pub widgets: Vec<Widget>,
}

/// Le genre d'un tableau de bord.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// Défaut fourni par l'hôte.
    Default,
    /// Tableau défini pour un écran.
    Custom,
    /// Tableau complémentaire.
    Complementary,
    /// Tableau éphémère, jamais stocké.
    Ephemeral,
}

impl Kind {
    /// La forme `snake_case` exacte du genre, verbatim.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Custom => "custom",
            Self::Complementary => "complementary",
            Self::Ephemeral => "ephemeral",
        }
    }
}

impl FromStr for Kind {
    type Err = ();

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "default" => Ok(Self::Default),
            "custom" => Ok(Self::Custom),
            "complementary" => Ok(Self::Complementary),
            "ephemeral" => Ok(Self::Ephemeral),
            _ => Err(()),
        }
    }
}

/// L'origine du tableau rendu par une résolution (`./resolve.sdd`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum Origin {
    /// Rendu depuis un défaut de l'hôte.
    Default,
    /// Rendu depuis la ligne stockée de l'écran.
    Custom,
}

/// Le tableau effectif rendu par `./resolve.sdd`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, TS)]
pub struct DashboardView {
    /// Identifiant de la ligne pour [`Origin::Custom`], `None` pour un défaut de l'hôte.
    pub id: Option<i32>,
    /// L'écran, chaîne opaque choisie par l'hôte (DSD `DEC-1`).
    pub screen: String,
    /// Le genre du tableau rendu.
    pub kind: Kind,
    /// Titre affiché du tableau.
    pub title: String,
    /// La grille du tableau rendu.
    pub layout: Layout,
    /// Les widgets du tableau rendu.
    pub widgets: Vec<Widget>,
}

/// La sortie d'une résolution : l'origine du tableau et le tableau lui-même.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, TS)]
pub struct Resolved {
    /// D'où vient le tableau rendu.
    pub origin: Origin,
    /// Le tableau rendu.
    pub dashboard: DashboardView,
}

/// La déclaration d'un widget produite par un script, déjà validée par `./output.sdd`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, TS)]
pub struct WidgetOutput {
    /// Clé du type de widget ; clé JSON `type`.
    #[serde(rename = "type")]
    pub widget_type: String,
    /// Configuration produite ; exportée `unknown`, typée par le type déclaré.
    #[ts(type = "unknown")]
    pub config: Value,
}

#[cfg(test)]
mod tests {
    use serde_json::Value;
    use serde_json::json;

    use super::DASHBOARD_GRID_COLUMNS;
    use super::DashboardBody;
    use super::DashboardDef;
    use super::DashboardView;
    use super::Kind;
    use super::Layout;
    use super::Origin;
    use super::Resolved;
    use super::Widget;

    /// Un widget de démonstration, `config` objet JSON opaque.
    fn widget(id: &str, widget_type: &str, config: Value, x: u16, w: u16) -> Widget {
        Widget {
            id: id.to_string(),
            widget_type: widget_type.to_string(),
            config,
            x,
            y: 0,
            w,
            h: 4,
        }
    }

    /// Scenario « aller-retour serde stable de la forme » : une `DashboardDef` complète de deux
    /// widgets dont un `markdown`, grille 12 (`DASHBOARD_GRID_COLUMNS` = 12, `Layout::default()`),
    /// sérialisée puis désérialisée rend une valeur identique ; le JSON porte les clés `title`,
    /// `layout.columns`, `widgets[].id|type|config|x|y|w|h`, jamais `widget_type`.
    #[test]
    fn scenario_aller_retour_serde_stable_de_la_forme() {
        assert_eq!(DASHBOARD_GRID_COLUMNS, 12);
        let def = DashboardDef {
            title: "Tableau projet".to_string(),
            layout: Layout::default(),
            widgets: vec![
                widget("w1", "markdown", json!({"text": "#Bonjour"}), 0, 6),
                widget("w2", "timeseries", json!({"metric": "cpu"}), 6, 6),
            ],
        };
        assert_eq!(
            def.layout,
            Layout {
                columns: DASHBOARD_GRID_COLUMNS
            },
            "`Layout::default()` est la grille à 12 colonnes"
        );
        let value = serde_json::to_value(&def).expect("une DashboardDef se sérialise");
        let back: DashboardDef = serde_json::from_value(value.clone()).expect("la même forme se relit");
        assert_eq!(back, def, "l'aller-retour est stable");

        let text = serde_json::to_string(&def).expect("une DashboardDef se sérialise");
        assert!(
            !text.contains("widget_type"),
            "la clé du type d'un widget est `type`, jamais `widget_type` : {text}"
        );
        assert_eq!(value.get("title").and_then(Value::as_str), Some("Tableau projet"));
        assert_eq!(
            value
                .get("layout")
                .and_then(|layout| layout.get("columns"))
                .and_then(Value::as_u64),
            Some(12)
        );
        let widgets = value.get("widgets").and_then(Value::as_array);
        assert!(widgets.is_some(), "`widgets` est un tableau");
        for entry in widgets.map_or(&[][..], Vec::as_slice) {
            let object = entry.as_object().expect("un widget est un objet JSON");
            let mut names: Vec<&str> = object.keys().map(String::as_str).collect();
            names.sort_unstable();
            assert_eq!(
                names,
                ["config", "h", "id", "type", "w", "x", "y"],
                "les clés du widget sont exactement id|type|config|x|y|w|h"
            );
        }
    }

    /// Scenario « kind et origin en `snake_case` verbatim » : sérialisés, les quatre `Kind` rendent
    /// `"default"`, `"custom"`, `"complementary"`, `"ephemeral"` et les deux `Origin` `"default"`
    /// et `"custom"` ; `Kind::from_str("Custom")` et `("global")` échouent.
    #[test]
    fn scenario_kind_et_origin_en_snake_case_verbatim() {
        let kinds = [
            (Kind::Default, "default"),
            (Kind::Custom, "custom"),
            (Kind::Complementary, "complementary"),
            (Kind::Ephemeral, "ephemeral"),
        ];
        for (kind, expected) in kinds {
            let rendered = serde_json::to_value(kind).expect("un Kind se sérialise");
            assert_eq!(rendered, json!(expected), "forme JSON de {kind:?}");
            assert_eq!(kind.as_str(), expected, "`as_str()` est la même chaîne verbatim");
            let parsed: Kind = expected.parse().expect("la forme exacte se relit par FromStr");
            assert_eq!(parsed, kind, "aller-retour as_str/FromStr");
        }
        let origins = [(Origin::Default, "default"), (Origin::Custom, "custom")];
        for (origin, expected) in origins {
            let rendered = serde_json::to_value(origin).expect("un Origin se sérialise");
            assert_eq!(rendered, json!(expected), "forme JSON de {origin:?}");
        }
        assert!(
            "Custom".parse::<Kind>().is_err(),
            "FromStr est sensible à la casse"
        );
        assert!(
            "global".parse::<Kind>().is_err(),
            "FromStr refuse toute chaîne hors des quatre formes exactes"
        );
    }

    /// Scenario « la résolution porte l'écran opaque » : un `Resolved` d'origine `Custom` pour
    /// l'écran `"project/p1"` avec `id` `Some(7)` sérialise `origin: "custom"`,
    /// `dashboard.screen: "project/p1"` et `dashboard.id: 7`.
    #[test]
    fn scenario_la_resolution_porte_lecran_opaque() {
        let resolved = Resolved {
            origin: Origin::Custom,
            dashboard: DashboardView {
                id: Some(7),
                screen: "project/p1".to_string(),
                kind: Kind::Custom,
                title: "Tableau du projet".to_string(),
                layout: Layout::default(),
                widgets: Vec::new(),
            },
        };
        let value = serde_json::to_value(&resolved).expect("un Resolved se sérialise");
        assert_eq!(
            value.get("origin").and_then(Value::as_str),
            Some("custom"),
            "`origin` en snake_case"
        );
        let dashboard = value.get("dashboard");
        assert!(dashboard.is_some(), "`dashboard` est un objet");
        assert_eq!(
            dashboard
                .and_then(|view| view.get("screen"))
                .and_then(Value::as_str),
            Some("project/p1"),
            "l'écran est la chaîne opaque portée par la vue"
        );
        assert_eq!(
            dashboard.and_then(|view| view.get("id")).and_then(Value::as_i64),
            Some(7),
            "`id` est celui de la ligne pour `Custom`"
        );
    }

    /// Scenario « le corps stocké ne porte ni titre ni écran » : la forme JSON d'un
    /// `DashboardBody` n'a que les clés `layout` et `widgets`.
    #[test]
    fn scenario_le_corps_stocke_ne_porte_ni_titre_ni_ecran() {
        let body = DashboardBody {
            layout: Layout::default(),
            widgets: vec![widget("w1", "markdown", json!({"text": ""}), 0, 12)],
        };
        let value = serde_json::to_value(&body).expect("un DashboardBody se sérialise");
        let object = value.as_object().expect("le corps est un objet JSON");
        let keys: Vec<&str> = {
            let mut names: Vec<&str> = object.keys().map(String::as_str).collect();
            names.sort_unstable();
            names
        };
        assert_eq!(
            keys,
            ["layout", "widgets"],
            "ni titre ni écran dans le corps stocké"
        );
        assert!(
            object.get("title").is_none() && object.get("screen").is_none(),
            "le corps ne porte ni `title` ni `screen`"
        );
    }
}
