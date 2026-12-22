# 🔍 Enrichisseur Dirigeants

Application web pour trouver les emails des dirigeants de sociétés françaises via **Pharow → Fullenrich → Claude AI** en cascade.

---

## 🚀 Déploiement sur Render (5 minutes)

### 1. Préparer le repo GitHub
```bash
git init
git add .
git commit -m "Initial commit"
git remote add origin https://github.com/TON_USER/enrichisseur-dirigeants.git
git push -u origin main
```

### 2. Créer le service sur Render
1. Aller sur [render.com](https://render.com) → **New → Web Service**
2. Connecter votre repo GitHub
3. Render détecte automatiquement le `render.yaml`
4. Cliquer **Create Web Service**

### 3. Configurer les variables d'environnement
Dans le dashboard Render → **Environment** :

| Variable | Valeur |
|---|---|
| `ANTHROPIC_API_KEY` | `sk-ant-api03-...` |
| `PHAROW_API_KEY` | `ph_...` |
| `FULLENRICH_API_KEY` | `fe_...` |

### 4. C'est en ligne ! 🎉
URL : `https://enrichisseur-dirigeants.onrender.com`

---

## 📋 Format CSV accepté

Colonnes (noms flexibles, ordre libre) :

```csv
nom;siren;domaine;prenom_dg;nom_dg
Acme SAS;123456789;acme.fr;Jean;Dupont
Société XYZ;987654321;xyz.com;;
```

Colonnes reconnues automatiquement :
- **nom** → nom, name, société, company, entreprise
- **siren** → siren, siret
- **domaine** → domaine, domain, website, site, url
- **prenom_dg** → prenom, prénom, firstname
- **nom_dg** → nom_dg, lastname, dirigeant, dg

---

## ⚡ Logique d'enrichissement (cascade)

```
1. Pharow (si SIREN dispo)     → dirigeant + email
        ↓ si pas d'email
2. Fullenrich (si nom + domaine) → email + téléphone
        ↓ si toujours rien
3. Claude AI (web search)       → fallback intelligent
```

---

## 🛠️ Lancer en local

```bash
pip install -r requirements.txt
export ANTHROPIC_API_KEY="sk-ant-..."
export PHAROW_API_KEY="ph_..."
export FULLENRICH_API_KEY="fe_..."
uvicorn main:app --reload
```
Ouvrir http://localhost:8000

---

## 📁 Structure du projet

```
enrichisseur/
├── main.py           # Backend FastAPI
├── templates/
│   └── index.html    # Interface web
├── requirements.txt
├── render.yaml       # Config déploiement Render
└── README.md
```

---

## ✅ Validation des résultats (v3) — deux écrans

Les deux écrans lisent la base Notion « Enrichisseur v3 — Mémoire des sociétés ». **Rien n'est envoyé dans un CRM** depuis ces écrans :
l'envoi HubSpot viendra après la migration de fin octobre, avec un test à blanc sur 50 lignes avant tout envoi réel.

**Connexion : lien par e-mail.** On saisit son e-mail sur `/v3/connexion`, on reçoit un lien valable 15 minutes
(SMTP OVH), on reste connecté 30 jours. Qui a accès : la table Notion **« Enrichisseur v3 — Équipe négos »**
(Services Render), colonnes Prénom / E-mail / Actif / Négo / Admin, relue toutes les 5 minutes.
- **Négo** coché : la personne a un espace négo (ses sociétés). Le Prénom doit être écrit comme dans la liste « nego »
  de prospection-hebdo ; accents et majuscules sont ignorés à la comparaison (« Sebastien » = « Sébastien »).
- **Admin** coché : écran administrateur, tout voir. Les deux peuvent être cochés (Lionel).
- **Actif** décoché ou ligne supprimée : l'accès négo est coupé tout de suite, même avec une session ouverte.
- Le mot de passe admin (`VALIDATION_MDP_ADMIN`) reste en secours. Le mot de passe négos partagé n'ouvre plus rien.

**À qui revient une société** (colonne « Négos » de la mémoire, créée automatiquement) :
- le champ `nego` envoyé par prospection-hebdo (prénom), cumulé si plusieurs négos relèvent la même société
  (« Marine ; Richard ») : elle apparaît dans les deux espaces, avec « aussi suivie par » ;
- ou l'e-mail du négo dans « Lancé par » (ce qu'il a lancé lui-même depuis la page négos) ;
- sinon : **non attribuée**, visible seulement côté admin, avec une pastille et un filtre ; un prénom reçu absent
  de la table est affiché (« prénom inconnu : Seb ») pour repérer les fautes de frappe.
- Dans un même envoi API, une société en double (même SIREN, ou même nom + code postal) n'est cherchée qu'une fois.

**`/v3/validation`, administrateurs (Admin coché dans la table, ou mot de passe admin)**
1. **Société** : adresses « Prospection physique » (relevée sur place via prospection hebdo, vraie adresse des locaux, cochée d'office ; anciennement « Notion ») / CRM / site / LinkedIn / Google, recommandation de l'outil, effectif LinkedIn, domiciliation.
   On coche l'adresse retenue (ou on la saisit), puis « Valider la société » ou « Écarter ».
2. **Contacts CRM** (une fois la société validée) : contacts HubSpot « probablement parti » / « à vérifier » / « toujours là »,
   décision garder / marquer parti / à revoir. Les nouveaux contacts y sont visibles en lecture seule, avec l'avancement des négos.

**Saisie manuelle** : sur les nouveaux contacts (négos et admin) et sur les contacts CRM (admin), LinkedIn, fonction, rôle, e-mail
et téléphone sont modifiables. Les cases corrigées à la main sont surlignées et remplacent la valeur de l'enrichisseur ou de HubSpot
(gardées dans Notion : `modifie`, `final_*`, `modifie_par`).

**`/v3/contacts`, pour les négos (lien e-mail ; les admins y voient tout, avec un filtre par négo)**
- Chaque négo voit les sociétés relevées à son prénom et celles qu'il a lancées (son e-mail dans « Lancé par »).
  Une société déjà en mémoire relancée par un autre négo lui est ajoutée.
- Nouveaux dirigeants, visibles dès la fin du lancement : profil LinkedIn affiché, téléphone à compléter,
  « Valider pour HubSpot » ou « Écarter ». Liste commune à tous les négos.
- Contacts déjà au CRM : lecture seule.
- Les sociétés écartées par l'admin disparaissent de cet écran.

Contrôle des contacts CRM (étape 4b du pipeline, choix « Sociétés + dirigeants » et « Tout ») :
- absent des dirigeants Sales Navigator → « à vérifier »
- profil LinkedIn lu par le phantom **LinkedIn Profile Scraper** : autre employeur → « probablement parti »

| Variable Render | Rôle |
|---|---|
| `VALIDATION_MDP_ADMIN` | mot de passe admin de secours (Marie + Michel) |
| `VALIDATION_MDP_NEGOS` | n'ouvre plus rien, mais **à laisser** : il entre dans la clé de signature tant que `VALIDATION_SECRET` est vide |
| `VALIDATION_SECRET` | facultatif : clé de signature de la connexion et des liens (changer = déconnecter tout le monde) |
| `NOTION_EQUIPE_DB` | facultatif : ID de la table « Équipe négos » (déjà renseigné par défaut) |
| `PB_PROFILE_SCRAPER_ID` | ID du phantom LinkedIn Profile Scraper (sans lui, les contacts restent « à vérifier ») |
| `PROFILS_MAX` | profils lus au plus par lancement (80 par défaut, quota LinkedIn) |

**Contacts présents dans plusieurs sociétés** (HubSpot associe un contact à plusieurs sociétés) :
- nouveau dirigeant déjà fiché dans HubSpot chez une autre société (même nom, et même profil LinkedIn quand les deux sont connus) :
  le négo décide de l'ajouter (« Ajouter à … ») ou de l'écarter ; l'admin décide ensuite « changer de société » ou « deux sociétés »
  (décisions de type `ailleurs` dans Décisions contacts). Aucun doublon créé.
- même dirigeant trouvé pour plusieurs sociétés d'un lancement → « Aussi dirigeant de … » ; à l'envoi : un seul contact, associé à chacune
- contrôle du profil : 2ᵉ poste chez nous encore en cours → « toujours là » ; société absente des 2 derniers postes → « à vérifier » (on ne conclut pas)

**À prévoir pour l'envoi HubSpot (après la migration)** : créer dans HubSpot deux propriétés de type date,
`date_validation_societe` (Sociétés, alimentée par « Validée le ») et `date_validation_contact`
(Contacts, alimentée par la date de validation du négo), ainsi que le téléphone saisi par les négos.

**Rattrapage du contrôle des contacts CRM** (encadré retiré de l'écran admin le 16/10 ; routes et code conservés) : pour les sociétés déjà en mémoire
traitées avant ce contrôle. Rapproche les contacts HubSpot des dirigeants déjà trouvés, puis lit les profils LinkedIn
(si `PB_PROFILE_SCRAPER_ID` est réglé, `PROFILS_MAX` profils au plus par passage). Ni Kaspr, ni Fullenrich, ni Sales Navigator.
Essai à blanc obligatoire sur 50 sociétés (rien n'est écrit, Excel du résultat) avant le passage réel.
Relancer un passage plus tard reprend les contacts « à vérifier » dont le profil n'a pas encore été lu.

**Import d'un Excel de lancement** (encadré retiré le 16/10 ; route `/v3/validation/api/import` conservée) : pour un lancement fait avant la mémoire des sociétés.
L'Excel de l'outil (onglets Résultats et Dirigeants) est retraduit en fiches mémoire, sans relancer de recherche ;
les sociétés déjà en mémoire (même SIREN, domaine ou nom) sont laissées telles quelles. Aperçu obligatoire avant l'import.
Lancer ensuite le rattrapage pour le contrôle des contacts CRM.

**Export HubSpot** (écran admin, en haut) : en attendant la migration, « Envoyer l'export par mail » (à `COPIE_FICHIER_COMPLET`)
ou « Télécharger l'Excel ». Fichier cumulatif de tout ce qui est validé : Sociétés (adresse retenue découpée, effectif, date
de validation société), Contacts à créer (validés par les négos, saisies manuelles comprises, date de validation contact),
Contacts existants (fichés ailleurs, décision admin), Contacts CRM (décisions admin), Sociétés écartées.
Clés d'import HubSpot : domaine pour les sociétés, e-mail pour les contacts (réimporter = mise à jour, pas de doublon).

---

## 👥 Deux comptes LinkedIn (v3) — `v3_planning.py`

Deux comptes Sales Navigator, chacun avec ses phantoms PhantomBuster (le cookie LinkedIn est enregistré dans le phantom,
pas dans le code) :

| Compte | Sert à | Phantoms (variables Render) |
|---|---|---|
| **automatisations** (compte historique) | listes outils (géolocalisation, prospection hebdo) ; hors enrichisseur : veille LinkedIn, prospection par adresse pivot | `PB_COMPANY_SCRAPER_ID`, `PB_SALESNAV_ID`, `PB_PROFILE_SCRAPER_ID` |
| **négos** (2e compte) | demandes des négociateurs uniquement | `PB_COMPANY_SCRAPER_ID_NEGOS`, `PB_SALESNAV_ID_NEGOS`, `PB_PROFILE_SCRAPER_ID_NEGOS` |

`PB_URL_FINDER_ID` et `PB_GMAPS_ID` n'utilisent pas de cookie LinkedIn : partagés.

1. **Aucun créneau horaire** : chaque compte tourne quand il veut. Les deux comptes peuvent travailler en même temps.
   **File d'attente par compte** : un phantom ne traite qu'une liste à la fois. Deux runs sur le même compte font leurs
   étapes sites web / SIREN en parallèle, puis passent sur LinkedIn l'un après l'autre, dans l'ordre d'arrivée
   (écran : « En file d'attente : compte occupé par … »). Un run arrêté pendant l'attente ne touche pas LinkedIn.
   La lecture du quota et la réservation se font aussi une par une par compte (pas de double comptage).
2. **Quota : 150 sociétés par jour et par compte** (`QUOTA_LINKEDIN_JOUR`), compté dans la base Notion des lancements
   (« Nb LinkedIn », filtré par la colonne « Origine »). Au-delà, l'outil traite ce qui rentre et programme la suite
   les jours suivants à l'heure de reprise (`REPRISE_HEURE`, 8 h de Paris par défaut), sur le même compte, avec un mail.
3. **Reprises automatiques** : une boucle interne vérifie toutes les 2 minutes ; GitHub Actions appelle `/cron` vers 8 h
   pour réveiller Render. Un seul enchaînement de listes reportées par compte ; un compte occupé n'est pas relancé.
4. **Origine** détectée d'après le fichier (export géolocalisation ou prospection hebdo = liste outils). Dans le
   formulaire public, on ne peut choisir à la main que « négos » : le compte « automatisations » n'est utilisable à la main
   que depuis la **page privée `/v3/automatisations`** (mot de passe `MDP_AUTOMATISATIONS`, Marie seule). Même formulaire,
   tout part sur le compte automatisations, avec ses crédits restants du jour affichés en haut.
5. **Bascule** : tant que `PB_COMPANY_SCRAPER_ID_NEGOS` et `PB_SALESNAV_ID_NEGOS` ne sont pas dans Render, tout tourne
   sur le compte unique, quota de 150 partagé. `/v3/config` indique si le compte négos est branché.

**Tester une reprise sans attendre 8 h** : `GET /v3/fenetre?cle=<CRON_SECRET>&simuler=07:58` (heure de Paris), puis
`&demarrer=1` pour lancer les listes reportées à échéance ; `&simuler=off` revient à l'heure réelle.
Tests automatiques : `python3 -m pytest tests/`.

**Fin de run** : quand il y a des dirigeants, l'écran de suivi et les mails renvoient d'abord vers les écrans de validation
(`/v3/contacts` pour les négos, `/v3/validation` pour les administrateurs) ; l'Excel reste en pièce jointe et en téléchargement.

| Variable Render | Rôle |
|---|---|
| `QUOTA_LINKEDIN_JOUR` | quota journalier **par compte** (150 par défaut) |
| `REPRISE_HEURE` | heure de départ des listes reportées (08:00 par défaut, heure de Paris) |
| `PLAFONDS_DIRIGEANTS_NAF` | nombre maximum de dirigeants gardés par code NAF (`69.10Z:5` par défaut : avocats, notaires, huissiers, 5 au plus, choisis par rôle puis Île-de-France). Filet : sans code NAF (SIREN non trouvé), un nom en « avocat(s) », « AARPI », « law » ou « lawyers » reçoit le plafond du 69.10Z. Plusieurs codes : `69.10Z:5,70.22Z:8` |
| `MDP_AUTOMATISATIONS` | mot de passe de la page privée `/v3/automatisations` (runs manuels sur le compte automatisations) |
| `CRON_SECRET` | clé de `/cron`, `/v3/reprendre` et `/v3/fenetre` (déjà utilisée par l'ancien réveil) |

## 🔌 API : listes envoyées par les autres outils (prospection-hebdo…)

Tout ce qui arrive par l'API part sur le compte LinkedIn **automatisations**, jamais sur celui des négos.

- `POST /v3/api/lancer` — en-tête `X-Enrichisseur-Cle: <ENRICHISSEUR_API_KEY>`, corps JSON :
  `{"nom": "...", "source": "prospection-hebdo", "perimetre": "tout", "mails": ["..."], "forcer": false,
    "societes": [{"nom", "siren", "code_postal", "ville", "adresse", "adresse_notion", "site", "id_hubspot", "nego", "campagne", "ref_notion"}]}`
  Seul `nom` est obligatoire par société. `id_pipedrive` (ancien CRM) est encore compris à la place de `id_hubspot`. Réponse 202 : `{"ok": true, "lancement": "<id>", "recues", "ignorees_sans_nom", "suivi": "<url>"}`.
  Erreurs : 400 (JSON / champs), 401 (clé), 413 (plus de `API_MAX_SOCIETES`, 2000 par défaut), 503 (clé ou PhantomBuster non configurés).
- `GET /v3/api/lancement/<id>` (même en-tête) : état, sociétés déjà enrichies (mémoire 6 mois), part du jour, parts reportées.
- Au-delà du quota du jour du compte automatisations : rien n'est refusé, la suite est programmée les jours suivants à `REPRISE_HEURE`.

| Variable Render | Rôle |
|---|---|
| `ENRICHISSEUR_API_KEY` | clé partagée avec les outils qui envoient des listes (même valeur des deux côtés) |
| `API_MAX_SOCIETES` | nombre maximum de sociétés par envoi (2000) |

## 🔁 Contacts partis (`v3_partis.py`)

Les contacts du CRM marqués « marquer parti » dans l'écran admin peuvent être retrouvés : bouton **Rechercher les partis**
(encadré « Contacts partis » en haut de `/v3/validation`). Compte LinkedIn **automatisations**, file d'attente du compte,
dans la limite du quota du jour (le reste attend le lendemain). Étapes : Profile Scraper (société et poste actuels),
Company Scraper (site, adresse, effectif), Kaspr (e-mail). Résultat dans la colonne Notion « Partis suivis » (JSON, page
mémoire de l'ancienne société, créée automatiquement). Alertes effectif < 10 et hors Île-de-France, l'admin tranche.
Validés → export HubSpot, onglets « Contacts partis » (clé = e-mail actuel, nouvel e-mail à côté) et « Sociétés des partis ».

## Rattrapage « Lancé par » (sociétés enrichies avant le 16/10)

Connecté en admin : `/v3/validation/api/attribuer-anciens` = essai à blanc (compte, n'écrit rien).
`?confirmer=1` met le mail (par défaut mmoriceau@equation-sie.com) sur 50 sociétés ; `&limite=5000` pour le reste.
Options : `&mail=…`, `&avant=AAAA-MM-JJ` (16/10 par défaut).

## HubSpot, seul CRM depuis le 22/12/2026
- `v3_hubspot.py` : lecture (société déjà connue, contacts rattachés, « Base quali », dirigeant fiché ailleurs). Jeton Render `HUBSPOT_TOKEN`
  (app privée : contacts et sociétés, lecture / écriture). Jeton refusé (401, 403) : le lancement s'arrête net, comme pour Kaspr.
- `v3_envoi_hubspot.py` : bouton « Envoyer dans HubSpot » (aperçu, 50 premières, reste). Seules les différences sont écrites. Un SIREN ou un
  e-mail déjà porté par une fiche d'un autre nom est mis de côté. Suppressions après une confirmation à part (corbeille HubSpot) ; une société avec une transaction n'est jamais supprimée.
- `v3_doublons.py` : fusion de sociétés HubSpot depuis la fiche de validation.
- Anciens identifiants (6 chiffres au plus) : retrouvés par la propriété `id_pipedrive_loc__a_garder`. Ne pas supprimer cette propriété
  dans HubSpot, ni les colonnes Notion « Pipedrive envoyé » et « Doublons Pipedrive », encore lues.
- `dans_pipedrive`, dans le JSON des fiches mémoire, veut dire « déjà au CRM » : nom gardé pour relire les anciennes fiches.
- `PIPEDRIVE_API_KEY` ne sert plus : à retirer de Render.
